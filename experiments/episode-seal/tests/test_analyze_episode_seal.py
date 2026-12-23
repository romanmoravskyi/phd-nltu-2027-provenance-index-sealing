"""Unit tests of Analyze-EpisodeSeal.py on synthetic raw files (no stack). Run from this folder:

    python -m unittest test_analyze_episode_seal
"""
import csv
import importlib.util
import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('analyze', os.path.join(HERE, '..', 'Analyze-EpisodeSeal.py'))
an = importlib.util.module_from_spec(spec)
spec.loader.exec_module(an)

A = 1764000000000          # anchor, a minute boundary
S = 1000
# The job's episodeSeq counts level changes from 0: the default schedule's
# detailed episodes are 2, 4 and 6. The tests name them 1, 2, 3 and the helpers map k -> SEQ(k).
SEQ = lambda k: 2 * k
SCHED_EPS = [{'K': 2, 'StartMs': 30000, 'EndMs': 150000}, {'K': 4, 'StartMs': 178000, 'EndMs': 418000},
             {'K': 6, 'StartMs': 485000, 'EndMs': 665000}]
WINDOWS = {1: [120, 180], 2: [240, 300, 360, 420], 3: [600, 660, 720]}   # window ends, s after the anchor


def log_ts(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S,') + '%03d' % (ms % 1000)


class Run:
    """Builds the raw files of one synthetic run."""

    def __init__(self, folder, run_id, scenario, gate=None, rig='laptop', expected_failures=0):
        self.folder, self.run_id = folder, run_id
        self.man = {'run_id': run_id, 'scenario': scenario, 'gate': gate or scenario, 'rig': rig, 'rehearsal': True,
                    'schedule_episodes': SCHED_EPS,
                    'timeline': {'anchor_ms': A, 'load_launch_ms': A - 20 * S, 'tail_end_ms': A + 1000 * S},
                    'bound_after_write_s': 19, 'bound_after_change_s': 85, 'expected_job_failures': expected_failures,
                    'status': 'collected', 'chain_ok': True, 'driver_exit': 0, 'parallelism': 8,
                    'workload': {'rps': 15000 if scenario == 'backlog' else 2500},
                    'opensearch_layer': {'detailed_policy_id': an.POLICY_BY_GATE.get(gate or scenario)}}
        self.tm = 'idxseal-flink-taskmanager'      # container name in front of each log line
        self.driver_produced = None
        self.indices = {}        # name -> dict(created, writes: [(t_s, n)], block_s, seg1_s, write_from, write_to)
        self.groups = []
        self.seal = []
        self.exceptions = []
        self.log = []
        self.delete = None
        self.outside = []

    def index(self, name, created, writes, block=None, seg1=None, write_until=None, store=100000):
        self.indices[name] = {'created': created, 'writes': writes, 'block': block, 'seg1': seg1,
                              'write_until': write_until, 'store': store}

    def group(self, index, seq, count, wmax):
        self.groups.append({'index': index, 'seq': SEQ(seq), 'count': count, 'min_window_end': None,
                            'max_window_end': None if wmax is None else A + wmax * S})

    def summaries(self, seq, total, subtasks=8):
        per = [total // subtasks] * subtasks
        per[0] += total - sum(per)
        for i, n in enumerate(per):
            self.seal.append({'type': 'summary', 'episodeSeq': SEQ(seq), 'subtask': i, 'numSubtasks': subtasks, 'docsEmitted': n, 'windowEnd': 0})
        for i in range(subtasks):   # the SUMMARY episode after it: summaries with 0 (every episode has them)
            self.seal.append({'type': 'summary', 'episodeSeq': SEQ(seq) + 1, 'subtask': i, 'numSubtasks': subtasks, 'docsEmitted': 0, 'windowEnd': 0})

    def seal_rec(self, seq, index, n):
        self.seal.append({'type': 'seal', 'episodeSeq': SEQ(seq), 'episodes': [SEQ(seq)], 'indices': [index], 'index': index,
                          'jobCount': n, 'storeCount': n, 'checkpointId': 7, 'rolloverAt': A + seq, 'rolledOverHere': True,
                          'blockAt': A, 'mergeAt': A})

    def switches(self, extra=(), operator=False):
        for off, lvl in [(0, 'SUMMARY'), (30, 'DETAILED'), (150, 'SUMMARY'), (178, 'DETAILED'), (418, 'NONE'),
                         (485, 'DETAILED'), (665, 'SUMMARY')] + list(extra):
            self.log.append('%s | %s INFO  x.ScheduledControlSourceReader [] - Scheduled control switch -> %s' % (self.tm, log_ts(A + off * S), lvl))
        if operator:   # the job's control operator, two subtasks, the second 40 ms later; 1 s after the schedule
            prev = 'DETAILED'
            for seq, (off, lvl) in enumerate([(0, 'SUMMARY'), (30, 'DETAILED'), (150, 'SUMMARY'), (178, 'DETAILED'), (418, 'NONE'),
                                              (485, 'DETAILED'), (665, 'SUMMARY')], 1):
                for sub, lag in ((1, 40), (0, 0)):
                    self.log.append('%s | %s INFO  x.EpisodeControlOperator [] - EpisodeControlOperator %d: level %s -> %s, episodeSeq -> %d'
                                    % (self.tm, log_ts(A + off * S + 1000 + lag), sub, prev, lvl, seq))
                prev = lvl

    def write(self):
        f = lambda k, e: os.path.join(self.folder, '%s-%s.%s' % (k, self.run_id, e))
        with open(f('manifest', 'json'), 'w', encoding='utf-8') as h:
            json.dump(self.man, h)
        cols = ['t_ms', 't_end_ms', 'kind', 'index', 'docs_count', 'docs_deleted', 'index_total', 'index_failed', 'segments',
                'store_bytes', 'blocks_write', 'blocks_read_only', 'blocks_read_only_allow_delete', 'is_write_index', 'note']
        with open(f('samples', 'csv'), 'w', encoding='utf-8', newline='') as h:
            w = csv.writer(h)
            w.writerow(cols)
            for t in range(-20, 1001):
                for name, ix in sorted(self.indices.items()):
                    if t < ix['created']:
                        continue
                    total = sum(n for ts, n in ix['writes'] if ts <= t)
                    blocked = ix['block'] is not None and t >= ix['block']
                    segs = 1 if (ix['seg1'] is not None and t >= ix['seg1']) else 5
                    wi = ix['write_until'] is None or t < ix['write_until']
                    w.writerow([A + t * S, A + t * S + 30, 'sample', name, total, 0, total, 0, segs, ix['store'],
                                'true' if blocked else 'false', 'false', 'false', 'true' if wi else 'false', ''])
        cat = [{'index': n, 'docs.count': str(sum(c for ts, c in ix['writes'])), 'docs.deleted': '0', 'store.size': str(ix['store'])}
               for n, ix in sorted(self.indices.items())]
        with open(f('grouped', 'json'), 'w', encoding='utf-8') as h:
            json.dump({'t_ms': A + 880 * S, 'total_hits': sum(g['count'] for g in self.groups), 'indices': cat, 'groups': self.groups}, h)
        with open(f('seal-log', 'jsonl'), 'w', encoding='utf-8') as h:
            h.write('\n'.join(json.dumps(d) for d in self.seal))
        with open(f('exceptions', 'json'), 'w', encoding='utf-8') as h:
            json.dump({'exceptionHistory': {'entries': self.exceptions, 'truncated': False}}, h)
        with open(f('flink-log', 'log'), 'w', encoding='utf-8') as h:
            h.write('\n'.join(self.log))
        with open(f('flink', 'jsonl'), 'w', encoding='utf-8') as h:
            for i in range(1, 6):
                h.write(json.dumps({'t_ms': A + i * 5000, 'state': 'RUNNING', 'counts': {'completed': i, 'failed': 0, 'restored': 0},
                                    'latest': {'completed': {'id': i, 'status': 'COMPLETED', 'trigger_timestamp': A + i * 5000,
                                                             'latest_ack_timestamp': A + i * 5000 + 300, 'end_to_end_duration': 300 + i}},
                                    'history': []}) + '\n')
        rps = self.man['workload']['rps']
        produced = self.driver_produced if self.driver_produced is not None else rps * 780
        with open(f('driver', 'log'), 'w', encoding='utf-8') as h:
            lines = ['LOADDRIVER_START 2026-11-25T12:08:40.000Z', 'RunId=x  TotalElapsed=00:13:00.0  produced=%d  dropped=0' % produced,
                     'LOADDRIVER_END 2026-11-25T12:21:40.000Z', 'LOADDRIVER_METADATA produced=5500 versions=3']
            h.write(os.linesep.join(lines))
        if self.delete is not None:
            with open(f('delete', 'json'), 'w', encoding='utf-8') as h:
                json.dump(self.delete, h)
        with open(f('outside', 'jsonl'), 'w', encoding='utf-8') as h:
            h.write('\n'.join(json.dumps(o) for o in self.outside))
        return an.analyse(self.folder, self.run_id)


def method_run(folder, run_id='m1', rig='laptop', late_block_e3=None, foreign=0, gate='method'):
    r = Run(folder, run_id, gate, rig=rig)
    p = 'provenance-detailed-%06d'
    r.index(p % 1, -20, [(121, 1500), (181, 1500)], block=190, seg1=191, write_until=189, store=500000)
    r.index(p % 2, 189, [(241, 1500), (301, 1500), (361, 1500), (421, 1500 + foreign)], block=432, seg1=433, write_until=431)
    b3 = late_block_e3 or 733
    r.index(p % 3, 431, [(601, 1500), (661, 1500), (721, 1500)], block=b3, seg1=b3 + 1, write_until=b3 - 1)
    r.index(p % 4, b3 - 1, [])
    r.group(p % 1, 1, 3000, 180)
    r.group(p % 2, 2, 6000, 420)
    if foreign:
        r.group(p % 2, 3, foreign, 420)
    r.group(p % 3, 3, 4500, 720)
    for seq, n in ((1, 3000), (2, 6000), (3, 4500)):
        r.summaries(seq, n)
        r.seal_rec(seq, p % seq, n)
    r.switches()
    r.delete = {'episode': SEQ(1), 'actions': [{'index': p % 1, 'kind': 'delete-index', 'episode_docs': 3000, 'foreign_docs': 0,
                                           'bytes_before': 500000, 'unblock_needed': False,
                                           'attempts': [{'t_call_start_ms': A + 880000, 't_call_end_ms': A + 880045, 'ok': True}]}],
                'indices_after': [{'index': p % 2, 'docs.count': '6000', 'docs.deleted': '0', 'store.size': '100000'}]}
    return r


class AnalyzeTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix='es-test-')

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def test_method_pass(self):
        a = method_run(self.d).write()
        self.assertEqual(a['verdict'], 'pass', a['verdict_reasons'])
        e1, e2, e3 = a['episodes']
        self.assertEqual([e['episodeSeq'] for e in a['episodes']], [2, 4, 6])
        self.assertEqual(a['notes'], [])
        self.assertEqual(e1['completeness_pct'], 100.0)
        self.assertEqual(e1['last_write_ms'], A + 181 * S)
        self.assertEqual(e1['writable_after_last_write_s'], 9.0)
        self.assertEqual(e1['change_to_block_s'], 40.0)
        self.assertEqual(e1['change_source'], 'log')
        self.assertEqual(e2['writable_after_last_write_s'], 11.0)
        self.assertEqual(e3['change_to_block_s'], 68.0)
        self.assertTrue(all(e['sealed_complete_within_bound'] for e in a['episodes']))
        self.assertEqual(a['run']['empty_indices'], [])
        self.assertEqual(a['run']['delete']['share_bytes_freed_at_once_pct'], 100.0)
        self.assertEqual(a['run']['delete']['call_time_ms'], 45)
        self.assertEqual(a['run']['checkpoints']['completed_unique'], 5)
        self.assertEqual(a['run']['checkpoints']['duration_ms_max'], 305)

    def test_sealed_complete_times_the_block_not_the_merge(self):
        # The block is timed against L + bound; the 1-segment merge only has to be seen before sampling ends,
        # because the sampler's segment count can lag the merge.
        r = method_run(self.d)
        r.indices['provenance-detailed-000001']['seg1'] = 240      # 59 s after the last write at 181
        r.indices['provenance-detailed-000002']['seg1'] = None     # never seen at 1 segment
        a = r.write()
        e1, e2, e3 = a['episodes']
        self.assertTrue(e1['within_write_bound'])
        self.assertTrue(e1['sealed_complete_within_bound'])
        self.assertTrue(e2['within_write_bound'])
        self.assertFalse(e2['sealed_complete_within_bound'])
        self.assertTrue(e3['sealed_complete_within_bound'])
        self.assertEqual(a['verdict'], 'fail-criterion')       # merge not seen on episode 2: a criterion, no falsifier
        self.assertEqual(a['verdict_reasons'], ['every_index_blocked_one_segment'])
        self.assertTrue(e1['sealer_merge']['confirmed'])

    def test_validity_sampler_coverage_and_rate(self):
        r = method_run(self.d)
        r.man['timeline']['tail_end_ms'] = A + 1200 * S      # samples end at 1000 s: 1 021 of 1 220 s
        a = r.write()
        self.assertEqual(a['verdict'], 'invalid')
        self.assertTrue(any('sampler coverage' in x for x in a['validity_reasons']))
        r = method_run(self.d, run_id='m2')
        r.driver_produced = 7 * 780                           # the readings count is read from the driver log
        a = r.write()
        self.assertEqual(a['verdict'], 'invalid')
        self.assertTrue(any('generator' in x for x in a['validity_reasons']))

    def counted_run(self, run_id, **fields):
        r = method_run(self.d, run_id=run_id)
        r.man.update({'rehearsal': False, 'harness_clean': True, 'harness_commit': 'ab12' * 10, 'jar_sha256': 'cd34' * 16})
        r.man.update(fields)
        return r.write()

    def test_counted_run_without_expected_commit_and_jar(self):
        self.assertEqual(self.counted_run('m1')['verdict'], 'pass')                       # fields missing
        a = self.counted_run('m2', expect_harness_commit='', expect_jar_sha256='')        # fields empty
        self.assertEqual((a['verdict'], a['validity_reasons']), ('pass', []))
        self.assertNotIn('prereg_commit', a)

    def test_counted_run_with_expected_commit_and_jar(self):
        a = self.counted_run('m1', expect_harness_commit='ab12ab1', expect_jar_sha256='cd34' * 16)
        self.assertEqual(a['verdict'], 'pass', a['validity_reasons'])
        a = self.counted_run('m2', expect_harness_commit='ffffffff')
        self.assertEqual((a['verdict'], len(a['validity_reasons'])), ('invalid', 1))
        self.assertIn('harness commit', a['validity_reasons'][0])
        a = self.counted_run('m3', expect_jar_sha256='0' * 64)
        self.assertEqual((a['verdict'], len(a['validity_reasons'])), ('invalid', 1))
        self.assertIn('jar SHA-256', a['validity_reasons'][0])

    def test_counted_run_needs_a_clean_tree(self):
        self.assertEqual(self.counted_run('m1', harness_clean=False)['validity_reasons'], ['harness tree not clean'])
        self.assertEqual(self.counted_run('m2', harness_clean=None)['verdict'], 'invalid')

    def test_container_prefix_does_not_matter(self):
        # the published data have the prefix pav2-, new runs idxseal-
        res = []
        for tm in ('pav2-flink-taskmanager', 'idxseal-flink-taskmanager'):
            r = method_run(self.d)
            r.tm = tm
            r.log = []
            r.switches(operator=True)
            r.log.append('%s | %s ERROR x - Failed Opensearch item request: type=cluster_block_exception' % (tm, log_ts(A + 500 * S)))
            r.log.append('%s | %s INFO x - EPISODE-SEAL %s' % (tm, log_ts(A + 433 * S), json.dumps({'type': 'assert-fail', 'episodeSeq': 4, 'at': 5})))
            res.append(r.write())
        self.assertEqual(res[0], res[1])
        self.assertEqual(res[0]['run']['rejected_writes_log_lines'], 1)
        self.assertEqual(res[0]['run']['assertion_failures'], 1)
        self.assertEqual(res[0]['episodes'][0]['change_source'], 'operator-log')

    def test_backlog_rate_90pct(self):
        r = method_run(self.d, gate='backlog')
        r.driver_produced = int(0.92 * 15000 * 780)
        a = r.write()
        self.assertEqual(a['verdict'], 'pass', a['validity_reasons'])

    def test_baseline_missing_time_is_invalid(self):
        r = Run(self.d, 'c9', 'count')
        p = 'provenance-detailed-%06d'
        r.index(p % 1, -20, [(121, 1500), (181, 1500)], block=182, seg1=183, write_until=182)
        r.group(p % 1, 1, 3000, 180); r.group(p % 9, 2, 6000, 420); r.group(p % 9, 3, 4500, 720)  # p%9 never sampled
        for seq, n in ((1, 3000), (2, 6000), (3, 4500)):
            r.summaries(seq, n)
        r.switches()
        a = r.write()
        self.assertEqual(a['verdict'], 'invalid')
        self.assertTrue(any('neither measured nor censored' in x for x in a['validity_reasons']))

    def test_missing_summary_is_invalid(self):
        r = method_run(self.d)
        r.seal = [d for d in r.seal if not (d['type'] == 'summary' and d['episodeSeq'] == 4 and d['subtask'] == 3)]
        a = r.write()
        self.assertEqual(a['verdict'], 'invalid')

    def test_change_time_from_operator_lines(self):
        r = method_run(self.d)
        r.switches(operator=True)
        a = r.write()
        self.assertEqual([e['change_source'] for e in a['episodes']], ['operator-log'] * 3)
        self.assertEqual(a['episodes'][0]['level_change_ms'], A + 151 * S)
        self.assertEqual(a['episodes'][0]['change_to_block_s'], 39.0)

    def test_method_late_block_falsifies(self):
        a = method_run(self.d, late_block_e3=760).write()
        self.assertEqual(a['verdict'], 'falsified')
        self.assertIn('block_within_write_bound', a['verdict_reasons'])
        self.assertIn('block_within_change_bound', a['verdict_reasons'])   # 760 - 665 = 95 s
        self.assertEqual(a['episodes'][2]['writable_after_last_write_s'], 39.0)

    def test_method_foreign_doc_falsifies(self):
        a = method_run(self.d, foreign=5).write()
        self.assertEqual(a['verdict'], 'falsified')
        self.assertIn('foreign_0', a['verdict_reasons'])
        self.assertEqual(a['episodes'][1]['foreign_docs'], 5)
        self.assertEqual(a['episodes'][2]['indices_per_episode'], 2)
        self.assertEqual(a['episodes'][2]['outside_docs'], 5)

    def test_rejected_write_falsifies(self):
        r = method_run(self.d)
        r.log.append('idxseal-flink-taskmanager | %s ERROR x - Failed Opensearch item request: OpenSearchException[type=cluster_block_exception, reason=index [provenance-detailed-000002] blocked by: [FORBIDDEN/8/index write (api)];]' % log_ts(A + 500 * S))
        r.log.append('idxseal-flink-taskmanager | %s INFO x - EPISODE-SEAL {"type":"seal","note":"set index.blocks.write"}' % log_ts(A + 433 * S))
        a = r.write()
        self.assertEqual(a['run']['rejected_writes_log_lines'], 1)
        self.assertIn('rejected_writes_0', a['verdict_reasons'])

    def test_cloud_job_failure_is_invalid(self):
        r = method_run(self.d, rig='multihost')
        r.exceptions = [{'exceptionName': 'java.lang.RuntimeException', 'stacktrace': 'boom'}]
        a = r.write()
        self.assertEqual(a['verdict'], 'invalid')

    def test_cloud_rejected_write_falsifies_before_invalid(self):
        r = method_run(self.d, rig='multihost')
        r.exceptions = [{'exceptionName': 'org.apache.flink.util.FlinkRuntimeException', 'stacktrace': 'failed with status 403 cluster_block_exception'}]
        a = r.write()
        self.assertEqual(a['verdict'], 'falsified')
        self.assertEqual(a['verdict_reasons'][0], 'rejected_writes_0')

    def test_assertion_failure_falsifies_before_invalid(self):
        r = method_run(self.d, rig='multihost')
        r.exceptions = [{'exceptionName': 'java.lang.IllegalStateException', 'stacktrace': 'sealer'}]
        r.seal.append({'type': 'assert-fail', 'episodeSeq': 4, 'source': 'sealer', 'detail': 'count changed'})
        a = r.write()
        self.assertEqual(a['verdict'], 'falsified')
        self.assertIn('assertion_failures_0', a['verdict_reasons'])

    def test_restart_switch_lines_matched_by_time(self):
        r = method_run(self.d, gate='restart')
        r.man['expected_job_failures'] = 1
        r.exceptions = [{'exceptionName': 'TaskManager lost'}]
        r.switches(extra=[(416, 'SUMMARY'), (417, 'DETAILED')])   # a restarted source logging its start level
        a = r.write()
        # leave-DETAILED events now: 150, 416, 418(NONE after DETAILED at 417), 665 -> nearest 418 for episode 2
        self.assertEqual(a['episodes'][1]['level_change_ms'], A + 418 * S)
        self.assertFalse(a['checks']['restored_from_checkpoint'])
        self.assertEqual(a['verdict'], 'fail')

    def test_polled_baseline(self):
        r = Run(self.d, 'p1', 'polled')
        p = 'provenance-detailed-%06d'
        r.index(p % 1, -20, [], block=100, seg1=101, write_until=40)
        r.index(p % 2, 40, [(121, 1500), (181, 1500), (241, 1500)], block=280, seg1=281, write_until=220)
        r.index(p % 3, 220, [(301, 1500), (361, 1500), (421, 1500)], block=520, seg1=521, write_until=460)
        r.index(p % 4, 460, [(601, 1500), (661, 1500)], block=700, seg1=701, write_until=640)
        r.index(p % 5, 640, [(721, 1500)])
        r.group(p % 2, 1, 3000, 180); r.group(p % 2, 2, 1500, 240)
        r.group(p % 3, 2, 4500, 420)
        r.group(p % 4, 3, 3000, 660); r.group(p % 5, 3, 1500, 720)
        for seq, n in ((1, 3000), (2, 6000), (3, 4500)):
            r.summaries(seq, n)
        r.switches()
        a = r.write()
        self.assertEqual(a['verdict'], 'benefit-holds')
        e1, e2, e3 = a['episodes']
        self.assertEqual(e1['foreign_docs'], 1500)
        self.assertEqual(e2['indices_per_episode'], 2)
        self.assertEqual(e1['outside_docs'], None)
        self.assertEqual(a['run']['empty_indices'], [p % 1])
        self.assertTrue(a['predictions']['episode_2_in_at_least_2_indices'])
        self.assertTrue(a['predictions']['at_least_one_empty_index'])
        self.assertIn(p % 5, e3['never_blocked_indices'])
        self.assertIsNone(e3['writable_after_last_write_s'])
        self.assertIsNotNone(e3['writable_after_last_write_s_censored'])

    def test_count_baseline_predictions(self):
        r = Run(self.d, 'c1', 'count')
        p = 'provenance-detailed-%06d'
        r.index(p % 1, -20, [(121, 1500), (181, 1500)], block=182, seg1=183, write_until=182)
        r.index(p % 2, 182, [(241, 1500), (301, 1500)], block=302, seg1=303, write_until=302)
        r.index(p % 3, 302, [(361, 1500), (421, 1500)], block=422, seg1=423, write_until=422)
        r.index(p % 4, 422, [(601, 1500), (661, 1500)], block=662, seg1=663, write_until=662)
        r.index(p % 5, 662, [(721, 1500)])
        r.group(p % 1, 1, 3000, 180); r.group(p % 2, 2, 3000, 300); r.group(p % 3, 2, 3000, 420)
        r.group(p % 4, 3, 3000, 660); r.group(p % 5, 3, 1500, 720)
        for seq, n in ((1, 3000), (2, 6000), (3, 4500)):
            r.summaries(seq, n)
        r.switches()
        a = r.write()
        self.assertEqual(a['verdict'], 'benefit-holds')
        self.assertTrue(a['predictions']['episode_1_exact'])
        self.assertTrue(a['predictions']['episode_2_in_2_indices'])
        self.assertTrue(a['predictions']['episode_3_tail_in_open_index'])
        self.assertEqual(a['episodes'][0]['writable_after_last_write_s'], 1.0)
        self.assertEqual(a['checks']['episodes_meeting_method_criteria'], 1)

    def test_naming_idle_close(self):
        r = Run(self.d, 'n1', 'naming')
        r.index('provenance-detailed-000001', -20, [])
        r.index('provenance-detailed-ep-2', 121, [(121, 1500), (181, 1500)], block=272, seg1=273, write_until=0)
        r.index('provenance-detailed-ep-4', 241, [(241, 1500), (301, 1500), (361, 1500), (421, 1500)], block=512, seg1=513, write_until=0)
        r.index('provenance-detailed-ep-6', 601, [(601, 1500), (661, 1500), (721, 1500)], block=812, seg1=813, write_until=0)
        for seq, n, w in ((1, 3000, 180), (2, 6000, 420), (3, 4500, 720)):
            r.group('provenance-detailed-ep-%d' % SEQ(seq), seq, n, w)
            r.summaries(seq, n)
        r.switches()
        a = r.write()
        self.assertEqual(a['verdict'], 'benefit-holds')
        self.assertEqual(a['predictions']['writable_after_last_write_s'], [91.0, 91.0, 91.0])
        self.assertEqual(a['predictions']['change_to_block_s'], [122.0, 94.0, 147.0])
        self.assertEqual([e['outside_docs'] for e in a['episodes']], [0, 0, 0])
        self.assertEqual(a['run']['empty_indices'], [])   # the bootstrap index is the alias's write index

    def test_crash_pass(self):
        r = method_run(self.d, gate='crash')
        r.man['expected_job_failures'] = 1
        r.exceptions = [{'exceptionName': 'java.lang.IllegalStateException', 'stacktrace': 'test.crash.after.rollover.episode=2'}]
        a = r.write()
        self.assertEqual(a['verdict'], 'pass', a['verdict_reasons'])

    def test_cli_summary(self):
        method_run(self.d, run_id='m1').write()
        out = os.path.join(self.d, 'summary.csv')
        self.assertEqual(an.main([self.d, '--summary-csv', out]), 0)
        with open(out, encoding='utf-8') as h:
            rows = list(csv.DictReader(h))
        self.assertEqual(rows[0]['verdict'], 'pass')
        self.assertTrue(os.path.exists(os.path.join(self.d, 'analysis-m1.json')))


if __name__ == '__main__':
    unittest.main()

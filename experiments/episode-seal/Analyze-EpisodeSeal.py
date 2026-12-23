#!/usr/bin/env python3
"""Episode-seal experiment: the metrics, the validity and the verdict of each run, computed from its raw files.

Raw files are those Run-EpisodeSeal.ps1 writes per run id into one folder: manifest, samples (1 s sampler),
grouped (count by index and episodeSeq at 14:40), delete, seal-log (index episode-seal-log), flink (job state
and checkpoint polls), exceptions, flink-log (filtered JobManager and TaskManager lines), outside (poller or
closer actions), driver. Python 3 standard library only.

Usage:
    python Analyze-EpisodeSeal.py <run folder> [--run-id <id>] [--summary-csv <path>]
                                  [--bound-after-write-s N] [--bound-after-change-s N]
Without --run-id every manifest-*.json in the folder is analysed. Writes analysis-<run id>.json beside the
raw files and prints a short verdict per run; --summary-csv writes one row per run. The bound options
override the manifest's bounds (to read a run under another bound; the output records bounds_source).

Definitions (all times epoch ms UTC; "sample" = one row of the 1 s sampler):
* Episodes: the detailed episodes of the schedule, by their episodeSeq (manifest schedule_episodes, K; the
  job counts level changes from 0, so the default schedule gives 2, 4 and 6). Without a schedule in the
  manifest: the episodeSeq values with detailed documents or a positive job count. An episodeSeq that holds
  documents but is no detailed episode of the schedule is reported as a note (for example the
  renumbering after a restart outage that spans two level changes).
* Seal log: the documents of index episode-seal-log (seal-log file) and the TaskManager lines
  "EPISODE-SEAL {json}" (flink-log file), merged on (type, episodeSeq, subtask, at) and ordered by "at"
  (when a write to the log index fails, the log line is the record).
* Job count of an episode: sum over router subtasks of docsEmitted in the last summary of that subtask
  (seal-log documents of type "summary", field episodeSeq). After a restart this is the
  post-restart count.
* Index set of an episode: the indices that hold at least one of its documents at the grouped count.
  Completeness = documents in the set / job count. Foreign share = documents of other episodes (or with no
  episodeSeq) in the set / all documents in the set. Outside = documents of the episode not in its designated
  index (method, restart, crash, backlog: the index of its last seal record; naming:
  provenance-detailed-ep-<seq>; polled and count: none).
* Last legitimate write L: the last sample at which the indexing counter of the index holding the episode's
  last window rose, among samples before E + 55 s, E the episode's release window end (refEnd of its seal or
  count record, else the latest windowEnd of its summaries, else the documents' latest windowEnd field); the
  next window of another episode cannot land before E + 60 s. Without any of these, the last rise before the
  index's first block is used.
* Block time B: the latest, over the index set, of the first sample that shows index.blocks.write or
  index.blocks.read_only (none if an index of the set is never blocked). Writable time after the last write
  = B - L. Level change to block = B - C, C the first log line of the job's control operator that left
  DETAILED for episode k + 1 within 30 s of the scheduled end (else the source's "Scheduled control switch"
  line nearest the scheduled end within 30 s, else the schedule time). With B unset both are reported as
  censored at the last sample.
* Write bound: bound_after_write_s of the manifest, else 19 s; change bound: bound_after_change_s, else 85 s
  (2 s gate offset + 5 s interval + 2 s minimum pause + 5 s checkpoint duration + 1 s refresh and count + 2 s
  rollover and block + 2 s sampler = 19 s; 55 + 19 + 5 = 79 s and 62 + 19 = 81 s, under 85 s).
* Sealed complete within the bound: every index of the set blocked at or before L + write bound (B - L within
  the bound), completeness 100 %, and every index of the set seen blocked with 1 segment at some sample before
  sampling ends. The merge is recorded, not timed: the sampler's segment count can lag the merge (up to
  28 s after the block was seen on an index that nobody searched). Same definition for the method and
  every baseline.
* Sealer's merge (seal records): merge call time = mergeAt - blockAt of the episode's last seal record;
  confirmed if under the 30 000 ms merge timeout and no "forcemerge of '<index>' not confirmed" log line
  names an index of the record. The method policy's warm state also merges, so the sampler's 1-segment
  reading alone does not attribute the merge to the sealer; this field does.
* Late writes after block: the rise, in documents, of an index's indexing counter after its first blocked
  sample; the run total sums every sampled index.
* Rejected writes: exception-history entries and log lines that name a write block.
* Delete: from delete-<run id>.json, share of episode 1's bytes freed at once = bytes of indices deleted
  whole / (those bytes + the episode's share by document count of every index it was deleted from by query).

Validity (function validity). A run is invalid if any of these fails, whatever its gate:
status "collected"; chain check passed; job failures (exception history) equal the manifest's expectation;
load driver exit 0; achieved rate, read from the driver log (TotalElapsed ... produced=N over LOADDRIVER_START
to LOADDRIVER_END), at least 97 % of the target (backlog: 90 %); sampler coverage: a sample row in at least
95 % of the whole seconds from load launch to the end of the tail; sampler error rows at most 5 %; the
grouped count present; the seal log read and parsed; one summary from every router subtask (the manifest's
parallelism) for each detailed episode; detailed documents or a positive job count for each detailed episode;
every episode's writable time and level-change-to-block time measured or censored at the last sample; the ISM
policy of the gate attached to provenance-detailed-000001; for a counted run (not a rehearsal), a
clean tree of the repository, and the expected commit and jar SHA-256 if the manifest names them.

Verdicts (function judge). Method: the falsifiers that need no validity (rejected writes, in-job assertion
failures, completeness, foreign, outside, late writes; a measured wrong value) are read first and give
"falsified"; then an invalid run is "invalid"; then the other falsifiers (every episode sealed, both time
bounds) give "falsified"; a failed criterion that is no falsifier (job failures, store = job count, 1 index per
episode, sealed by the count step, every index blocked at 1 segment, delete) gives "fail-criterion". Restart,
crash, backlog: exactness first ("fail"), then validity, then the rest ("fail" or "pass"). Baselines:
"invalid", else "benefit-holds" or "benefit-void".
"""
import argparse
import csv
import glob
import json
import os
import re
import sys
from datetime import datetime, timezone

# A write refused by a block: OpenSearch answers a bulk item with cluster_block_exception, "blocked by:
# [FORBIDDEN/8/index write (api)]". Lines of the sealer itself (EPISODE-SEAL) are never counted.
BLOCK_RE = re.compile(r'cluster_block_exception|FORBIDDEN/\d+/index (?:write|read-only)', re.I)
SWITCH_RE = re.compile(r'Scheduled control switch\s*->\s*(DETAILED|SUMMARY|NONE)')
# The job's control operator, one line per subtask and change: "EpisodeControlOperator 3: level DETAILED -> NONE,
# episodeSeq -> 5". The change that ends detailed episode k is the first such line with episodeSeq -> k + 1.
OP_SWITCH_RE = re.compile(r'EpisodeControlOperator \d+: level (DETAILED|SUMMARY|NONE) -> (DETAILED|SUMMARY|NONE), episodeSeq -> (\d+)')
LOG_TS_RE = re.compile(r'(\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2}):(\d{2})[,.](\d{3})')
SEAL_LINE_RE = re.compile(r'EPISODE-SEAL (\{.*\})\s*$')
MERGE_UNCONFIRMED_RE = re.compile(r"forcemerge of '([^']+)' not confirmed")
WINDOW_MS = 60000
BOUND_WRITE_S, BOUND_CHANGE_S = 19, 85      # used when a manifest carries none
MERGE_TIMEOUT_MS = 30000                    # default of the job parameter episode.seal.merge.timeout.ms
RATE_SHARE = {'backlog': 0.90}              # at least 90 % of 15 000 rec/s
RATE_SHARE_DEFAULT = 0.97
COVERAGE_MIN = 0.95
SAMPLER_ERRORS_MAX = 0.05
METHOD_POLICY = 'provenance-episode-seal'
POLICY_BY_GATE = {'method': METHOD_POLICY, 'restart': METHOD_POLICY, 'crash': METHOD_POLICY, 'backlog': METHOD_POLICY,
                  'polled': 'episode-seal-polled', 'count': None, 'naming': None}
# Method criteria that falsify the claim; the first six need no validity.
FALSIFIERS_BEFORE_VALIDITY = ('rejected_writes_0', 'assertion_failures_0', 'completeness_100', 'foreign_0', 'outside_0', 'late_writes_0')
FALSIFIERS = FALSIFIERS_BEFORE_VALIDITY + ('every_episode_sealed', 'block_within_write_bound', 'block_within_change_bound')


# ------------------------------------------------------------------------------------------- readers
def read_json(path, default=None):
    try:
        with open(path, encoding='utf-8-sig') as f:
            return json.load(f)
    except (FileNotFoundError, ValueError):
        return default


def read_jsonl(path):
    out = []
    try:
        with open(path, encoding='utf-8-sig') as f:
            for line in f:
                line = line.strip().lstrip('﻿')
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass
    except FileNotFoundError:
        pass
    return out


def read_lines(path):
    try:
        with open(path, encoding='utf-8-sig', errors='replace') as f:
            return [l.rstrip('\r\n') for l in f]
    except FileNotFoundError:
        return []


def as_int(v, default=None):
    try:
        if v is None or v == '':
            return default
        return int(float(v))
    except (TypeError, ValueError):
        return default


def as_list(v):
    """A JSON list as PowerShell wrote it: Windows PowerShell 5.1 may wrap an array as {"value": [...], "Count": n},
    and a single element may come as a bare object."""
    if v is None:
        return []
    if isinstance(v, dict) and 'value' in v and 'Count' in v:
        v = v['value']
    if isinstance(v, dict):
        return [v]
    return list(v)


def as_bool(v):
    return str(v).strip().lower() == 'true'


def read_samples(path):
    """-> (by_index: {index: [row,...] sorted by t}, errors: int, first_t, last_t, sample_seconds: set)."""
    by_index, errors, ts, secs = {}, 0, [], set()
    try:
        with open(path, encoding='utf-8-sig', newline='') as f:
            for r in csv.DictReader(f):
                t = as_int(r.get('t_ms'))
                if t is None:
                    continue
                ts.append(t)
                if r.get('kind') != 'sample':
                    errors += 1
                    continue
                secs.add(t // 1000)
                by_index.setdefault(r['index'], []).append({
                    't': t,
                    'docs': as_int(r.get('docs_count'), 0),
                    'deleted': as_int(r.get('docs_deleted'), 0),
                    'total': as_int(r.get('index_total'), 0),
                    'segments': as_int(r.get('segments')),
                    'store': as_int(r.get('store_bytes')),
                    'blocked': as_bool(r.get('blocks_write')) or as_bool(r.get('blocks_read_only')),
                    'write_index': as_bool(r.get('is_write_index')),
                })
    except FileNotFoundError:
        pass
    for rows in by_index.values():
        rows.sort(key=lambda x: x['t'])
    return by_index, errors, (min(ts) if ts else None), (max(ts) if ts else None), secs


def parse_log_ts(line):
    m = LOG_TS_RE.search(line)
    if not m:
        return None
    d = datetime.strptime('%s %s:%s:%s' % m.group(1, 2, 3, 4), '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000) + int(m.group(5))


# ------------------------------------------------------------------------------------------- per index
def index_series_facts(rows):
    """First block, rises of the indexing counter, late writes after the block, first sample blocked with 1 segment
    (any time before sampling ends; not timed against a bound)."""
    rises, first_block, first_sealed, late = [], None, None, 0
    prev_total = 0
    for i, r in enumerate(rows):
        if r['total'] > prev_total:
            rises.append(r['t'])
            if first_block is not None:
                late += r['total'] - prev_total
        prev_total = max(prev_total, r['total'])
        if r['blocked'] and first_block is None:
            first_block = r['t']
        if r['blocked'] and r['segments'] == 1 and first_sealed is None:
            first_sealed = r['t']
    return {'rises': rises, 'first_block': first_block, 'first_blocked_one_segment': first_sealed,
            'late_writes_after_block': late, 'first_seen': rows[0]['t'] if rows else None,
            'last_seen': rows[-1]['t'] if rows else None,
            'last_total': rows[-1]['total'] if rows else None,
            'last_segments': rows[-1]['segments'] if rows else None,
            'last_blocked': rows[-1]['blocked'] if rows else None,
            'last_is_write_index': rows[-1]['write_index'] if rows else None}


# ------------------------------------------------------------------------------------------- seal log
def read_seal_records(jsonl_path, log_lines, run_id):
    """Seal-log documents from the index dump and from the TaskManager's EPISODE-SEAL lines, merged and ordered
    by their "at" field. -> (records, {'index_docs', 'log_records', 'records'})."""
    from_index = read_jsonl(jsonl_path)
    from_log = []
    for l in log_lines:
        m = SEAL_LINE_RE.search(l)
        if not m:
            continue
        try:
            d = json.loads(m.group(1))
        except ValueError:
            continue
        if isinstance(d, dict):
            from_log.append(d)
    merged = {}
    for d in from_index + from_log:
        if run_id and d.get('runId') not in (None, run_id):
            continue
        key = (str(d.get('type', d.get('event', ''))).lower(), as_int(d.get('episodeSeq', d.get('episode'))), d.get('subtask'), d.get('at'))
        if key not in merged:
            merged[key] = {k: v for k, v in d.items() if k != '_id'}
    recs = sorted(merged.values(), key=lambda d: as_int(d.get('at'), 0))
    return recs, {'index_docs': len(from_index), 'log_records': len(from_log), 'records': len(recs)}


def driver_facts(lines):
    """Readings produced and load seconds from the raw driver log, not from the manifest's parsed copy. The log
    also has a metadata count; the readings count is the one on the TotalElapsed line."""
    produced, start, end = None, None, None
    for l in lines:
        m = re.search(r'TotalElapsed=.*produced=(\d+)', l)
        if m and produced is None:
            produced = int(m.group(1))
        m = re.search(r'LOADDRIVER_START\s+(\S+)', l)
        if m:
            start = _iso_ms(m.group(1))
        m = re.search(r'LOADDRIVER_END\s+(\S+)', l)
        if m:
            end = _iso_ms(m.group(1))
    secs = (end - start) / 1000.0 if (start is not None and end is not None and end > start) else None
    rps = round(produced / secs, 1) if (produced is not None and secs) else None
    return {'produced': produced, 'load_start_ms': start, 'load_end_ms': end, 'seconds': secs, 'achieved_rps': rps}


def _iso_ms(s):
    try:
        d = datetime.fromisoformat(s.replace('Z', '+00:00'))
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def seal_log_facts(docs):
    """Common fields of the seal log: type, runId, mode, episodeSeq, at. A seal record lists every
    episode it sealed in `episodes` (more than one when an earlier one was deferred into the same index)."""
    summaries, seals, asserts = {}, {}, []
    for i, d in enumerate(docs):
        typ = str(d.get('type', d.get('event', ''))).lower()
        ep = as_int(d.get('episodeSeq', d.get('episode')))
        if typ == 'summary' and ep is not None:
            sub = d.get('subtask')
            summaries.setdefault(ep, {})[sub] = d          # the last summary of each subtask wins
        elif typ in ('seal', 'count'):
            eps = d.get('episodes')
            eps = [as_int(x) for x in eps] if isinstance(eps, list) and eps else [ep]
            for x in eps:
                if x is not None:
                    seals.setdefault(x, []).append(d)
        elif 'assert' in typ:
            asserts.append(d)
    job_counts = {ep: sum(as_int(s.get('docsEmitted'), 0) for s in subs.values()) for ep, subs in summaries.items()}
    return summaries, seals, asserts, job_counts


# ------------------------------------------------------------------------------------------- checkpoints
def checkpoint_facts(polls):
    seen = {}
    restored, failed, states = 0, 0, []
    for p in polls:
        if 'error' in p:
            continue
        st = p.get('state')
        if not states or states[-1] != st:
            states.append(st)
        c = p.get('counts') or {}
        restored = max(restored, as_int(c.get('restored'), 0))
        failed = max(failed, as_int(c.get('failed'), 0))
        cands = list(p.get('history') or [])
        lat = (p.get('latest') or {}).get('completed')
        if lat:
            cands.append(lat)
        for h in cands:
            if not h or h.get('id') is None:
                continue
            if str(h.get('status', 'COMPLETED')).upper() != 'COMPLETED':
                continue
            seen[h['id']] = h
    durs = sorted(as_int(h.get('end_to_end_duration'), 0) for h in seen.values())
    trig = sorted(as_int(h.get('trigger_timestamp'), 0) for h in seen.values())
    gaps = [b - a for a, b in zip(trig, trig[1:])]
    med = lambda xs: (xs[len(xs) // 2] if xs else None)
    return {'completed_unique': len(seen), 'duration_ms_max': (durs[-1] if durs else None),
            'duration_ms_median': med(durs), 'trigger_gap_ms_median': med(sorted(gaps)),
            'failed': failed, 'restored': restored, 'job_states': states,
            'by_id': {str(k): {'trigger': as_int(v.get('trigger_timestamp')), 'ack': as_int(v.get('latest_ack_timestamp')),
                               'duration': as_int(v.get('end_to_end_duration'))} for k, v in seen.items()}}


# ------------------------------------------------------------------------------------------- main analysis
def episode_end_times(log_lines):
    """{episodeSeq: first time any subtask of the control operator left DETAILED for the next episode}."""
    out = {}
    for l in log_lines:
        m = OP_SWITCH_RE.search(l)
        if not m or m.group(1) != 'DETAILED':
            continue
        t = parse_log_ts(l)
        seq = int(m.group(3)) - 1
        if t is not None and (seq not in out or t < out[seq]):
            out[seq] = t
    return out


def leave_detailed_switch_times(log_lines):
    """Times of control switches that leave DETAILED, in order (from the filtered Flink log)."""
    out, prev = [], None
    events = []
    for l in log_lines:
        m = SWITCH_RE.search(l)
        if not m:
            continue
        t = parse_log_ts(l)
        if t is not None:
            events.append((t, m.group(1)))
    events.sort()
    for t, lvl in events:
        if prev == 'DETAILED' and lvl != 'DETAILED':
            out.append(t)
        prev = lvl
    return out


def analyse(folder, run_id, bound_write_s=None, bound_change_s=None):
    fp = lambda kind, ext: os.path.join(folder, '%s-%s.%s' % (kind, run_id, ext))
    man = read_json(fp('manifest', 'json'), {}) or {}
    notes = []
    gate = man.get('gate') or man.get('scenario') or ''
    rig = man.get('rig', '')
    anchor = as_int((man.get('timeline') or {}).get('anchor_ms'))
    bounds_source = 'override' if (bound_write_s is not None or bound_change_s is not None) else \
        ('manifest' if man.get('bound_after_write_s') is not None else 'default')
    bound_w = 1000 * (bound_write_s if bound_write_s is not None else as_int(man.get('bound_after_write_s'), BOUND_WRITE_S))
    bound_c = 1000 * (bound_change_s if bound_change_s is not None else as_int(man.get('bound_after_change_s'), BOUND_CHANGE_S))
    sched_eps = man.get('schedule_episodes') or []
    if isinstance(sched_eps, dict):
        sched_eps = [sched_eps]

    samples, sampler_errors, s_first, s_last, sample_secs = read_samples(fp('samples', 'csv'))
    idx = {ix: index_series_facts(rows) for ix, rows in samples.items()}
    grouped = read_json(fp('grouped', 'json'), {}) or {}
    groups = as_list(grouped.get('groups'))
    cat = {i.get('index'): i for i in as_list(grouped.get('indices')) if isinstance(i, dict)}
    log_lines = read_lines(fp('flink-log', 'log'))
    seal_docs, seal_src = read_seal_records(fp('seal-log', 'jsonl'), log_lines, run_id)
    summaries, seals, asserts, job_counts = seal_log_facts(seal_docs)
    unconfirmed_merges = {m.group(1) for l in log_lines for m in [MERGE_UNCONFIRMED_RE.search(l)] if m}
    ck = checkpoint_facts(read_jsonl(fp('flink', 'jsonl')))
    exc_raw = read_json(fp('exceptions', 'json'))
    exc = exc_raw or {}
    entries = ((exc.get('exceptionHistory') or {}).get('entries')) or []
    drv = driver_facts(read_lines(fp('driver', 'log')))
    delete = read_json(fp('delete', 'json'), {}) or {}
    outside = read_jsonl(fp('outside', 'jsonl'))

    if not samples:
        notes.append('no sampler rows')
    if not groups:
        notes.append('no grouped count')

    # documents per (index, seq)
    per_ix_seq, per_ix_total, wmax = {}, {}, {}
    for g in groups:
        ix, seq, n = g.get('index'), g.get('seq'), as_int(g.get('count'), 0)
        seq = as_int(seq)
        per_ix_seq.setdefault(ix, {})[seq] = per_ix_seq.get(ix, {}).get(seq, 0) + n
        per_ix_total[ix] = per_ix_total.get(ix, 0) + n
        w = as_int(g.get('max_window_end'))
        if seq is not None and w is not None and w > wmax.get((seq, ix), -1):
            wmax[(seq, ix)] = w
    with_docs = sorted({s for m in per_ix_seq.values() for s, n in m.items() if s is not None and n > 0} |
                       {s for s, c in job_counts.items() if c > 0})
    sched_k = [as_int(e.get('K')) for e in sched_eps if as_int(e.get('K')) is not None]
    seqs = sched_k if sched_k else with_docs
    extra = [x for x in with_docs if x not in seqs]
    missing = [x for x in seqs if x not in with_docs]
    if extra:
        notes.append('detailed documents in episodeSeq %s, which the schedule does not make detailed' % extra)
    if missing:
        notes.append('no detailed documents for scheduled episode(s) %s' % missing)
    leave_times = leave_detailed_switch_times(log_lines)
    op_end = episode_end_times(log_lines)
    used_leave = set()

    episodes = []
    for k, seq in enumerate(seqs, 1):
        e = {'k': k, 'episodeSeq': seq}
        store_by_ix = {ix: m.get(seq, 0) for ix, m in per_ix_seq.items() if m.get(seq, 0) > 0}
        store = sum(store_by_ix.values())
        job = job_counts.get(seq)
        e['index_set'] = sorted(store_by_ix)
        e['store_by_index'] = store_by_ix
        e['store_count'] = store
        e['job_count'] = job
        e['store_minus_job'] = (store - job) if job is not None else None
        # Completeness is measured only against a job count that has a summary from every router subtask; with
        # one missing the run is invalid (function validity) and completeness is not read.
        n_sub = as_int(man.get('parallelism')) or max([as_int(x.get('numSubtasks'), 0) for x in summaries.get(seq, {}).values()] or [0])
        e['job_count_complete'] = bool(n_sub) and len(summaries.get(seq, {})) == n_sub
        e['completeness_pct'] = (round(100.0 * store / job, 4) if (job and e['job_count_complete']) else None)
        foreign = sum(per_ix_total.get(ix, 0) - store_by_ix[ix] for ix in store_by_ix)
        e['foreign_docs'] = foreign
        e['foreign_share_pct'] = round(100.0 * foreign / (foreign + store), 4) if (foreign + store) else None
        e['indices_per_episode'] = len(store_by_ix)
        seal_recs = seals.get(seq, [])
        designated = None
        seal_only = [r for r in seal_recs if str(r.get('type', 'seal')).lower() == 'seal']
        if gate in ('method', 'restart', 'crash', 'backlog'):
            if seal_only:
                r = seal_only[-1]
                ixs = r.get('indices') if isinstance(r.get('indices'), list) else []
                designated = r.get('index') or (ixs[0] if len(ixs) == 1 else None)
        elif gate == 'naming':
            designated = 'provenance-detailed-ep-%s' % seq
        e['designated_index'] = designated
        e['outside_docs'] = (store - store_by_ix.get(designated, 0)) if designated else None
        e['seal_records'] = len(seal_only)
        if seal_recs:
            s = seal_recs[-1]
            e['seal'] = {k2: s.get(k2) for k2 in ('type', 'episodes', 'index', 'indices', 'jobCount', 'storeCount', 'checkpointId', 'gateSnapshotAt',
                                                  'refEnd', 'sealStartAt', 'rolloverAt', 'rolledOverHere', 'blockAt', 'mergeAt', 'attempts')}
            jc, sc = as_int(s.get('jobCount')), as_int(s.get('storeCount'))
            e['sealed_by_count_step'] = bool(seal_only) and (jc is not None and sc is not None and jc == sc)
            e['rollovers_recorded'] = len({str(r.get('rolloverAt')) for r in seal_only if r.get('rolloverAt') is not None})
        else:
            e['sealed_by_count_step'] = False
            e['rollovers_recorded'] = 0
        # The sealer's own merge: the method policy's warm state also merges, so only this record attributes
        # the 1-segment reading to the sealer.
        if seal_only:
            r = seal_only[-1]
            ba, ma = as_int(r.get('blockAt')), as_int(r.get('mergeAt'))
            call = (ma - ba) if (ba is not None and ma is not None) else None
            rixs = r.get('indices') if isinstance(r.get('indices'), list) else ([r.get('index')] if r.get('index') else [])
            unconf = sorted(ix for ix in rixs if ix in unconfirmed_merges)
            e['sealer_merge'] = {'merge_call_ms': call, 'not_confirmed_lines': unconf,
                                 'confirmed': bool(call is not None and call < MERGE_TIMEOUT_MS and not unconf)}
        else:
            e['sealer_merge'] = None

        # last legitimate write
        last_ix, w_e = None, None
        for ix in store_by_ix:
            w = wmax.get((seq, ix))
            if w is not None and (w_e is None or w > w_e):
                w_e, last_ix = w, ix
        if last_ix is None and store_by_ix:
            last_ix = sorted(store_by_ix)[-1]
        e['last_window_end_ms'] = w_e
        e['last_write_index'] = last_ix
        # The release window end E of the episode, as the job saw it: refEnd of its last seal or count record,
        # else the latest windowEnd of its router summaries. The documents' windowEnd field is the latest tuple
        # time, which trails the processing-time window end when a restored job replays old tuples (in the restart
        # scenario the replayed window can end a minute after the tuples' times).
        E = None
        for r in seal_recs:
            v = as_int(r.get('refEnd'))
            if v is not None and (E is None or v > E):
                E = v
        if E is None:
            ws = [as_int(x.get('windowEnd')) for x in summaries.get(seq, {}).values()]
            ws = [w for w in ws if w]
            E = max(ws) if ws else None
        e['release_window_end_ms'] = E
        L = None
        f = idx.get(last_ix) if last_ix else None
        if f:
            if E is not None:
                cand = [t for t in f['rises'] if t < E + WINDOW_MS - 5000]
            elif w_e is not None:
                cand = [t for t in f['rises'] if t < w_e + WINDOW_MS - 5000]
            else:
                cand = [t for t in f['rises'] if f['first_block'] is None or t <= f['first_block']]
            L = cand[-1] if cand else None
        e['last_write_ms'] = L

        # block of the whole set
        blocks = [idx[ix]['first_block'] if ix in idx else None for ix in store_by_ix]
        B = max(blocks) if blocks and all(b is not None for b in blocks) else None
        sealed1 = [idx[ix]['first_blocked_one_segment'] if ix in idx else None for ix in store_by_ix]
        S = max(sealed1) if sealed1 and all(s is not None for s in sealed1) else None
        e['block_ms'] = B
        e['blocked_one_segment_ms'] = S
        e['never_blocked_indices'] = [ix for ix, b in zip(store_by_ix, blocks) if b is None]
        e['writable_after_last_write_s'] = round((B - L) / 1000.0, 3) if (B is not None and L is not None) else None
        if B is None and L is not None and s_last is not None:
            e['writable_after_last_write_s_censored'] = round((s_last - L) / 1000.0, 3)
        # The switch that ended the episode: the control operator's line, if within 30 s of the scheduled end; else
        # the source's leave-DETAILED switch nearest that end (within 30 s; a restarted control source may log extra
        # switches); else the scheduled time.
        C, nominal = None, None
        se = next((x for x in sched_eps if as_int(x.get('K')) == seq), sched_eps[k - 1] if k - 1 < len(sched_eps) else None)
        if anchor is not None and se is not None and as_int(se.get('EndMs'), -1) >= 0:
            nominal = anchor + as_int(se.get('EndMs'))
        if seq in op_end and (nominal is None or abs(op_end[seq] - nominal) <= 30000):
            C, e['change_source'] = op_end[seq], 'operator-log'
        elif nominal is not None:
            near = [t for t in leave_times if abs(t - nominal) <= 30000 and t not in used_leave]
            if near:
                C = min(near, key=lambda t: abs(t - nominal)); used_leave.add(C); e['change_source'] = 'log'
            else:
                C, e['change_source'] = nominal, 'schedule'
        elif k - 1 < len(leave_times):
            C, e['change_source'] = leave_times[k - 1], 'log-order'
        e['level_change_ms'] = C
        e['change_to_block_s'] = round((B - C) / 1000.0, 3) if (B is not None and C is not None) else None
        if B is None and C is not None and s_last is not None:
            e['change_to_block_s_censored'] = round((s_last - C) / 1000.0, 3)
        e['within_write_bound'] = (e['writable_after_last_write_s'] is not None and e['writable_after_last_write_s'] * 1000 <= bound_w)
        e['within_change_bound'] = (e['change_to_block_s'] is not None and e['change_to_block_s'] * 1000 <= bound_c)
        # Blocked within the write bound, complete, merged to 1 segment at some sample (the merge is not timed).
        e['sealed_complete_within_bound'] = bool(e['within_write_bound'] and S is not None and e['completeness_pct'] == 100.0)
        e['late_writes_after_block'] = sum(idx[ix]['late_writes_after_block'] for ix in store_by_ix if ix in idx)
        e['times_measured_or_censored'] = bool(
            (e['writable_after_last_write_s'] is not None or e.get('writable_after_last_write_s_censored') is not None) and
            (e['change_to_block_s'] is not None or e.get('change_to_block_s_censored') is not None))
        episodes.append(e)

    # run level
    detailed_indices = sorted(set(per_ix_total) | set(idx))
    empty = sorted(ix for ix in detailed_indices if per_ix_total.get(ix, 0) == 0 and ix in cat and as_int(cat[ix].get('docs.count'), 0) == 0)
    # the alias's current write index (open for the next episode, or the unused bootstrap index of the
    # naming scenario) is empty by design; the others count as empty indices
    empty_sealed = [ix for ix in empty if not (ix in idx and idx[ix]['last_is_write_index'])]
    rej_exc = sum(1 for en in entries if BLOCK_RE.search(json.dumps(en)))
    rej_log = sum(1 for l in log_lines if BLOCK_RE.search(l) and 'EPISODE-SEAL' not in l)
    assert_log = sum(1 for l in log_lines if 'assert-fail' in l)   # the same events as the seal-log documents
    late_total = sum(f['late_writes_after_block'] for f in idx.values())
    run = {
        'job_failures': len(entries), 'expected_job_failures': as_int(man.get('expected_job_failures'), 0),
        'rejected_writes_exceptions': rej_exc, 'rejected_writes_log_lines': rej_log,
        'assertion_failures': max(len(asserts), assert_log), 'late_writes_after_block': late_total,
        'empty_indices': empty_sealed, 'empty_indices_incl_write_index': empty, 'detailed_indices': detailed_indices, 'docs_without_episode': sum(m.get(None, 0) for m in per_ix_seq.values()),
        'sampler_errors': sampler_errors, 'sampler_indices': len(samples), 'seal_log_sources': seal_src,
        'driver': drv,
        'checkpoints': {k: v for k, v in ck.items() if k != 'by_id'},
        'outside_actions': [o for o in outside if o.get('action') not in ('heartbeat',)],
    }

    # delete of episode 1
    dl = {}
    if delete:
        acts = as_list(delete.get('actions'))
        whole = sum(as_int(a.get('bytes_before'), 0) for a in acts if a.get('kind') == 'delete-index' and _ok(a))
        dbq_share = 0.0
        for a in acts:
            if a.get('kind') == 'delete-by-query':
                tot = as_int(a.get('episode_docs'), 0) + as_int(a.get('foreign_docs'), 0)
                dbq_share += as_int(a.get('bytes_before'), 0) * (as_int(a.get('episode_docs'), 0) / tot if tot else 0)
        denom = whole + dbq_share
        after = {i.get('index'): i for i in as_list(delete.get('indices_after')) if isinstance(i, dict)}
        dl = {
            'episode': delete.get('episode'),
            'share_bytes_freed_at_once_pct': round(100.0 * whole / denom, 4) if denom else None,
            'docs_deleted_after': sum(as_int(after.get(a.get('index'), {}).get('docs.deleted'), 0) for a in acts if a.get('kind') == 'delete-by-query'),
            'foreign_docs_touched': sum(as_int(a.get('foreign_docs'), 0) for a in acts),
            'call_time_ms': sum(_call_ms(a) for a in acts),
            'unblock_needed': any(a.get('unblock_needed') for a in acts),
            'actions': [{'index': a.get('index'), 'kind': a.get('kind'), 'ok': _ok(a)} for a in acts],
            'all_ok': all(_ok(a) for a in acts) if acts else False,
        }
    run['delete'] = dl

    valid, vreasons, vfacts = validity(man, gate, episodes, run, summaries, sched_eps, sample_secs, sampler_errors,
                                       len(samples), sum(len(v) for v in samples.values()), bool(grouped), exc_raw is not None)
    run['validity'] = vfacts
    verdict, reasons, checks = judge(gate, rig, episodes, run, sched_eps, valid, vreasons)
    preds = predictions(gate, episodes, run)
    # The published manifests carry prereg_commit, new ones do not; it is copied when present.
    prereg = {'prereg_commit': man['prereg_commit']} if 'prereg_commit' in man else {}
    return {'run_id': run_id, 'scenario': man.get('scenario'), 'gate': gate, 'rig': rig, **prereg,
            'rehearsal': man.get('rehearsal'), 'harness_commit': man.get('harness_commit'), 'anchor_ms': anchor,
            'bound_after_write_s': bound_w / 1000, 'bound_after_change_s': bound_c / 1000, 'bounds_source': bounds_source,
            'valid': valid, 'validity_reasons': vreasons,
            'episodes': episodes, 'run': run, 'checks': checks, 'verdict': verdict, 'verdict_reasons': reasons,
            'predictions': preds, 'notes': notes}


def validity(man, gate, eps, run, summaries, sched_eps, sample_secs, sampler_errors, sampler_indices, sampler_rows, grouped_present, exceptions_read):
    """-> (valid, reasons, facts). Every condition is computed from the raw files, none is read by hand."""
    reasons, facts = [], {}
    if man.get('status') != 'collected':
        reasons.append('status %s' % man.get('status'))
    if not man.get('chain_ok'):
        reasons.append('chain check')
    expected = as_int(man.get('expected_job_failures'), 0)
    if not exceptions_read:
        reasons.append('exception history not read')
    elif run['job_failures'] != expected:
        reasons.append('job failures %d (expected %d)' % (run['job_failures'], expected))
    if as_int(man.get('driver_exit')) != 0:
        reasons.append('load driver exit %s' % man.get('driver_exit'))
    target = as_int((man.get('workload') or {}).get('rps'))
    share = RATE_SHARE.get(gate, RATE_SHARE_DEFAULT)
    rps = run['driver'].get('achieved_rps')
    facts['rate_target'], facts['rate_min_share'], facts['rate_achieved'] = target, share, rps
    if not target or rps is None or rps < share * target:
        reasons.append('generator %s rec/s below %d %% of %s' % (rps, round(100 * share), target))
    tl = man.get('timeline') or {}
    t0 = as_int(man.get('load_launch_actual_ms'), as_int(tl.get('load_launch_ms')))
    t1 = as_int(tl.get('tail_end_ms'))
    if t0 is None or t1 is None or t1 <= t0:
        reasons.append('no timeline for the sampler coverage')
    else:
        want = range(t0 // 1000, t1 // 1000)
        got = sum(1 for x in want if x in sample_secs)
        cov = got / float(len(want))
        facts['sampler_coverage'] = round(cov, 4)
        facts['sampler_seconds'] = [got, len(want)]
        if cov < COVERAGE_MIN:
            reasons.append('sampler coverage %.1f %% (%d of %d s)' % (100 * cov, got, len(want)))
    if sampler_indices == 0:
        reasons.append('no sampler rows')
    facts['sampler_rows'], facts['sampler_errors'] = sampler_rows, sampler_errors
    if sampler_errors > SAMPLER_ERRORS_MAX * (sampler_rows + sampler_errors):
        reasons.append('sampler errors %d of %d rows' % (sampler_errors, sampler_rows + sampler_errors))
    if not grouped_present:
        reasons.append('no grouped count')
    if run['seal_log_sources']['records'] == 0:
        reasons.append('seal log not read')
    n_sub = as_int(man.get('parallelism'))
    seqs = [e['episodeSeq'] for e in eps]
    short = []
    for seq in seqs:
        subs = summaries.get(seq, {})
        want_n = n_sub or max([as_int(s.get('numSubtasks'), 0) for s in subs.values()] or [0])
        if not want_n or len(subs) != want_n:
            short.append('%s: %d of %s' % (seq, len(subs), want_n))
    if short:
        reasons.append('summaries per subtask: %s' % ', '.join(short))
    n_expected = len(sched_eps) if sched_eps else 3
    if len(eps) != n_expected or not all(e['store_count'] > 0 or (e['job_count'] or 0) > 0 for e in eps):
        reasons.append('detailed episodes found: %d with documents or a job count, %d expected' %
                       (sum(1 for e in eps if e['store_count'] > 0 or (e['job_count'] or 0) > 0), n_expected))
    untimed = [e['episodeSeq'] for e in eps if not e['times_measured_or_censored']]
    if untimed:
        reasons.append('times neither measured nor censored for episode(s) %s' % untimed)
    if gate in POLICY_BY_GATE:
        want_p = POLICY_BY_GATE[gate]
        got_p = (man.get('opensearch_layer') or {}).get('detailed_policy_id') or None
        if got_p != want_p:
            reasons.append('ISM policy on provenance-detailed-000001 %s (expected %s)' % (got_p, want_p))
    if not man.get('rehearsal'):
        if man.get('harness_clean') is not True:
            reasons.append('harness tree not clean')
        hc, xh = str(man.get('harness_commit') or ''), str(man.get('expect_harness_commit') or '')
        if xh and not hc.startswith(xh):
            reasons.append('harness commit %s, expected %s' % (hc[:12], xh))
        if man.get('expect_jar_sha256') and man.get('jar_sha256') != man.get('expect_jar_sha256'):
            reasons.append('jar SHA-256 %s, expected %s' % (man.get('jar_sha256'), man.get('expect_jar_sha256')))
    return (not reasons), reasons, facts


def _ok(a):
    att = a.get('attempts') or []
    if isinstance(att, dict):
        att = [att]
    return bool(att) and bool(att[-1].get('ok'))


def _call_ms(a):
    att = a.get('attempts') or []
    if isinstance(att, dict):
        att = [att]
    return sum(max(0, as_int(x.get('t_call_end_ms'), 0) - as_int(x.get('t_call_start_ms'), 0)) for x in att)


# ------------------------------------------------------------------------------------------- verdicts
def judge(gate, rig, eps, run, sched_eps, valid=True, vreasons=()):
    """-> (verdict, reasons, checks). Order of the checks: see the module docstring."""
    checks = {}

    def all_eps(fn):
        return bool(eps) and all(fn(e) for e in eps)

    def any_measured_wrong(key, ok):
        return any(e[key] is not None and not ok(e[key]) for e in eps)

    # read before validity: a measured wrong value
    early = {
        'rejected_writes_0': run['rejected_writes_exceptions'] == 0 and run['rejected_writes_log_lines'] == 0,
        'assertion_failures_0': run['assertion_failures'] == 0,
        'completeness_100': not any_measured_wrong('completeness_pct', lambda v: v == 100.0),
        'foreign_0': not any_measured_wrong('foreign_docs', lambda v: v == 0),
        'outside_0': not any_measured_wrong('outside_docs', lambda v: v == 0),
        'late_writes_0': run['late_writes_after_block'] == 0,
    }
    exact = {
        'completeness_100': all_eps(lambda e: e['completeness_pct'] == 100.0),
        'foreign_0': all_eps(lambda e: e['foreign_docs'] == 0),
        'outside_0': all_eps(lambda e: e['outside_docs'] == 0),
        'rejected_writes_0': early['rejected_writes_0'],
    }
    if gate == 'method':
        checks.update(exact)
        checks.update({
            'assertion_failures_0': early['assertion_failures_0'],
            'late_writes_0': early['late_writes_0'],
            'every_episode_sealed': all_eps(lambda e: e['seal_records'] >= 1 and not e['never_blocked_indices'] and e['block_ms'] is not None),
            'block_within_write_bound': all_eps(lambda e: e['within_write_bound']),
            'block_within_change_bound': all_eps(lambda e: e['within_change_bound']),
            'job_failures_0': run['job_failures'] == 0,
            'store_equals_job': all_eps(lambda e: e['store_minus_job'] == 0),
            'one_index_per_episode': all_eps(lambda e: e['indices_per_episode'] == 1),
            'all_sealed_by_count_step': all_eps(lambda e: e['sealed_by_count_step']),
            'every_index_blocked_one_segment': all_eps(lambda e: e['blocked_one_segment_ms'] is not None),
            'delete_100pct_bytes': run['delete'].get('share_bytes_freed_at_once_pct') == 100.0,
            'delete_0_docs_deleted': run['delete'].get('docs_deleted_after') == 0,
            'delete_0_foreign': run['delete'].get('foreign_docs_touched') == 0,
        })
        hard = [k for k in FALSIFIERS_BEFORE_VALIDITY if not early[k]]
        if hard:
            return 'falsified', hard + [k for k, v in checks.items() if not v and k not in hard], checks
        if not valid:
            return 'invalid', list(vreasons), checks
        bad = [k for k, v in checks.items() if not v]
        fals = [k for k in bad if k in FALSIFIERS]
        if fals:
            return 'falsified', fals + [k for k in bad if k not in fals], checks
        return ('pass' if not bad else 'fail-criterion'), bad, checks
    if gate in ('restart', 'crash', 'backlog'):
        checks.update(exact)
        if gate == 'restart':
            checks.update({
                'job_failures_1': run['job_failures'] == 1,
                'restored_from_checkpoint': (run['checkpoints'].get('restored') or 0) >= 1,
                'every_episode_sealed': all_eps(lambda e: e['seal_records'] >= 1 and not e['never_blocked_indices']),
            })
        if gate == 'crash':
            ep1 = eps[0] if eps else None
            checks.update({
                'job_failures_1': run['job_failures'] == 1,
                'one_rollover_for_episode_1': bool(ep1) and ep1['rollovers_recorded'] <= 1 and ep1['indices_per_episode'] == 1,
                'episode_1_blocked_one_segment': bool(ep1) and ep1['blocked_one_segment_ms'] is not None,
                'no_empty_index': len(run['empty_indices']) == 0,
            })
        hard = [k for k in ('rejected_writes_0', 'completeness_100', 'foreign_0', 'outside_0') if not early[k]]
        if hard:
            return 'fail', hard + [k for k, v in checks.items() if not v and k not in hard], checks
        if not valid:
            return 'invalid', list(vreasons), checks
        bad = [k for k, v in checks.items() if not v]
        return ('pass' if not bad else 'fail'), bad, checks
    if gate in ('polled', 'count'):
        per = [e['foreign_docs'] == 0 and e['indices_per_episode'] == 1 and e['within_write_bound'] for e in eps]
        checks['episodes_meeting_method_criteria'] = sum(per)
        checks['reaches_method_criteria_on_all'] = bool(per) and all(per) and len(eps) == (len(sched_eps) if sched_eps else 3)
        if not valid:
            return 'invalid', list(vreasons), checks
        return ('benefit-void' if checks['reaches_method_criteria_on_all'] else 'benefit-holds'), \
            (['this baseline reaches foreign 0, 1 index per episode and the bound on every episode'] if checks['reaches_method_criteria_on_all'] else []), checks
    if gate == 'naming':
        per = [e['sealed_complete_within_bound'] for e in eps]
        checks['episodes_sealed_within_bound'] = sum(per)
        checks['reaches_sealed_within_bound_on_all'] = bool(per) and all(per) and len(eps) == (len(sched_eps) if sched_eps else 3)
        checks['rejected_writes_0'] = exact['rejected_writes_0']
        if not valid:
            return 'invalid', list(vreasons), checks
        return ('benefit-void' if checks['reaches_sealed_within_bound_on_all'] else 'benefit-holds'), \
            (['the idle close seals every episode complete within the bound'] if checks['reaches_sealed_within_bound_on_all'] else []), checks
    return 'unknown', ['unknown gate %r' % gate], checks


def predictions(gate, eps, run):
    """What the schedule lets one expect of each scenario, read off the run (reported, not part of the verdict)."""
    p = {}
    if eps:
        p['writable_after_last_write_s'] = [e['writable_after_last_write_s'] for e in eps]
        p['writable_after_last_write_s_censored'] = [e.get('writable_after_last_write_s_censored') for e in eps]
    if gate == 'polled' and eps:
        p['episode_2_in_at_least_2_indices'] = len(eps) >= 2 and eps[1]['indices_per_episode'] >= 2
        p['at_least_one_empty_index'] = len(run['empty_indices']) >= 1
        p['every_episode_writable_over_bound_or_shared'] = all((not e['within_write_bound']) or e['foreign_docs'] > 0 for e in eps)
    if gate == 'count' and len(eps) >= 3:
        p['episode_1_exact'] = eps[0]['indices_per_episode'] == 1 and eps[0]['foreign_docs'] == 0
        p['episode_2_in_2_indices'] = eps[1]['indices_per_episode'] == 2
        p['episode_3_tail_in_open_index'] = bool(eps[2]['never_blocked_indices'])
    if gate == 'naming' and eps:
        p['change_to_block_s'] = [e['change_to_block_s'] for e in eps]
        p['episodes_within_write_bound'] = sum(1 for e in eps if e['within_write_bound'])
    return p


# ------------------------------------------------------------------------------------------- CLI
SUMMARY_COLS = ['run_id', 'scenario', 'gate', 'rig', 'harness_commit', 'valid', 'validity_reasons', 'verdict', 'verdict_reasons', 'episodes', 'completeness_pct', 'foreign_docs',
                'indices_per_episode', 'writable_after_last_write_s', 'change_to_block_s', 'sealed_within_bound',
                'job_failures', 'rejected_writes', 'late_writes', 'delete_share_pct', 'delete_docs_deleted', 'delete_foreign',
                'checkpoint_max_ms', 'checkpoints_completed', 'notes']


def summary_row(a):
    eps = a['episodes']
    j = lambda key: ' | '.join('' if e.get(key) is None else str(e.get(key)) for e in eps)
    r = a['run']
    return {'run_id': a['run_id'], 'scenario': a['scenario'], 'gate': a['gate'], 'rig': a['rig'],
            'harness_commit': (a.get('harness_commit') or '')[:7], 'valid': a['valid'], 'validity_reasons': '; '.join(a['validity_reasons']),
            'verdict': a['verdict'],
            'verdict_reasons': '; '.join(a['verdict_reasons']), 'episodes': len(eps), 'completeness_pct': j('completeness_pct'),
            'foreign_docs': j('foreign_docs'), 'indices_per_episode': j('indices_per_episode'),
            'writable_after_last_write_s': j('writable_after_last_write_s'), 'change_to_block_s': j('change_to_block_s'),
            'sealed_within_bound': j('sealed_complete_within_bound'), 'job_failures': r['job_failures'],
            'rejected_writes': r['rejected_writes_exceptions'] + r['rejected_writes_log_lines'], 'late_writes': r['late_writes_after_block'],
            'delete_share_pct': r['delete'].get('share_bytes_freed_at_once_pct'), 'delete_docs_deleted': r['delete'].get('docs_deleted_after'),
            'delete_foreign': r['delete'].get('foreign_docs_touched'), 'checkpoint_max_ms': r['checkpoints'].get('duration_ms_max'),
            'checkpoints_completed': r['checkpoints'].get('completed_unique'), 'notes': '; '.join(a['notes'])}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('folder')
    ap.add_argument('--run-id')
    ap.add_argument('--summary-csv')
    ap.add_argument('--bound-after-write-s', type=int)
    ap.add_argument('--bound-after-change-s', type=int)
    args = ap.parse_args(argv)
    if args.run_id:
        ids = [args.run_id]
    else:
        ids = sorted(os.path.basename(p)[len('manifest-'):-len('.json')] for p in glob.glob(os.path.join(args.folder, 'manifest-*.json')))
    if not ids:
        print('no manifest-*.json in %s' % args.folder, file=sys.stderr)
        return 2
    rows = []
    for rid in ids:
        a = analyse(args.folder, rid, args.bound_after_write_s, args.bound_after_change_s)
        with open(os.path.join(args.folder, 'analysis-%s.json' % rid), 'w', encoding='utf-8') as f:
            json.dump(a, f, indent=1, sort_keys=False, default=str)
        rows.append(summary_row(a))
        print('%s  %-8s %-14s %s' % (rid, a['gate'], a['verdict'], '; '.join(a['verdict_reasons']) or ('' if a['valid'] else '; '.join(a['validity_reasons']))))
    if args.summary_csv:
        with open(args.summary_csv, 'w', encoding='utf-8', newline='') as f:
            w = csv.DictWriter(f, fieldnames=SUMMARY_COLS)
            w.writeheader()
            w.writerows(rows)
    return 0


if __name__ == '__main__':
    sys.exit(main())

#!/usr/bin/env python3
"""Recompute Table 1 and Table 2 of the article, and the other numbers its text gives, from the raw files in data/.

Run from the repository root:

    python analysis/make_tables.py

Python 3 standard library only. The per-run values come from experiments/episode-seal/Analyze-EpisodeSeal.py,
called as a module, so this script reads data/ and writes nothing. Each recomputed value is printed next to the
published one with "match" or "MISMATCH". The exit code is 1 if anything does not match, else 0.
"""
import glob
import importlib.util
import json
import os
import sys

sys.dont_write_bytecode = True      # importing the analysis script must not leave __pycache__ behind

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, 'data')
ANALYSER = os.path.join(ROOT, 'experiments', 'episode-seal', 'Analyze-EpisodeSeal.py')

# Table 1: setup -> run ids (three repetitions of the proposed method, one run per baseline), all in data/laptop.
TABLE1_RUNS = [
    ('Proposed method', ['20261125T153651Z-method-r1', '20261125T161646Z-method-r2', '20261125T165646Z-method-r3']),
    ('Age-based policy', ['20261125T155645Z-polled-r1']),
    ('Count rollover', ['20261125T163645Z-count-r1']),
    ('Index per episode', ['20261125T171647Z-naming-r1']),
]
# Published Table 1: per episode, per setup: (indices holding the episode, writable time after the last write, s).
TABLE1 = {
    1: {'Proposed method': ('1', '1.0-5.0'), 'Age-based policy': ('1', '136.0'),
        'Count rollover': ('1', '1.0'), 'Index per episode': ('1', '91.0')},
    2: {'Proposed method': ('1', '3.0-6.0'), 'Age-based policy': ('2', '135.0'),
        'Count rollover': ('2', '1.0'), 'Index per episode': ('1', '92.0')},
    3: {'Proposed method': ('1', '3.0-6.0'), 'Age-based policy': ('2', '195.0'),
        'Count rollover': ('2', '> 278.0'), 'Index per episode': ('1', '91.0')},
}
# Published Table 2: (folder, run id, row label, longest writable time after the last write, s,
#                     longest time from the level change to the write block, s).
TABLE2 = [
    ('laptop', '20261125T153651Z-method-r1', 'Single machine, repetition 1', '6.0', '62.9'),
    ('laptop', '20261125T161646Z-method-r2', 'Single machine, repetition 2', '3.0', '59.9'),
    ('laptop', '20261125T165646Z-method-r3', 'Single machine, repetition 3', '6.0', '61.9'),
    ('laptop', '20261125T173646Z-restart-r1', 'Single machine, task manager restart', '2.0', '59.0'),
    ('laptop', '20261125T175645Z-crash-r1', 'Single machine, failure after rollover', '9.0', '60.9'),
    ('laptop', '20261125T181645Z-backlog-r1', 'Single machine, backlog', '5.0', '63.0'),
    ('cloud', '20261125T161246Z-method-r1', 'Cloud, 3 workers, repetition 1', '6.0', '61.9'),
    ('cloud', '20261125T163250Z-method-r2', 'Cloud, 3 workers, repetition 2', '4.0', '59.9'),
    ('cloud', '20261125T165250Z-method-r3', 'Cloud, 3 workers, repetition 3', '3.0', '57.9'),
    ('cloud', '20261125T171250Z-method-r1', 'Cloud, 1 worker', '5.0', '60.9'),
]
EPISODE_DOCS = {1: 3000, 2: 6000, 3: 4500}
METHOD_GATES = ('method', 'restart', 'crash', 'backlog')

failures = 0


def line(label, got, published):
    global failures
    ok = got == published
    failures += 0 if ok else 1
    print('  %-58s %-20s published %-20s %s' % (label, got, published, 'match' if ok else 'MISMATCH'))


def load_analyser():
    spec = importlib.util.spec_from_file_location('analyze_episode_seal', ANALYSER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def analyse_all(module):
    """{(folder, run id): analysis} for every run manifest in data/laptop and data/cloud."""
    out = {}
    for folder in ('laptop', 'cloud'):
        for path in sorted(glob.glob(os.path.join(DATA, folder, 'manifest-*.json'))):
            run_id = os.path.basename(path)[len('manifest-'):-len('.json')]
            out[(folder, run_id)] = module.analyse(os.path.join(DATA, folder), run_id)
    return out


def span(values):
    """One value, or "low-high" when the repetitions differ."""
    low, high = min(values), max(values)
    return low if low == high else '%s-%s' % (low, high)


def writable(episode):
    """Writable time after the last write; "> x" when an index of the episode was never blocked."""
    value = episode['writable_after_last_write_s']
    if value is None:
        return '> %.1f' % episode['writable_after_last_write_s_censored']
    return '%.1f' % value


def table1(runs):
    print('\nTable 1. Detailed capture episodes and indices, single machine (times in seconds, 1 s sampling)')
    for k in (1, 2, 3):
        for setup, run_ids in TABLE1_RUNS:
            episodes = [runs[('laptop', r)]['episodes'][k - 1] for r in run_ids]
            line('episode %d, %s: indices' % (k, setup),
                 span([str(e['indices_per_episode']) for e in episodes]), TABLE1[k][setup][0])
            times = [writable(e) for e in episodes]
            if len(times) > 1:
                times = sorted(times, key=float)
                shown = times[0] if times[0] == times[-1] else '%s-%s' % (times[0], times[-1])
            else:
                shown = times[0]
            line('episode %d, %s: writable after last write' % (k, setup), shown, TABLE1[k][setup][1])


def table2(runs):
    print('\nTable 2. Proposed method runs: the longest value over the three episodes of a run (seconds)')
    for folder, run_id, label, after_write, after_change in TABLE2:
        episodes = runs[(folder, run_id)]['episodes']
        line('%s: after last write' % label,
             '%.1f' % max(e['writable_after_last_write_s'] for e in episodes), after_write)
        line('%s: after level change' % label,
             '%.1f' % max(e['change_to_block_s'] for e in episodes), after_change)


def other_numbers(runs):
    print('\nOther numbers in the text')
    line('runs analysed (9 single machine, 4 cloud)', str(len(runs)), '13')
    line('runs that pass the validity checks of the analysis', str(sum(a['valid'] for a in runs.values())), '13')

    all_episodes = [(key, a, e) for key, a in runs.items() for e in a['episodes']]
    for k in (1, 2, 3):
        counts = sorted({e['store_count'] for _, a, e in all_episodes if e['k'] == k and a['gate'] != 'restart'})
        line('documents in episode %d, runs without a restart' % k,
             ', '.join(str(c) for c in counts), str(EPISODE_DOCS[k]))
    restart = [a for a in runs.values() if a['gate'] == 'restart'][0]
    line('documents in episode 2, restart run (more than 6000)',
         'more than 6000' if restart['episodes'][1]['store_count'] > 6000 else str(restart['episodes'][1]['store_count']),
         'more than 6000')

    line('lowest completeness of any episode in any run, %',
         '%.1f' % min(e['completeness_pct'] for _, _, e in all_episodes), '100.0')
    line('documents of other episodes, all runs', str(sum(e['foreign_docs'] for _, _, e in all_episodes)), '0')
    line('rejected writes, all runs', str(sum(a['run']['rejected_writes_exceptions'] + a['run']['rejected_writes_log_lines']
                                              for a in runs.values())), '0')
    line('writes after the block, all runs', str(sum(a['run']['late_writes_after_block'] for a in runs.values())), '0')
    method = [(a, e) for _, a, e in all_episodes if a['gate'] in METHOD_GATES]
    line('proposed method: documents outside the episode index', str(sum(e['outside_docs'] for _, e in method)), '0')
    line('proposed method: episodes seen blocked with 1 segment',
         '%d of %d' % (sum(e['blocked_one_segment_ms'] is not None for _, e in method), len(method)),
         '%d of %d' % (len(method), len(method)))
    line('single machine, method: episodes where store = reported sum',
         '%d of %d' % (sum(e['store_minus_job'] == 0 for (f, _), a, e in all_episodes if f == 'laptop' and a['gate'] in METHOD_GATES),
                       sum(1 for (f, _), a, e in all_episodes if f == 'laptop' and a['gate'] in METHOD_GATES)),
         '18 of 18')

    empty = lambda ids: sum(len(runs[('laptop', r)]['run']['empty_indices']) for r in ids)
    line('empty closed indices, proposed method (3 runs)', str(empty(TABLE1_RUNS[0][1])), '0')
    line('empty indices, age-based policy', str(empty(TABLE1_RUNS[1][1])), '4')
    count_run = runs[('laptop', TABLE1_RUNS[2][1][0])]
    never = count_run['episodes'][2]['never_blocked_indices']
    line('count rollover: documents in the index never blocked',
         ', '.join(str(count_run['episodes'][2]['store_by_index'][ix]) for ix in never), '1500')

    backlog = [a for a in runs.values() if a['gate'] == 'backlog'][0]['run']
    line('backlog: records per second sent', '%.1f' % backlog['driver']['achieved_rps'], '14590.4')
    line('backlog: longest checkpoint, ms', str(backlog['checkpoints']['duration_ms_max']), '3888')
    line('runs where dropping the episode 1 index freed 100 % of its bytes',
         str(sum(a['run']['delete'].get('share_bytes_freed_at_once_pct') == 100.0 for a in runs.values())), '13')


def delete_vs_drop():
    print('\nShared index against one index per episode (data/delete-vs-drop/raw.jsonl, MB = 1,000,000 bytes)')
    with open(os.path.join(DATA, 'delete-vs-drop', 'raw.jsonl'), encoding='utf-8-sig') as f:
        rows = [json.loads(x) for x in f if x.strip()]
    shared = [r for r in rows if r.get('case') == 'shared']
    size = lambda r, stage: r[stage]['total']['store.size']
    mb = lambda stage: ['%.1f' % (size(r, stage) / 1e6) for r in shared]
    line('repetitions of the shared-index case', str(len(shared)), '3')
    line('shared index before the delete, MB', span(mb('before')), '29.1-29.4')
    line('delete by query: repetitions where no space was freed',
         str(sum(size(r, 'after_delete') >= size(r, 'before') for r in shared)), '3')
    line('after a forced segment merge, MB', span(mb('after_merge')), '22.7-22.9')


def main():
    runs = analyse_all(load_analyser())
    table1(runs)
    table2(runs)
    other_numbers(runs)
    delete_vs_drop()
    print('\n%s' % ('All values match.' if not failures else '%d value(s) do not match.' % failures))
    return 1 if failures else 0


if __name__ == '__main__':
    sys.exit(main())

#!/usr/bin/env python3
"""Recompute the data behind Figure 4 of the article (life of each detailed index on the single machine) and draw it.

Run from the repository root:

    python analysis/make_fig4.py [--out <folder>] [--no-plot]

Reads data/laptop (1 s samples, run manifest, grouped count) of one run per setup. Writes fig4-timeline.csv and,
if matplotlib is installed, fig4-timeline.png and fig4-timeline.svg to <repo>/results/ (or --out). The CSV needs
the Python 3 standard library only. The drawing is a plain one, not a copy of the published figure.

Times are seconds from the anchor of the run (the start minute of the schedule); negative means before it.
  created_s             first sample that shows the index
  first_write_s         first sample at which its indexing counter rose
  first_docs_visible_s  first sample at which it showed documents
  last_write_s          last sample at which its indexing counter rose
  block_s               first sample that shows a write block or a read-only block
Empty cells: the event did not happen. open_end: never blocked. The bar of an index runs from its first write
(an empty index: from its creation, or the anchor if later) to its block (never blocked: to the last sample).
"""
import argparse
import csv
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, 'data', 'laptop')

SETUPS = [
    ('Proposed method (repetition 1)', '20261125T153651Z-method-r1'),
    ('Age-based policy (2 min, 1 min poll)', '20261125T155645Z-polled-r1'),
    ('Count rollover (3,000 documents, 1 s check)', '20261125T163645Z-count-r1'),
    ('Index per episode (90 s idle close)', '20261125T171647Z-naming-r1'),
]
COLUMNS = ['setup', 'index', 'index_name', 'episode', 'empty', 'documents', 'created_s', 'first_write_s',
           'first_docs_visible_s', 'last_write_s', 'block_s', 'open_end', 'bar_start_min', 'bar_end_min']


def read_json(name):
    with open(os.path.join(DATA, name), encoding='utf-8-sig') as f:
        return json.load(f)


def read_samples(run_id):
    """{index name: its sample rows in time order}."""
    by_index = {}
    with open(os.path.join(DATA, 'samples-%s.csv' % run_id), encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            if row['kind'] == 'sample':
                by_index.setdefault(row['index'], []).append(row)
    for rows in by_index.values():
        rows.sort(key=lambda r: int(r['t_ms']))
    return by_index


def run_data(setup, run_id):
    """-> (rows of the CSV for one run, [(start_min, end_min, episode number) of the scheduled episodes])."""
    manifest = read_json('manifest-%s.json' % run_id)
    anchor = manifest['timeline']['anchor_ms']
    number = {e['K']: n for n, e in enumerate(manifest['schedule_episodes'], 1)}     # episodeSeq -> 1, 2, 3
    bands = [(e['StartMs'] / 60000.0, e['EndMs'] / 60000.0, number[e['K']]) for e in manifest['schedule_episodes']]
    episode_of = {g['index']: number.get(g['seq']) for g in read_json('grouped-%s.json' % run_id)['groups']}

    out = []
    seconds = lambda t: None if t is None else round((t - anchor) / 1000.0, 3)
    for name, rows in sorted(read_samples(run_id).items(), key=lambda kv: (int(kv[1][0]['t_ms']), kv[0])):
        created = int(rows[0]['t_ms'])
        first_write = last_write = first_docs = block = None
        total, documents = 0, 0
        for r in rows:
            t = int(r['t_ms'])
            if int(r['index_total']) > total:
                total = int(r['index_total'])
                first_write = t if first_write is None else first_write
                last_write = t
            docs = int(r['docs_count'])
            documents = max(documents, docs)
            if docs > 0 and first_docs is None:
                first_docs = t
            if block is None and 'true' in (r['blocks_write'].lower(), r['blocks_read_only'].lower()):
                block = t
        if documents == 0 and rows[-1]['is_write_index'].lower() == 'true':
            continue        # the empty index that waits for the next episode is not drawn
        start = seconds(first_write) if first_write is not None else max(seconds(created), 0)
        end = seconds(block if block is not None else int(rows[-1]['t_ms']))
        out.append({'setup': setup, 'index': 'Index %d' % (len(out) + 1), 'index_name': name,
                    'episode': episode_of.get(name), 'empty': documents == 0, 'documents': documents,
                    'created_s': seconds(created), 'first_write_s': seconds(first_write),
                    'first_docs_visible_s': seconds(first_docs), 'last_write_s': seconds(last_write),
                    'block_s': seconds(block), 'open_end': block is None,
                    'bar_start_min': round(start / 60.0, 4), 'bar_end_min': round(end / 60.0, 4)})
    return out, bands


def write_csv(rows, path):
    with open(path, 'w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator='\n')
        w.writeheader()
        w.writerows(rows)


def draw(plt, Patch, Line2D, setups, out_dir):
    colours = {1: '#4c78a8', 2: '#f58518', 3: '#54a24b', None: '#ffffff'}
    fig, axes = plt.subplots(len(setups), 1, sharex=True, figsize=(11, 10),
                             gridspec_kw={'height_ratios': [len(rows) + 1.2 for _, rows, _ in setups]})
    x_end = max(r['bar_end_min'] for _, rows, _ in setups for r in rows)
    for ax, (setup, rows, bands) in zip(axes, setups):
        for start, end, episode in bands:
            ax.axvspan(start, end, color=colours[episode], alpha=0.12, lw=0)
        for y, r in enumerate(rows):
            width = r['bar_end_min'] - r['bar_start_min']
            ax.barh(y, width, left=r['bar_start_min'], height=0.6, color=colours[r['episode']],
                    edgecolor='#333333', linewidth=0.8, hatch='///' if r['empty'] else None)
            if r['last_write_s'] is not None:
                ax.plot([r['last_write_s'] / 60.0] * 2, [y - 0.38, y + 0.38], color='black', lw=2)
            if r['open_end']:
                ax.annotate('', xy=(r['bar_end_min'] + 0.45, y), xytext=(r['bar_end_min'], y),
                            arrowprops={'arrowstyle': '->', 'color': '#333333'})
            ax.text(r['bar_end_min'] + (0.55 if r['open_end'] else 0.12), y,
                    'empty' if r['empty'] else '{:,} docs'.format(r['documents']), va='center', fontsize=8)
        ax.set_yticks(range(len(rows)))
        ax.set_yticklabels([r['index'] for r in rows], fontsize=8)
        ax.set_ylim(len(rows) - 0.4, -0.6)
        ax.set_title(setup, loc='left', fontsize=10)
    axes[-1].set_xlim(0, x_end + 1.9)
    axes[-1].set_xticks(range(0, int(x_end) + 2))
    axes[-1].set_xlabel('minutes from the start minute of the schedule')
    handles = [Patch(facecolor=colours[k], edgecolor='#333333', label='documents of episode %d' % k) for k in (1, 2, 3)]
    handles += [Patch(facecolor='white', edgecolor='#333333', hatch='///', label='empty index'),
                Patch(facecolor='#999999', alpha=0.2, label='scheduled detailed episode (shaded)'),
                Line2D([], [], color='black', marker='|', linestyle='none', markersize=12, markeredgewidth=2,
                       label='last write'),
                Line2D([], [], color='#333333', marker='>', linestyle='-', label='not blocked at the last sample')]
    fig.legend(handles=handles, loc='lower center', ncol=4, fontsize=8, frameon=False)
    fig.suptitle('Detailed indices, first write to write block (single machine, parallelism 8)', fontsize=11)
    fig.tight_layout(rect=(0, 0.06, 1, 0.97))
    for ext in ('png', 'svg'):
        path = os.path.join(out_dir, 'fig4-timeline.%s' % ext)
        fig.savefig(path, dpi=150)
        print('wrote', path)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--out', default=os.path.join(ROOT, 'results'), help='output folder (default: <repo>/results)')
    ap.add_argument('--no-plot', action='store_true', help='write the CSV only')
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    setups = []
    for setup, run_id in SETUPS:
        rows, bands = run_data(setup, run_id)
        setups.append((setup, rows, bands))
    all_rows = [r for _, rows, _ in setups for r in rows]
    path = os.path.join(args.out, 'fig4-timeline.csv')
    write_csv(all_rows, path)
    print('wrote %s (%d indices)' % (path, len(all_rows)))
    if args.no_plot:
        return 0

    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D
        from matplotlib.patches import Patch
    except ImportError:
        print('matplotlib is not installed, so no drawing was made. The CSV above is complete. '
              'To draw, install it (python -m pip install matplotlib) and run again.', file=sys.stderr)
        return 0
    draw(plt, Patch, Line2D, setups, args.out)
    return 0


if __name__ == '__main__':
    sys.exit(main())

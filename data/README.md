# Raw data

The raw files of the article's runs. `python analysis/make_tables.py`, run from the repository root, recomputes the
published numbers from them.

| Folder | Content |
|---|---|
| `laptop` | nine runs on the single machine, 2026-11-25 |
| `cloud` | four runs on the cloud machines, 2026-11-25 |
| `delete-vs-drop` | the check of a delete by query against dropping an index, 2026-12-01 |

The licence of the data is [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## Which run is which

The run id is the start time in UTC, the scenario and the repetition. All ids start with `20261125T`.

| Run id (without the date) | Folder | Table 1 | Table 2 row |
|---|---|---|---|
| `153651Z-method-r1` | `laptop` | proposed method | single machine, repetition 1 |
| `161646Z-method-r2` | `laptop` | proposed method | single machine, repetition 2 |
| `165646Z-method-r3` | `laptop` | proposed method | single machine, repetition 3 |
| `155645Z-polled-r1` | `laptop` | age-based policy | |
| `163645Z-count-r1` | `laptop` | count rollover | |
| `171647Z-naming-r1` | `laptop` | index per episode | |
| `173646Z-restart-r1` | `laptop` | | task manager restart |
| `175645Z-crash-r1` | `laptop` | | failure between rollover and block |
| `181645Z-backlog-r1` | `laptop` | | backlog |
| `161246Z-method-r1` | `cloud` | | 3 workers, repetition 1 |
| `163250Z-method-r2` | `cloud` | | 3 workers, repetition 2 |
| `165250Z-method-r3` | `cloud` | | 3 workers, repetition 3 |
| `171250Z-method-r1` | `cloud` | | 1 worker |

Figure 4 uses the four runs `153651Z-method-r1`, `155645Z-polled-r1`, `163645Z-count-r1` and `171647Z-naming-r1`.

## Files of one run

`<id>` is the run id.

| File | Content |
|---|---|
| `manifest-<id>.json` | settings of the run: scenario, workload, level schedule, timeline, versions, checksums, machines, outcome of the steps |
| `samples-<id>.csv` | the 1 s samples of every detailed index |
| `flink-<id>.jsonl` | polls of the job state and of the checkpoint statistics |
| `outside-<id>.jsonl` | actions of the script outside the job that rolls over or closes indices (only in the count and index-per-episode runs; all manifests name such a file, also those of runs without it) |
| `grouped-<id>.json` | document count by index and `episodeSeq`, taken after the load and before the deletion |
| `delete-<id>.json` | the deletion of the episode 1 documents: indices before and after, actions, bytes. `ok` is the outcome of a call. `failures` is 1 in every file although no call failed: all 13 calls deleted a whole index, the answer to that has no `failures` field, and the script counts the missing field as one |
| `seal-log-<id>.jsonl` | dump of the index `episode-seal-log`: the report of each subtask and the record of each closed episode |
| `ism-explain-<id>.json` | answer of OpenSearch Index State Management for each detailed index at the end |
| `exceptions-<id>.json` | the exception history of the Flink job |
| `plan-<id>.json` | the job plan of Flink, used to check how operators are chained |
| `flink-log-<id>.log` | selected lines of the job manager and task manager logs |
| `driver-<id>.log` | output of the load generator |
| `background-<id>.log` | output of the background jobs of the run script (sampler and others); PowerShell also wrote the text of those scripts into it, with the internal names they had then |
| `analysis-<id>.json` | result of `experiments/episode-seal/Analyze-EpisodeSeal.py` for the run |
| `results-episode-seal-<scenario>-<time>.csv` | one summary row written by the run script; its time can differ from the run id by one second |
| `analysis-summary.csv` | one row per run of the folder, written by the analysis script |

## Main columns of the samples CSV

| Column | Meaning |
|---|---|
| `t_ms`, `t_end_ms` | start of the sample and the time when all answers were in |
| `kind` | `sample`, or `error` for a failed statistics or settings call; a failed lookup of the write alias gives no such row |
| `index` | name of the index |
| `docs_count`, `docs_deleted` | live and deleted documents |
| `index_total` | indexing counter of the index; a rise means a write |
| `segments`, `store_bytes` | segment count and size on disk |
| `blocks_write`, `blocks_read_only` | the write block and the read-only block |
| `is_write_index` | true for the index the write alias points to |

## Time and episodes

- All times in the files are milliseconds since 1970-01-01 UTC, unless a name says otherwise.
- `timeline.anchor_ms` in the manifest is the start minute of the run. The level schedule counts from it.
- Episodes 1, 2 and 3 of the article are `episodeSeq` 2, 4 and 6. The job counts every level change, so the periods
  between the detailed episodes take the other numbers.
- One sample per second is taken, so a measured time has a step of about 1 s.

## Words used in manifests and analysis files

- `gate` and `scenario` name the setup: `method` (proposed method), `polled` (age-based policy), `count`
  (count rollover), `naming` (index per episode), `restart`, `crash`, `backlog`.
- `verdict` is the pass or fail mark of the analysis script. In these data it is `pass` for the runs of the proposed
  method (with the restart, crash and backlog runs) and `benefit-holds` for the three baselines. `benefit-holds` means
  that the baseline did not reach what was asked of the method, so the method keeps its advantage.
- The bounds `bound_after_write_s` = 19 and `bound_after_change_s` = 85 are the script's own limits: seconds from the
  last write to the write block, and from the level change to the write block. The article reports the measured times.
- `valid` says that the run passed the checks of the analysis script, for example the job ran the expected jar.
- `rig` is the kind of installation: `laptop` is the single machine, `multihost` is the cloud machines. Container names
  start with `pav2-` on the single machine and, for the workers, with `pav2mh` on the cloud machines. The files of this
  repository use the prefix `idxseal-` for the single machine; the data keep the names of the runs.

## What was changed in this copy

Local paths, the name of the computer and names of private places were replaced. Measured values were not changed.

| File and field | Change |
|---|---|
| `manifest-*`: `jar`, `detailed_template` (13 runs) | the path to the repository was removed, so it is relative |
| `manifest-*`: `rig_detail.compose_file` (9 single-machine runs) | the same |
| `manifest-*`: `rig_detail.host` (9 single-machine runs) | the computer name became `single-node-machine` |
| `manifest-*`: `harness` (13 runs) | the name of a private repository was removed |
| `manifest-*`: `prereg_path` (13 runs) | became `not published` |
| `background-*` (13 runs), two lines each | a path to an internal plan became `internal experiment plan, not published` |

All other files are byte for byte as they were collected or analysed. The commit hashes in the manifests stay; the
table in the [main README](../README.md) says what each one means.

## What is not here

- the logs of the run queue and the logs of the helper scripts that watched the cloud machines;
- one rehearsal run on the cloud machines, which was not counted;
- the documents of the indices themselves. The files hold counters, samples and logs.

## The folder `delete-vs-drop`

`raw.jsonl` holds three repetitions of each case, made by `experiments/delete-vs-drop/delete_vs_drop.py`.
`calibration.txt` records how the document size was chosen. `raw-attempt1-not-counted.jsonl` is a first attempt that
is not counted: the store size was read from a cache and the merge ran before the deleted documents could be removed.

## Configuration files and their checksums

Three JSON files of this repository are kept byte for byte as in the runs, so you can check the sums recorded in the
manifests (`sha256sum <file>`):

| Manifest field | File |
|---|---|
| `detailed_template_sha256` | `deploy/opensearch/episode-seal/index-template.provenance-detailed.json` |
| `ism_policy_sha256` (proposed method, restart, crash, backlog) | `deploy/opensearch/episode-seal/ism-policy.provenance-episode-seal.json` |
| `ism_policy_sha256` (age-based policy) | `experiments/episode-seal/opensearch/ism-policy.episode-polled-2m.json` |

Their `description` fields still use internal names of the project and of a private repository for that reason.

## Check the files

`SHA256SUMS` lists every file of this folder except itself and this README.

Linux or Git Bash:

```bash
cd data && sha256sum -c SHA256SUMS
```

Windows PowerShell, from the repository root (prints nothing but the last line if all files are right):

```powershell
Set-Location data
Get-Content SHA256SUMS | ForEach-Object {
    $sum, $file = $_ -split '  ', 2
    if ((Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash -ne $sum) { "DIFFERS: $file" }
}
"checked"
```

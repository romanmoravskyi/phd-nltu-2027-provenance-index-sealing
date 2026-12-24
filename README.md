# Provenance index sealing

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25597086.svg)](https://doi.org/10.5281/zenodo.25597086)

Code, experiment scripts and raw data of one article about closing an OpenSearch provenance index when a
detailed-capture episode of an Apache Flink job ends.

> R. Moravskyi, Y. Levus. Improvement of a Lifecycle Control Method for Provenance Metadata Indices in Stream
> Processing Software. *Scientific Bulletin of UNFU*, vol. 37, no. 1, 2027. Accepted. The DOI will be added
> here when the issue is out.

The job uses the provenance library **phd-urd**, version 1.0.0. Its source is included in `src/libs/phd-urd`. The
library is developed in its own repository: https://github.com/romanmoravskyi/phd-urd

## What the method does

A stream job can switch its provenance level at run time. At the detailed level it stores, for each result, every input
that produced it. In this job provenance is stored for anomalous windows: one result is one such one-minute window of one
sensor. One continuous period at that level is an *episode*. The usual index policies look at the age, size or document
count of an index, so they know nothing about episodes. They can split one episode over two indices or leave its index
open long after the last write.

Here the job itself closes the index. After an episode ends, the sealing step waits until all three parts of the
closing condition hold:

1. every parallel subtask has reported how many detailed documents it sent for the episode;
2. a Flink checkpoint has completed, and the sealing step took its part of that checkpoint after the last report came
   in;
3. the store counts no fewer documents of the episode than the sum of the reports.

Then it rolls the write alias over to a new index, blocks writes to the old one and merges it to one segment.

```mermaid
flowchart LR
    C[Level change ends the episode] --> W[Last 60 s window closes]
    W --> R[Each router subtask reports its document count]
    R --> K[Checkpoint completes after the last report]
    K --> Q{Store count at least the reported sum?}
    Q -- no --> K
    Q -- yes --> S[Roll over, block writes, merge to one segment]
```

Where to look in the code, under
`src/jobs/episode-seal-job/src/main/java/org/romanmoravskyi/phd/usecases/episodeseal/`:

| Class | Role |
|---|---|
| `operator/EpisodeControlOperator` | stamps readings with the level and episode number, sends the marker that ends an episode |
| `operator/EpisodeRouterOperator` | sends documents to the sink, counts them, reports the count when the episode has drained |
| `operator/EpisodeSealer` | checks the closing condition, then rolls over, blocks and merges |
| `store/HttpEpisodeStore` | the calls to OpenSearch |

## Check the published numbers

This needs Python 3 only (checked with 3.14): no Docker, no packages, about 2 seconds.

```bash
python analysis/make_tables.py
```

The command recomputes Tables 1 and 2 from the raw files in `data/`, prints them next to the published values and
exits with an error if one differs. It does not write into `data/`.

Expected Table 1, single machine, time from the last write of an episode to the write block, in seconds, and the
number of indices that hold the episode:

| Setup | Episode 1 | Episode 2 | Episode 3 |
|---|---|---|---|
| Proposed method, 3 runs | 1.0–5.0, 1 index | 3.0–6.0, 1 index | 3.0–6.0, 1 index |
| Age-based policy | 136.0, 1 index | 135.0, 2 indices | 195.0, 2 indices |
| Count rollover | 1.0, 1 index | 1.0, 2 indices | more than 278.0, 2 indices |
| Index per episode | 91.0, 1 index | 92.0, 1 index | 91.0, 1 index |

Expected Table 2, the longest of the three episodes, in seconds:

| Run of the proposed method | Last write to block | Level change to block |
|---|---|---|
| Single machine, repetitions 1, 2, 3 | 6.0, 3.0, 6.0 | 62.9, 59.9, 61.9 |
| Single machine, task manager restart | 2.0 | 59.0 |
| Single machine, failure between rollover and block | 9.0 | 60.9 |
| Single machine, backlog | 5.0 | 63.0 |
| Cloud, 3 workers, repetitions 1, 2, 3 | 6.0, 4.0, 3.0 | 61.9, 59.9, 57.9 |
| Cloud, 1 worker | 5.0 | 60.9 |

The data of Figure 4 come from the 1 s samples of four runs. The script writes them to `results/`. The drawing needs
`python -m pip install matplotlib`:

```bash
python analysis/make_fig4.py
```

The original analysis script writes its full report per run. It writes next to the raw files, so run it on a copy:

```bash
mkdir -p results && cp -r data/laptop results/laptop-check
python experiments/episode-seal/Analyze-EpisodeSeal.py results/laptop-check --summary-csv results/laptop-summary.csv
```

## Build

Requirements: JDK 17, Maven 3.6 or newer, .NET SDK 8 or newer with the .NET 8 runtime, Git. The runs also need
Docker with Compose, Python 3 and PowerShell. The scripts were used in Windows PowerShell 5.1 on the single machine
and in PowerShell 7 inside the Linux driver container in the cloud.

On Windows clone into a short folder such as `C:\src`, or turn long paths on with
`git config --global core.longpaths true`. The longest path in the repository has about 150 characters.

```bash
git clone https://github.com/romanmoravskyi/phd-nltu-2027-provenance-index-sealing.git
cd phd-nltu-2027-provenance-index-sealing
mvn -B package
dotnet build -c Release src/experiments/shared/load-driver
```

Maven builds the included library first and the job second, runs 18 unit tests and makes
`src/jobs/episode-seal-job/target/episode-seal-job-2.0.0.jar`.

Your jar will not have the SHA-256 that the run manifests record. The archive holds file times, comments were edited for
publication, and the original was built with a slightly later commit of `phd-urd`, which added licence headers and
project data. The instructions in all classes are the same (compared with `javap -c`). Only the line numbers in the
class files differ, because comments were edited.

The job is the one of the published runs, so it keeps parts that these runs do not use: the methods `rollover` and
`forceMerge` of `OpenSearchAdminClient`, which nothing calls, two counters of `StorageLifecycleCoordinator` that stay at
zero, and `config.properties`, which a cluster run does not read (the job has no use for 18 of its 45 keys). The part of
the job that closes an index is `EpisodeSealer`.

Tests of the scripts:

```powershell
./experiments/episode-seal/tests/Test-EpisodeSealCommon.ps1
python experiments/episode-seal/tests/test_analyze_episode_seal.py
python experiments/episode-seal/tests/test_background_scripts.py
./deploy/multihost/hypercare/tests/Test-WatchRig.ps1
```

`Test-WatchRig.ps1` needs WSL with a distribution named `Ubuntu` and Python 3 in it. The queue runner of the cloud
driver works on Linux only, and so does its test. On Windows run it in WSL:
`python3 deploy/multihost/hypercare/tests/test_hypercare.py`.

## Run on one machine

The published runs used a machine with 16 cores (22 logical processors, `cpu_count` in the manifests) and 32 GB of
memory. The task manager container is limited to 4 CPUs and 4 GB. How much memory is enough was not measured.

Run the commands from the root of the repository. If Windows refuses to run scripts, first allow them for the current
window with `Set-ExecutionPolicy -Scope Process Bypass`.

The containers ask for no password, so `deploy/docker-compose.yml` opens their ports only on `127.0.0.1`. Do not open
them to a network: anyone who reaches the Flink port can run code on your computer.

One run of the method takes about 20 minutes:

```powershell
./experiments/episode-seal/Run-EpisodeSeal.ps1 -Scenario method -Rehearsal
```

The script starts the containers it needs from `deploy/docker-compose.yml`, submits the job, sends the load, samples the
indices once a second, deletes the index of episode 1 and analyses the run. **Each run first removes the containers and
volumes of the Compose project `provenance-index-sealing`**, so do not keep other data in it. The output goes to
`results/episode-seal-<date>/`. The switch `-Rehearsal` marks a run as not counted. Without it the script also needs a
Git checkout with no local changes.

Other values of `-Scenario`: `polled` (age-based policy), `count` (count rollover), `naming` (index per episode),
`restart`, `crash`, `backlog`.

All nine runs of the article take about 3 hours:

```powershell
./experiments/episode-seal/Invoke-EpisodeSealQueue.ps1 -Queue ./experiments/episode-seal/queue.laptop.txt
```

The queue file sets another output folder: `results/episode-seal-single-machine/`.

What to expect on another machine:

- **Compare these first:** completeness 100 %, one index per episode for `method`, no job failures. They held in all
  `method` runs of the article and in the check runs below.
- **The document counts can differ.** Every `method` run of the article gave 3,000, 6,000 and 4,500 documents. Two check
  runs of this repository in December 2026 gave the same counts: one on cloud machines and one on a laptop on mains
  power. The job groups readings into one-minute windows by the clock of the machine, so the counts depend on when the
  readings arrive. A machine that is under load, on battery or throttled can therefore give other counts. Two earlier
  check runs on the same laptop, partly on battery, passed with 2,961, 5,841 and 3,896 documents, and with 3,000, 6,222
  and 4,459. In the second of them the processor clock was measured, and it fell by about 40 % on battery. This is the
  likely cause, not a proven one. In both runs episode 2, planned to end 2 s before a window closes, ended one window
  later.
- **Look at the load too.** The load driver writes `produced=1945000` to the `driver-*.log` file of a full run on one
  machine, except `backlog`. In the first laptop run on battery it was 1930000.
- **The seconds differ too.** They depend on when a checkpoint falls and on the 1 s sampling step.

The check that a deletion by query frees no disk space before a merge is separate and takes about 2 minutes:
see [`experiments/delete-vs-drop`](experiments/delete-vs-drop/README.md).

To remove the containers and volumes:

```powershell
docker compose -f deploy/docker-compose.yml down -v
```

## Run on several machines

`deploy/multihost` holds the Terraform files and scripts for five Hetzner Cloud machines: one for the store, Kafka and
the job manager, three workers and a driver. In November 2026 the machines were rented for 1.9 hours, for setup, one
trial run and the four published runs. All five machines together cost about 0.67 US dollars per started hour without
VAT at the prices of 2026-11-25, so the two started hours cost about 1.34 US dollars. **A server is billed while it
exists, also when it is powered off.** Prices and machine types change, so check them first. A Hetzner account has a
limit on dedicated processors; this layout needs 16.

The scripts were edited for publication and then checked on real machines on 2026-12-24 with one `method` run and one
worker (two CCX23 machines and one CPX42). The run passed with 3,000, 6,000 and 4,500 documents. From `terraform apply`
to the end of `terraform destroy` it took 27 minutes, which is one started hour, about 0.39 US dollars at the prices of
2026-11-25. The layout with three workers was not run again after the edit, and the automatic removal of machines was
never used on real machines. The names in the scripts start with `pav2mh`, the prefix of the original rig.

The services on these machines ask for no password and listen on every interface. Only the Hetzner firewall in
`hetzner/main.tf` keeps them off the internet. If you start the machines by hand, close the public ports first.

You need Terraform, the `hcloud` command line tool with a context for your project, and an SSH key that is already in
that project. The Terraform state file holds the private SSH key of the rig, so do not share it. `.gitignore` leaves it
out.

1. In `deploy/multihost/hetzner`, copy `terraform.tfvars.example` to `terraform.tfvars` and fill it in. Set the
   token with `Set-HcloudToken.ps1`.
2. `terraform init`, then `terraform apply`. This starts paid machines. Wait until the file
   `/var/lib/pav2mh-ready` exists on every machine, a few minutes.
3. From the repository root run
   `./deploy/multihost/Initialize-Driver.ps1 -DriverAddr <public address> -IdentityFile <private key> -Queue ./experiments/episode-seal/queue.cloud.txt -Start`.
   The key is the private half of the SSH key named in `terraform.tfvars`; the default is `~/.ssh/id_ed25519`. It copies
   the current commit of this repository and the jar to the driver and starts the queue there. It needs a full Git clone
   with no local changes, not a ZIP archive. To rent one worker, set `worker_count = 1` in `terraform.tfvars` before
   step 2, add `-HypercareOverride 'RIG_HOSTS=10.0.0.2 10.0.0.3'` and use a queue that names only that worker.
4. Follow the queue and copy the results with
   `./deploy/multihost/hypercare/Watch-Rig.ps1 -DriverAddr <public address> -IdentityFile <private key>`.
   The files go to the folder `pav2mh-rig-sync` in your home folder, not to `results/`. `-LocalDir` sets another one.
   This script runs on Windows only. On another system copy the folder
   `/root/phd-nltu-2027-provenance-index-sealing/results` from the driver with `scp -r`.
5. **`terraform destroy`** removes everything. Nothing is destroyed by itself: the automatic removal in
   `deploy/multihost/hypercare` is off by default. Then look in the Hetzner console that no server, address or volume
   is left, because they cost money while they exist.

## Data

[`data/README.md`](data/README.md) describes every file. In short:

| Folder | Content |
|---|---|
| `data/laptop` | nine runs on the single machine, 2026-11-25 |
| `data/cloud` | four runs on the cloud machines, 2026-11-25 |
| `data/delete-vs-drop` | the deletion check, 2026-12-01 |

- Episodes 1, 2 and 3 of the article are `episodeSeq` 2, 4 and 6 in the files. The job counts every level change, so
  the periods between the detailed episodes take the other numbers.
- `gate` in the manifests and analysis files names the setup, and with it the pass criteria that the analysis script
  applies. `verdict` in the analysis files is the result. The limits were 19 s from the last write to the block and 85 s
  from the level change to the block. The article reports the measured times and does not use these limits.
- Names and local paths were removed from this copy. Measured values were not changed. `data/README.md` lists every
  replaced field, and `data/SHA256SUMS` holds the checksums of the published files.

### Commit hashes in the data

The run manifests hold commit hashes of the private repositories in which the work was done. The hashes stay in the
data as they were recorded. The analysis compares two of the fields below, `harness_commit` and `jar_sha256`, with
their expected values to decide whether a run is valid. You cannot open these commits. This is what they mean:

| Field | Value starts with | Meaning |
|---|---|---|
| `harness_commit`, `expect_harness_commit` | `7b1f4ff` | the run and analysis scripts, 2026-11-25, in the private repository of the experiment code |
| `prereg_commit` | `ad7b0d5` | the experiment plan, 2026-11-25, in the private repository of the dissertation; the plan is not published |
| `frozen_commit` | `e3d4075` | the load generator and the shared index templates, 2026-09-26, in the private repository of the earlier studies |
| `jar_sha256`, `expect_jar_sha256` | `b016c85d` | SHA-256 of the job jar used in all 13 runs |
| `ism_policy_sha256` | `1f37ff1f` | `deploy/opensearch/episode-seal/ism-policy.provenance-episode-seal.json` |
| `ism_policy_sha256` | `e10d1b57` | `experiments/episode-seal/opensearch/ism-policy.episode-polled-2m.json` |
| `detailed_template_sha256` | `4aacae60` | `deploy/opensearch/episode-seal/index-template.provenance-detailed.json` |

The last three are files of this repository, byte for byte as in the runs, so you can check their sums. That is also why
their `description` fields still use internal names of the project and of a private repository.

## Notes on the article

- **Shared metadata are outside the closed index.** A detailed document holds its readings and a reference
  (`sharedSubgraphRef`) to a block with the sensor's location, firmware version and update time. Each distinct block is
  stored once, in the separate index behind the alias `provenance-subgraphs-write`. The method does not close, merge or
  delete that index. To hand over an episode with these metadata, export the referenced blocks too. Deleting the index
  of an episode does not delete them. See `EpisodeRouterOperator.routeDetailed`.
- **Settings that the article does not describe.** The storage of repeated metadata blocks once, as above, was on in all
  runs (`--dedup.enabled true`). While the job is at the detailed level, a coordinator sets the refresh interval of the
  write index to 30 s. The sealing step refreshes the index before it counts, so the closing condition does not
  depend on this interval.
- **Episode 2 of the restart run has 6,510 documents, not 6,000.** The article explains why it holds more documents than
  the schedule fixes, but does not give the number: the restored job saw the level change later than planned, so the
  episode lasted longer. The job reported 6,510 documents and the store held 6,510.
- **The last write is read from the store's indexing counter.** The article describes it as the last rise of the
  episode's document count. The scripts use the counter `index_total`, which rises when a document is written. The
  visible count `docs_count` rises only when the index is refreshed, up to 30 s later. Taken from `docs_count`, the
  times of the method runs in Table 1 would be 0 to 2 s. The published values are those from `index_total`.
- **The level change is the moment in the job's log**, not the moment in the schedule. The two differ by less
  than 0.1 s, except at the end of episode 2 of the restart run, where the restored job changed the level 17 s late.
- **The sealing step also waits 2 s.** It accepts a checkpoint only if its own part was taken at least 2 s after the end
  of the last window (`episode.seal.gate.offset.ms`). The article does not mention this setting.
- **One branch was never reached in a run.** If the condition is met too late and the next episode is already being
  written, the method closes both episodes together in one index. Unit tests cover this case, the runs do not.

## Limits

- The store was one OpenSearch node, and each provenance index had one shard and no replicas.
- The levels changed by a fixed schedule, not by a live controller.
- Each baseline and each fault check is one run.
- The raw data hold counters, samples and logs, not the provenance documents themselves.

## Licence and origin

- Code: [Apache License 2.0](LICENSE), see also [NOTICE](NOTICE). Data in `data/`:
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

The provenance model follows
GeneaLog (Palyvos-Giannas et al., 2018) and its successor Ananke (Palyvos-Giannas et al., *PVLDB* 14(3), 2021,
https://github.com/dmpalyvos/ananke), both under the Apache License 2.0. Most of the derived code is in the
included library. NOTICE lists the files.

The readings and the sensor metadata are generated by `src/experiments/shared/load-driver`. No third-party data set is
used.

To cite, use the article above. [`CITATION.cff`](CITATION.cff) holds the same data. Releases of this repository are
archived on Zenodo: https://doi.org/10.5281/zenodo.25597086

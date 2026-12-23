<#
.SYNOPSIS
  Runs the episode-seal experiment: one scenario, one or more repetitions, on a single machine or on the
  multi-machine rig.

.DESCRIPTION
  The Flink job writes detailed provenance documents during detailed-capture episodes. The experiment measures
  how soon after an episode its OpenSearch index is closed (write block and merge), whether the index holds the
  whole episode and nothing else, and what it costs to delete one episode later. The job is
  src/jobs/episode-seal-job (job.type=episode-seal).

  Scenarios (table in EpisodeSeal.Common.ps1, Get-EpisodeScenario):
    method   episode.mode=seal; the job's ISM policy without the age condition, installed only in seal mode
             (deploy/opensearch/episode-seal/ism-policy.provenance-episode-seal.json, id provenance-episode-seal)
    polled   episode.mode=off;  ISM 2 min age, 1 min poll, no jitter, warm merge + read-only
             (opensearch/ism-policy.episode-polled-2m.json)
    count    episode.mode=off;  no ISM policy; Poll-CountRollover.ps1 every 1 s, rollover at -CountMaxDocs
    naming   episode.mode=naming; no ISM policy; Close-IdleEpisodes.ps1 every 1 s, close after -IdleSeconds
    restart  method + one TaskManager killed at 6:53 (docker kill, then docker start after -RestartDelaySeconds)
    crash    method + test.crash.after.rollover.episode = the first detailed episode (episodeSeq 2)
    backlog  method at 15 000 rec/s

  One repetition:
    1. reset the stack and apply the OpenSearch layer for the scenario: cluster settings (ISM job interval
       1 min, jitter 0), the scenario's ISM policy (or none), the index templates, bootstrap indices with their
       write aliases, Kafka topics.
    2. upload -Jar; choose the anchor minute (the first minute boundary at least -AnchorLeadSeconds ahead);
       submit with the schedule offsets counted from it; wait for RUNNING.
    3. chain check: one node of the job plan must hold the -ChainPatterns strings in order (window, process
       function, episode-router, detailed sink writer). Sealing relies on these operators running in one task.
       Otherwise the job is cancelled and the repetition fails before any load.
    4. start the 1 s sampler (Watch-DetailedIndices.ps1), the Flink poller (Watch-FlinkJob.ps1, job state
       and checkpoints) and the scenario's outside script.
    5. launch the load driver -LoadLeadSeconds before the anchor for -Minutes minutes (ends about 12:40).
       Restart: kill and restart the TaskManager at the scheduled second.
    6. at -DeleteAtSeconds after the anchor (14:40): refresh, count grouped by index and episodeSeq (with
       the first and last windowEnd of each group), then delete the first detailed episode (episodeSeq 2 under
       the default schedule): an index holding only it is deleted whole, an index holding others too loses it
       by delete-by-query (unblocked first if the call is refused by a block). Times, bytes and docs.deleted
       before and after go to delete-<runId>.json.
    7. -TailSeconds more of sampling (2 min), then collect: episode-seal-log dump, ISM explain, the job's
       exception history, filtered JobManager and TaskManager log lines, checkpoint record; cancel the job.
    8. manifest-<runId>.json (jar SHA-256, commit, timeline, every parameter), one CSV row, and
       Analyze-EpisodeSeal.py on the run (metrics, validity, verdict) unless -SkipAnalysis.

  Rigs:
    laptop     one machine: deploy/docker-compose.yml (containers idxseal-*, one TaskManager of 8 slots,
               parallelism 8; JobManager and TaskManager share the volume at /data/flink, so the checkpoint
               directory file:///data/flink/checkpoints is shared and a restarted job restores from it).
               Ports: Flink 8101, OpenSearch 9220, Kafka 9112. This script and the load driver run on the same
               machine. The reset runs "docker compose down -v": it deletes the volumes of this stack.
    multihost  several machines: deploy/multihost/ (Reset-MultiHostInfra.ps1). The checkpoint directory stays
               local to each machine: no checkpoint.dir is passed. Runs in the driver container, also under the
               queue runner deploy/multihost/hypercare/hypercare.py.

  Counted runs and rehearsals: without -Rehearsal a run is counted. It needs a git checkout of this repo with a
  clean tree, so that the manifest names the exact code. With -Rehearsal the run does the same steps, is marked
  "rehearsal": true and needs neither; use it for a trial run or from a downloaded archive.

  Output: <repo>/results/<Campaign>/ (git-ignored, so it keeps the tree clean), or -OutDir. Per repetition, all
  named with the run id: manifest, samples (1 s sampler CSV), flink (job poller JSON lines), outside (poller or
  closer JSON lines), grouped, delete, seal-log, ism-explain, exceptions, plan, flink-log, driver, background
  (background job output), analysis; one results CSV per invocation. The script writes
  "Wrote N row(s) -> <csv>" at the end, which both queue runners read.

  Needs: Docker, the .NET SDK (load driver), Python 3 (analysis), curl, and the built job jar (-Jar).

.EXAMPLE
  # trial run of the method scenario on a single machine, output in results/trial
  ./experiments/episode-seal/Run-EpisodeSeal.ps1 -Scenario method -Rehearsal -Campaign trial

.EXAMPLE
  # counted run on a single machine; refuses if the checkout or the jar is not the expected one
  ./experiments/episode-seal/Run-EpisodeSeal.ps1 -Scenario polled -ExpectHarnessCommit <sha> -ExpectJarSha256 <sha256>
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('method', 'polled', 'count', 'naming', 'restart', 'crash', 'backlog')]
    [string]$Scenario,

    [ValidateSet('laptop', 'multihost')]
    [string]$Rig = 'laptop',

    # The episode-seal job jar. Relative paths resolve against the repo root.
    [string]$Jar = 'src/jobs/episode-seal-job/target/episode-seal-job-2.0.0.jar',
    [string]$EntryClass = 'org.romanmoravskyi.phd.JobRunner',

    # Optional guards of a counted run: the commit of this repo (7 to 40 hex digits) and the SHA-256 of the jar
    # that the run must use. Compared only when given; the script refuses to start on a difference.
    [string]$ExpectHarnessCommit = '',
    [string]$ExpectJarSha256 = '',
    # Marks the run as not counted and skips the checks for a git commit and a clean tree.
    [switch]$Rehearsal,
    # Output folder. Default: <repo>/results/<Campaign>, with Campaign = episode-seal-<yyyy-MM-dd> (UTC).
    [string]$OutDir = '',
    [string]$Campaign = '',

    [int]$Reps = 1,
    [int]$FirstRep = 1,

    # Workload: 5 000 sensors in 100 locations (50 per location), 1 500 of them anomalous, so one window gives
    # 1 500 detailed documents.
    [int]$Minutes = 13,
    [int]$Rps = 0,                # 0 = the scenario's rate (2 500; backlog 15 000)
    [int]$Sensors = 5000,
    [int]$Locations = 100,
    [int]$LocationsPerRegion = 10,
    [double]$AnomalyShare = 0.3,
    [int]$AnomalyOffsetMin = 1,
    [ValidateSet('edge', 'sustained')][string]$AnomalyMode = 'sustained',
    [int]$MetadataUpdateMinutes = 5,

    # Schedule of the capture level, offsets from the anchor minute.
    [string]$Schedule = '0s:SUMMARY,30s:DETAILED,150s:SUMMARY,178s:DETAILED,418s:NONE,485s:DETAILED,665s:SUMMARY',
    [int]$AnchorLeadSeconds = 100,   # minimum time from job submission to the anchor
    [int]$LoadLeadSeconds = 20,      # the load starts this long before the anchor
    [int]$LateLaunchToleranceSeconds = 5,
    [int]$DeleteAtSeconds = 880,     # 14:40
    [int]$TailSeconds = 120,
    [int]$KillAtSeconds = -2,        # -2 = the scenario's (restart: 413 = 6:53), -1 = never
    [int]$RestartDelaySeconds = 5,

    # Baselines.
    [long]$CountMaxDocs = 3000,
    [int]$IdleSeconds = 90,

    # Instruments.
    [int]$SamplerIntervalMs = 1000,
    [int]$FlinkPollMs = 2000,

    # Job settings.
    [int]$CheckpointIntervalMs = 5000,
    [int]$CheckpointMinPauseMs = 2000,
    [string]$CheckpointDir = '',     # '' = laptop rig file:///data/flink/checkpoints, multihost not passed (local to each machine)
    [switch]$NoCoordinator,          # storage.coordinator.enabled=false (by default it is on; in this job it never demotes, it only relaxes the refresh interval)
    [int]$ControlPollMs = 5000,
    [string[]]$ChainPatterns = @('Window(TumblingProcessingTimeWindows(60000)', 'anomaly-detection-result-process-function', 'episode-router', 'tiered-provenance-opensearch-sink: Writer'),
    [int]$Parallelism = 0,           # 0 = every slot (laptop rig 8; multihost workers x -Slots)

    # Time bounds handed to the analysis, in seconds.
    # Write: 2 gate offset + 5 interval + 2 minimum pause + 5 checkpoint duration + 1 refresh and count + 2 rollover
    # and block + 2 sampler = 19 s; change: 55 + 19 + 5 = 79 s and 62 + 19 = 81 s, under 85 s.
    [int]$BoundAfterWriteSeconds = 19,
    [int]$BoundAfterChangeSeconds = 85,

    [int]$LoadDriverGraceSeconds = 300,
    [switch]$SkipAnalysis,
    [switch]$KeepJobOnError,

    # --- laptop rig (single machine) ---
    [string]$ComposeFile = '',
    [int]$LaptopPartitions = 8,

    # --- multihost rig (meaning as in deploy/multihost/Reset-MultiHostInfra.ps1) ---
    [string]$ServiceAddr = '',
    [string]$ServiceHostEntry = '',
    [string]$ServiceDockerHost = '',
    [string]$PrometheusDockerHost = 'service',
    [string]$KafkaDockerHost = 'service',
    [string]$KafkaAddr = '',
    [string]$KafkaHostEntry = '',
    [string[]]$WorkerAddrs = @(),
    [string[]]$WorkerDockerHosts = @(),
    [string[]]$AllWorkerDockerHosts = @(),
    [int]$Slots = 4,
    [int]$Partitions = 24,
    [string]$TmMemLimit = '4g',
    [string]$TmProcessSize = '3g',
    [switch]$HostNetwork,
    [string]$ServiceMachine = '',
    [string]$WorkerMachine = '',
    [string]$DriverMachine = '',
    [string]$KafkaMachine = ''
)

$ErrorActionPreference = 'Stop'
$HarnessDir = $PSScriptRoot
$RepoRoot = Split-Path (Split-Path $HarnessDir -Parent) -Parent
$MultiHostDir = Join-Path $RepoRoot 'deploy/multihost'
. (Join-Path $MultiHostDir 'MultiHost.Common.ps1')
. (Join-Path $HarnessDir 'EpisodeSeal.Common.ps1')

$OpenSearchDir = Join-Path $RepoRoot 'deploy/opensearch'
$LoadDriverProject = Join-Path $RepoRoot 'src/experiments/shared/load-driver'

$Sc = Get-EpisodeScenario $Scenario
if ($Rps -le 0) { $Rps = $Sc.Rps }
if ($KillAtSeconds -eq -2) { $KillAtSeconds = $Sc.KillAtS }
$ScheduleEntries = ConvertFrom-ControlSchedule $Schedule
$ScheduleEpisodes = Get-ScheduleEpisodes $ScheduleEntries
if ($ScheduleEpisodes.Count -lt 1) { throw "the schedule has no detailed episode: $Schedule" }
$FirstDetailedEpisode = [long]$ScheduleEpisodes[0].K
if ($Sc.CrashEpisode -eq 'first') { $Sc.CrashEpisode = "$FirstDetailedEpisode" }
if ($Sc.Policy -eq 'method' -and $Sc.Mode -ne 'seal') { throw 'the method ISM policy is installed only with episode.mode=seal' }

# --- output folder and the refusals of a counted run -------------------------------------------------------
if (-not $Rehearsal -and $Rig -eq 'multihost') {
    foreach ($pair in @(@('ServiceMachine', $ServiceMachine), @('WorkerMachine', $WorkerMachine), @('DriverMachine', $DriverMachine))) {
        if ($pair[1] -notmatch '(?i)dedicated|shared') { throw "REFUSING: -$($pair[0]) must name the machine type and say 'dedicated' or 'shared' vCPU" }
    }
}
if (-not $Campaign) { $Campaign = "episode-seal-$((Get-Date).ToUniversalTime().ToString('yyyy-MM-dd'))" }
if (-not $OutDir) { $OutDir = Join-Path (Join-Path $RepoRoot 'results') $Campaign }
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$OutDir = (Resolve-Path $OutDir).Path

# --- rig ---------------------------------------------------------------------------------------------------
if ($Rig -eq 'laptop') {
    if (-not $ComposeFile) { $ComposeFile = Join-Path $RepoRoot 'deploy/docker-compose.yml' }
    $ComposeFile = (Resolve-Path $ComposeFile).Path
    $FlinkRest = 'http://127.0.0.1:8101'; $OpenSearch = 'http://127.0.0.1:9220'; $KafkaBootstrap = '127.0.0.1:9112'
    $Net = @{ Kafka = 'idxseal-kafka-broker:29092'; OpenSearchHost = 'idxseal-opensearch-node'; OpenSearchPort = 9200 }
    $Jm = @{ host = ''; name = 'idxseal-flink-jobmanager' }
    $Tms = @(@{ host = ''; name = 'idxseal-flink-taskmanager' })
    $KafkaHostD = ''; $KafkaContainer = 'idxseal-kafka-broker'; $KafkaInternal = 'idxseal-kafka-broker:29092'
    $SlotsTotal = 8; $TopicPartitions = $LaptopPartitions
    if (-not $CheckpointDir) { $CheckpointDir = 'file:///data/flink/checkpoints' }
    $LaptopServices = @('idxseal-kafka-zookeeper', 'idxseal-kafka-broker', 'idxseal-opensearch-node', 'idxseal-flink-jobmanager', 'idxseal-flink-taskmanager', 'idxseal-prometheus')
} else {
    if (-not $ServiceAddr) { throw '-Rig multihost needs -ServiceAddr' }
    $WorkerAddrs = Split-ListArg $WorkerAddrs
    if ($WorkerAddrs.Count -lt 1) { throw '-Rig multihost needs -WorkerAddrs' }
    if (-not $ServiceHostEntry) { $ServiceHostEntry = $ServiceAddr }
    $PrometheusDockerHost = Resolve-PlacedDockerHost $PrometheusDockerHost $ServiceDockerHost
    $KafkaDockerHost = Resolve-PlacedDockerHost $KafkaDockerHost $ServiceDockerHost
    if (-not $KafkaAddr) { $KafkaAddr = $ServiceAddr }
    if (-not $KafkaHostEntry) { $KafkaHostEntry = $(if ($KafkaAddr -ne $ServiceAddr) { $KafkaAddr } else { $ServiceHostEntry }) }
    $WorkerDockerHosts = Resolve-WorkerDockerHosts $WorkerAddrs $WorkerDockerHosts
    $AllWorkerDockerHosts = Resolve-AllWorkerDockerHosts $WorkerDockerHosts $AllWorkerDockerHosts
    $FlinkRest = "http://${ServiceAddr}:8081"; $OpenSearch = "http://${ServiceAddr}:9200"; $KafkaBootstrap = "${KafkaAddr}:9092"
    $Net = @{ Kafka = 'kafka-broker:29092'; OpenSearchHost = 'opensearch-node'; OpenSearchPort = 9200 }
    $Jm = @{ host = $ServiceDockerHost; name = 'flink-jobmanager' }
    $Tms = @(for ($i = 1; $i -le $WorkerAddrs.Count; $i++) { @{ host = $WorkerDockerHosts[$i - 1]; name = (Get-TaskManagerName $i) } })
    $KafkaHostD = $KafkaDockerHost; $KafkaContainer = 'kafka-broker'; $KafkaInternal = 'kafka-broker:29092'
    $SlotsTotal = $WorkerAddrs.Count * $Slots; $TopicPartitions = $Partitions
    Initialize-SshForDocker
}
if ($Parallelism -le 0) { $Parallelism = $SlotsTotal }
if ($Parallelism -gt $SlotsTotal) { throw "-Parallelism $Parallelism exceeds the $SlotsTotal slots" }

if (-not [IO.Path]::IsPathRooted($Jar)) { $Jar = Join-Path $RepoRoot $Jar }
if (-not (Test-Path $Jar)) { throw "jar not found: $Jar" }
$JarFull = (Resolve-Path $Jar).Path
$JarSha256 = (Get-FileHash -Algorithm SHA256 -Path $JarFull).Hash.ToLowerInvariant()

$PolicyFiles = @{ method = (Join-Path $RepoRoot 'deploy/opensearch/episode-seal/ism-policy.provenance-episode-seal.json')
                  polled = (Join-Path $HarnessDir 'opensearch/ism-policy.episode-polled-2m.json') }
$PolicyIds = @{ method = 'provenance-episode-seal'; polled = 'episode-seal-polled' }
$PolicyPath = $(if ($Sc.Policy) { $PolicyFiles[$Sc.Policy] } else { '' })
$PolicyId = $(if ($Sc.Policy) { $PolicyIds[$Sc.Policy] } else { '' })
$PolicySha = $(if ($PolicyPath) { (Get-FileHash -Algorithm SHA256 -Path $PolicyPath).Hash.ToLowerInvariant() } else { '' })
# The detailed-index template maps episodeSeq as integer.
$DetailedTemplatePath = Join-Path $RepoRoot 'deploy/opensearch/episode-seal/index-template.provenance-detailed.json'
$DetailedTemplateSha = (Get-FileHash -Algorithm SHA256 -Path $DetailedTemplatePath).Hash.ToLowerInvariant()

# --- small I/O helpers -------------------------------------------------------------------------------------
function Invoke-Tolerant([scriptblock]$Block) {
    $prev = $ErrorActionPreference; $ErrorActionPreference = 'Continue'
    try { & $Block } finally { $ErrorActionPreference = $prev }
}
# Path as the manifest records it: relative to the repo root with forward slashes, or only the file name for a
# file outside the repo, so a manifest never holds a private folder name.
function Get-RecordedPath([string]$path) {
    $root = $RepoRoot.TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar
    $cmp = $(if ($OnUnix) { [StringComparison]::Ordinal } else { [StringComparison]::OrdinalIgnoreCase })
    if ($path.StartsWith($root, $cmp)) { return ($path.Substring($root.Length) -replace '\\', '/') }
    return (Split-Path $path -Leaf)
}
function Invoke-Kafka([string[]]$toolArgs) { Invoke-Docker $KafkaHostD (@('exec', $KafkaContainer) + $toolArgs) }
function Write-JsonFile([string]$path, $obj) { Set-Content -Path $path -Value ($obj | ConvertTo-Json -Depth 12) -Encoding utf8 }
function Get-RestError($err) {
    $m = $err.Exception.Message
    if ($err.ErrorDetails -and $err.ErrorDetails.Message) { $m += ' | ' + $err.ErrorDetails.Message }
    return $m
}

function Reset-LaptopStack {
    Write-Step 'Reset the single-machine stack (docker compose down -v, up -d)'
    $out = Invoke-Docker '' @('compose', '-f', $ComposeFile, 'down', '-v', '--remove-orphans'); $out | ForEach-Object { Write-Host "    $_" }
    if ($LASTEXITCODE -ne 0) { throw "docker compose down failed ($LASTEXITCODE)" }
    $out = Invoke-Docker '' (@('compose', '-f', $ComposeFile, 'up', '-d') + $LaptopServices); $out | ForEach-Object { Write-Host "    $_" }
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed ($LASTEXITCODE)" }
    Wait-Until 'Kafka broker' { Invoke-Kafka @('kafka-topics', '--bootstrap-server', $KafkaInternal, '--list') | Out-Null; $LASTEXITCODE -eq 0 } 240 3
    Wait-Until 'OpenSearch' { (Invoke-RestMethod -Uri "$OpenSearch/_cluster/health" -TimeoutSec 5).status -in @('green', 'yellow') } 240 3
    Wait-Until 'Flink JobManager with 1 TaskManager' {
        $tmsUp = @((Invoke-RestMethod -Uri "$FlinkRest/taskmanagers" -TimeoutSec 5).taskmanagers)
        ($tmsUp.Count -eq 1) -and ([int]$tmsUp[0].slotsNumber -eq $SlotsTotal)
    } 240 3
    foreach ($t in @('input.raw-sensor-reading', 'output.sensor-anomaly-alert')) {
        Invoke-Kafka @('kafka-topics', '--bootstrap-server', $KafkaInternal, '--create', '--if-not-exists', '--topic', $t, '--partitions', "$TopicPartitions", '--replication-factor', '1') | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "creating topic $t failed" }
    }
    # The two sensor-readings.* index templates and their indices (window results and the per-alert log).
    foreach ($f in (Get-ChildItem -Path $OpenSearchDir -Filter 'index-template.*.json')) {
        $body = Get-Content -LiteralPath $f.FullName -Raw
        $name = ($body | ConvertFrom-Json).index_patterns[0]
        Invoke-RestMethod -Method Put -Uri "$OpenSearch/_index_template/$name" -ContentType 'application/json' -Body $body | Out-Null
        try { Invoke-RestMethod -Method Put -Uri "$OpenSearch/$name" -TimeoutSec 15 | Out-Null } catch { if ((Get-RestError $_) -notmatch 'resource_already_exists') { throw } }
    }
    # The checkpoint directory on the shared volume must be writable by the flink user of both containers.
    foreach ($c in @($Jm) + $Tms) {
        Invoke-Docker $c.host @('exec', '-u', 'root', $c.name, 'sh', '-c', 'mkdir -p /data/flink/checkpoints && chown -R flink:flink /data/flink') | Out-Null
    }
}

function Reset-MultiHostStack {
    Write-Step 'Reset the multi-machine rig (deploy/multihost/Reset-MultiHostInfra.ps1)'
    $allArg = @($AllWorkerDockerHosts | ForEach-Object { if ($_) { $_ } else { 'local' } })
    & (Join-Path $MultiHostDir 'Reset-MultiHostInfra.ps1') -Force -ServiceAddr $ServiceAddr -ServiceHostEntry $ServiceHostEntry -ServiceDockerHost $ServiceDockerHost `
        -PrometheusDockerHost $PrometheusDockerHost -KafkaDockerHost $KafkaDockerHost -KafkaAddr $KafkaAddr -KafkaHostEntry $KafkaHostEntry `
        -WorkerAddrs $WorkerAddrs -WorkerDockerHosts $WorkerDockerHosts -AllWorkerDockerHosts $allArg -Slots $Slots -Partitions $Partitions `
        -TmMemLimit $TmMemLimit -TmProcessSize $TmProcessSize -FlinkRest $FlinkRest -OpenSearch $OpenSearch -HostNetwork:$HostNetwork
}

# The OpenSearch layer of the scenario. The policy goes in before the templates and the bootstrap indices, since
# an ism_template attaches only to indices created after it.
function Set-OpenSearchLayer {
    Write-Step "Apply the OpenSearch layer (policy: $(if ($Sc.Policy) { $Sc.Policy } else { 'none' }))"
    $cs = Get-Content -LiteralPath (Join-Path $OpenSearchDir 'shared/cluster-settings.experiment.json') -Raw
    Invoke-RestMethod -Method Put -Uri "$OpenSearch/_cluster/settings" -ContentType 'application/json' -Body $cs | Out-Null
    if ($PolicyPath) {
        Invoke-RestMethod -Method Put -Uri "$OpenSearch/_plugins/_ism/policies/$PolicyId" -ContentType 'application/json' -Body (Get-Content -LiteralPath $PolicyPath -Raw) | Out-Null
    }
    foreach ($n in @('provenance-detailed', 'provenance-summary', 'provenance-subgraphs')) {
        $tpl = $(if ($n -eq 'provenance-detailed') { $DetailedTemplatePath } else { Join-Path $OpenSearchDir "shared/index-template.$n.json" })
        $body = Get-Content -LiteralPath $tpl -Raw
        Invoke-RestMethod -Method Put -Uri "$OpenSearch/_index_template/$n" -ContentType 'application/json' -Body $body | Out-Null
    }
    foreach ($pair in @(@('provenance-detailed-000001', 'provenance-detailed-write'), @('provenance-summary-000001', 'provenance-summary-write'), @('provenance-subgraphs-000001', 'provenance-subgraphs-write'))) {
        $payload = @{ aliases = @{ $pair[1] = @{ is_write_index = $true } } } | ConvertTo-Json -Depth 5
        Invoke-RestMethod -Method Put -Uri "$OpenSearch/$($pair[0])" -ContentType 'application/json' -Body $payload -TimeoutSec 15 | Out-Null
    }
    Invoke-Kafka @('kafka-topics', '--bootstrap-server', $KafkaInternal, '--create', '--if-not-exists', '--topic', 'input.sensor-metadata', '--partitions', '8', '--replication-factor', '1') | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'creating topic input.sensor-metadata failed' }
    $topics = [ordered]@{}
    foreach ($t in @('input.raw-sensor-reading', 'output.sensor-anomaly-alert', 'input.sensor-metadata')) {
        $desc = Invoke-Kafka @('kafka-topics', '--bootstrap-server', $KafkaInternal, '--describe', '--topic', $t)
        $topics[$t] = @($desc | Select-String -Pattern '^\s*Topic:\s*\S+\s+Partition:').Count
    }
    $settings = Invoke-RestMethod -Uri "$OpenSearch/_cluster/settings?flat_settings=true" -TimeoutSec 15
    # ISM attaches a template's policy shortly after the index is created, not in the create call: poll.
    $policyId = $null
    $deadline = (Get-Date).AddSeconds($(if ($Sc.Policy) { 60 } else { 10 }))
    do {
        try {
            $explain = Invoke-RestMethod -Uri "$OpenSearch/_plugins/_ism/explain/provenance-detailed-000001" -TimeoutSec 15
            $p = $explain.PSObject.Properties['provenance-detailed-000001']
            if ($p) { $policyId = $p.Value.'index.plugins.index_state_management.policy_id' }
        } catch { }
        if ($policyId -or -not $Sc.Policy) { break }
        Start-Sleep -Seconds 2
    } while ((Get-Date) -lt $deadline)
    if ($Sc.Policy -and $policyId -ne $PolicyId) { throw "ISM policy $PolicyId did not attach to provenance-detailed-000001 (explain: $policyId)" }
    if (-not $Sc.Policy -and $policyId) { throw "an ISM policy ($policyId) is attached to provenance-detailed-000001 in a scenario without a policy" }
    return [ordered]@{ cluster_settings = $settings.persistent; topics = $topics; detailed_policy_id = $policyId }
}

function Send-Jar {
    $curl = if ($OnUnix) { 'curl' } else { 'curl.exe' }
    $resp = Invoke-Tolerant { & $curl -s -F "jarfile=@$JarFull;type=application/x-java-archive" "$FlinkRest/jars/upload" } | ConvertFrom-Json
    if ($resp.status -ne 'success') { throw "jar upload failed: $($resp | ConvertTo-Json -Compress)" }
    return ($resp.filename -split '[\\/]')[-1]
}

function Wait-JobRunning([string]$jobId, [int]$timeoutSec = 120) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        $j = Invoke-RestMethod -Uri "$FlinkRest/jobs/$jobId"
        if ($j.state -eq 'RUNNING') { return $j }
        if ($j.state -in @('FAILED', 'CANCELED', 'FINISHED')) { throw "job entered $($j.state) before running" }
        Start-Sleep -Seconds 2
    }
    throw "job $jobId did not reach RUNNING within ${timeoutSec}s"
}

function Stop-FlinkJob([string]$jobId) {
    try { Invoke-RestMethod -Method Patch -Uri "$FlinkRest/jobs/$jobId`?mode=cancel" | Out-Null; Write-Host "  cancelled $jobId" }
    catch { Write-Warning "cancel failed for $jobId : $_" }
}

# Clock of each Flink container against this process: offset = container time - midpoint of the call.
function Get-ClockOffsets {
    $res = @()
    foreach ($c in @($Jm) + $Tms) {
        $t0 = Get-EpochMs
        $o = Invoke-Docker $c.host @('exec', $c.name, 'date', '+%s%3N') | Select-Object -Last 1
        $t1 = Get-EpochMs
        $v = 0L
        if ([long]::TryParse("$o".Trim(), [ref]$v)) { $res += [ordered]@{ container = $c.name; offset_ms = $v - [long](($t0 + $t1) / 2); rtt_ms = $t1 - $t0 } }
        else { $res += [ordered]@{ container = $c.name; offset_ms = $null; rtt_ms = $t1 - $t0; note = "$o" } }
    }
    return $res
}

# Returns a plain object[] (one row per index). Invoke-RestMethod hands a JSON array over as one wrapped object,
# which Windows PowerShell 5.1 serialises as {"value": [...], "Count": n}; unrolling it avoids that.
function Get-RunIndicesCat([string]$pattern = 'provenance-detailed-*') {
    $rows = New-Object System.Collections.Generic.List[object]
    try {
        $r = Invoke-RestMethod -Uri "$OpenSearch/_cat/indices/$pattern`?format=json&bytes=b&h=index,docs.count,docs.deleted,store.size,pri.store.size" -TimeoutSec 15
        foreach ($x in $r) { foreach ($y in $x) { $rows.Add([pscustomobject]@{ index = $y.index; 'docs.count' = $y.'docs.count'; 'docs.deleted' = $y.'docs.deleted'; 'store.size' = $y.'store.size'; 'pri.store.size' = $y.'pri.store.size' }) } }
    } catch { }
    return ,($rows.ToArray())
}

# Refresh, then count grouped by index and episodeSeq with the first and last windowEnd per group.
function Get-GroupedCount {
    Invoke-RestMethod -Method Post -Uri "$OpenSearch/provenance-detailed-*/_refresh" -TimeoutSec 60 | Out-Null
    $q = @{
        size = 0; track_total_hits = $true
        aggs = @{ idx = @{ terms = @{ field = '_index'; size = 1000 }
                           aggs = @{ seq = @{ terms = @{ field = 'episodeSeq'; size = 1000; missing = -1 }
                                              aggs = @{ wmin = @{ min = @{ field = 'windowEnd' } }; wmax = @{ max = @{ field = 'windowEnd' } } } } } } }
    } | ConvertTo-Json -Depth 12 -Compress
    $t = Get-EpochMs
    $r = Invoke-RestMethod -Method Post -Uri "$OpenSearch/provenance-detailed-*/_search" -ContentType 'application/json' -Body $q -TimeoutSec 60
    $groups = @()
    foreach ($ib in $r.aggregations.idx.buckets) {
        foreach ($sb in $ib.seq.buckets) {
            $seq = $(if ([long]$sb.key -eq -1) { $null } else { [long]$sb.key })
            $groups += [pscustomobject][ordered]@{ index = $ib.key; seq = $seq; count = [long]$sb.doc_count; min_window_end = $sb.wmin.value; max_window_end = $sb.wmax.value }
        }
    }
    return [ordered]@{ t_ms = $t; total_hits = $r.hits.total.value; indices = Get-RunIndicesCat; groups = $groups }
}

function Invoke-DeleteEpisodeOne($grouped) {
    $plan = Get-DeletePlan $grouped.groups $FirstDetailedEpisode
    $rec = [ordered]@{ t_start_ms = Get-EpochMs; episode = $plan.Episode; indices_before = $grouped.indices; actions = @() }
    $bytesBefore = @{}; foreach ($i in $grouped.indices) { $bytesBefore[$i.index] = $i.'store.size' }
    foreach ($a in $plan.Actions) {
        $act = [ordered]@{ index = $a.Index; kind = $a.Kind; episode_docs = $a.EpisodeDocs; foreign_docs = $a.ForeignDocs; bytes_before = $bytesBefore[$a.Index]; unblock_needed = $false; attempts = @() }
        $tries = 0
        while ($tries -lt 2) {
            $tries++
            $t0 = Get-EpochMs
            try {
                if ($a.Kind -eq 'delete-index') { $resp = Invoke-RestMethod -Method Delete -Uri "$OpenSearch/$($a.Index)" -TimeoutSec 120 }
                else {
                    $body = @{ query = @{ term = @{ episodeSeq = $plan.Episode } } } | ConvertTo-Json -Depth 6 -Compress
                    $resp = Invoke-RestMethod -Method Post -Uri "$OpenSearch/$($a.Index)/_delete_by_query?refresh=true&conflicts=proceed" -ContentType 'application/json' -Body $body -TimeoutSec 300
                }
                # The answer to an index delete has no failures field, and @($null).Count is 1: there failures = 1 is no error.
                $act.attempts += [ordered]@{ t_call_start_ms = $t0; t_call_end_ms = (Get-EpochMs); ok = $true; deleted = $resp.deleted; failures = @($resp.failures).Count }
                break
            } catch {
                $msg = Get-RestError $_
                $act.attempts += [ordered]@{ t_call_start_ms = $t0; t_call_end_ms = (Get-EpochMs); ok = $false; error = $msg }
                if ($tries -eq 1 -and $msg -match '(?i)cluster_block_exception|FORBIDDEN/\d+/index (write|read-only)|blocks') {
                    $act.unblock_needed = $true
                    $unblock = '{"index.blocks.write":false,"index.blocks.read_only":false}'
                    Invoke-RestMethod -Method Put -Uri "$OpenSearch/$($a.Index)/_settings" -ContentType 'application/json' -Body $unblock -TimeoutSec 30 | Out-Null
                } else { break }
            }
        }
        $rec.actions += $act
    }
    $rec.t_end_ms = Get-EpochMs
    $rec.indices_after = Get-RunIndicesCat
    return $rec
}

function Save-SealLog([string]$path) {
    try {
        Invoke-RestMethod -Method Post -Uri "$OpenSearch/episode-seal-log/_refresh" -TimeoutSec 30 | Out-Null
        $q = '{"size":10000,"sort":[{"_doc":"asc"}]}'
        $r = Invoke-RestMethod -Method Post -Uri "$OpenSearch/episode-seal-log/_search" -ContentType 'application/json' -Body $q -TimeoutSec 60
        $lines = @(foreach ($h in $r.hits.hits) { $s = $h._source; $s | Add-Member -NotePropertyName '_id' -NotePropertyValue $h._id -Force; $s | ConvertTo-Json -Compress -Depth 10 })
        Set-Content -Path $path -Value $lines -Encoding utf8
        return $lines.Count
    } catch {
        Set-Content -Path $path -Value @() -Encoding utf8
        Write-Warning "episode-seal-log not read: $(Get-RestError $_)"
        return -1
    }
}

# JobManager and TaskManager lines the analysis needs: level switches, the sealer's lines, exceptions and job
# state changes. Stack frames are dropped. Each line is prefixed "<container> | ".
$FlinkLogPattern = 'EPISODE-SEAL|forcemerge|Scheduled control|EpisodeControlOperator|Exception|ERROR|switched from|Restoring job|Restoring|restore|Coordinator |cluster_block|FORBIDDEN|assert'
function Save-FlinkLogs([string]$path) {
    $all = New-Object System.Collections.Generic.List[string]
    foreach ($c in @($Jm) + $Tms) {
        $raw = Invoke-Docker $c.host @('logs', $c.name)
        foreach ($l in $raw) { if ($l -match $FlinkLogPattern -and $l -notmatch '^\s+at ' -and $l -notmatch '^\s*\.\.\. \d+ more') { $all.Add("$($c.name) | $l") } }
    }
    Set-Content -Path $path -Value $all -Encoding utf8
    return $all.Count
}

function Start-Background([string]$script, [object[]]$argList) {
    return Start-Job -FilePath (Join-Path $HarnessDir $script) -ArgumentList $argList
}

function Start-LoadDriver([int]$minutes, [string]$stdout, [string]$stderr) {
    $argList = @(
        'run', '--no-build', '-c', 'Release', '--project', ('"{0}"' -f $LoadDriverProject), '--',
        '--scenario', 'storage', '--sensors', $Sensors, '--rps', $Rps, '--minutes', $minutes,
        '--anomaly-offset-min', $AnomalyOffsetMin, '--anomaly-share', $AnomalyShare, '--anomaly-mode', $AnomalyMode,
        '--locations', $Locations, '--locations-per-region', $LocationsPerRegion,
        '--metadata-update-min', $MetadataUpdateMinutes, '--metadata-update-share', '0.05', '--bootstrap', $KafkaBootstrap
    )
    $p = Start-Process -FilePath 'dotnet' -ArgumentList $argList -NoNewWindow -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    $null = $p.Handle   # keeps ExitCode readable after exit under PS 5.1
    return $p
}

function Stop-ProcessTree($p) {
    if ($null -eq $p -or $p.HasExited) { return }
    if ($OnUnix) { Invoke-Tolerant { & pkill -KILL -P $p.Id } | Out-Null; Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    else { Invoke-Tolerant { & taskkill /PID $p.Id /T /F } | Out-Null }
}

function Get-DriverFacts($lines) {
    $f = [ordered]@{ driver_run_id = ''; load_start_utc = ''; load_end_utc = ''; produced = $null; metadata_produced = $null; dropped = $null; seconds = $null; achieved_rps = $null }
    foreach ($l in $lines) {
        if ($l -match '^RunId=([^,\s]+),' -and -not $f.driver_run_id) { $f.driver_run_id = $Matches[1] }
        if ($l -match '^\s*LOADDRIVER_START\s+(\S+)') { $f.load_start_utc = $Matches[1] }
        if ($l -match '^\s*LOADDRIVER_END\s+(\S+)') { $f.load_end_utc = $Matches[1] }
        if ($l -match '^\s*LOADDRIVER_DROPPED\s+(\d+)') { $f.dropped = [long]$Matches[1] }
        # the readings total is on the TotalElapsed line; LOADDRIVER_METADATA carries the metadata count
        if ($l -match 'TotalElapsed=.*produced=(\d+)') { $f.produced = [long]$Matches[1] }
        if ($l -match '^\s*LOADDRIVER_METADATA\s+produced=(\d+)') { $f.metadata_produced = [long]$Matches[1] }
    }
    if ($f.load_start_utc -and $f.load_end_utc -and $null -ne $f.produced) {
        $s = ([DateTimeOffset]::Parse($f.load_end_utc) - [DateTimeOffset]::Parse($f.load_start_utc)).TotalSeconds
        if ($s -gt 0) { $f.seconds = [math]::Round($s, 3); $f.achieved_rps = [math]::Round($f.produced / $s, 1) }
    }
    return $f
}

function Wait-UntilEpochMs([long]$ms) {
    while ($true) { $left = $ms - (Get-EpochMs); if ($left -le 0) { return }; Start-Sleep -Milliseconds ([int][math]::Min($left, 1000)) }
}

# --- once per invocation -----------------------------------------------------------------------------------
Write-Step "Build the load driver ($LoadDriverProject)"
$b = Invoke-Tolerant { & dotnet build -c Release $LoadDriverProject 2>&1 }
if ($LASTEXITCODE -ne 0) { $b | Select-Object -Last 20 | ForEach-Object { Write-Host "    $_" }; throw "load driver build failed ($LASTEXITCODE)" }

$stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ')
$CsvPath = Join-Path $OutDir "results-episode-seal-$Scenario-$stamp.csv"
$rows = @()
$failedReps = @()
# The commit of this repo and whether its tree is clean: no tracked change and no untracked, non-ignored file
# (scripts, job source, deploy files). Without a .git entry in the repo root (a downloaded archive) both stay
# unknown; git is not asked then, because it would answer for a repository around this folder.
$harnessCommit = ''; $harnessDirtyFiles = @(); $harnessClean = $null
if (Test-Path (Join-Path $RepoRoot '.git')) {
    try {
        $c = "$(Invoke-Tolerant { & git -C $RepoRoot rev-parse --verify HEAD 2>$null })".Trim()
        if ($c -match '^[0-9a-f]{40}$') { $harnessCommit = $c }
        $harnessDirtyFiles = @(Invoke-Tolerant { & git -C $RepoRoot status --porcelain 2>$null })
        if ($LASTEXITCODE -eq 0) { $harnessClean = ($harnessDirtyFiles.Count -eq 0) }
    } catch { Write-Warning "git not usable: $_" }
}
if (-not $Rehearsal) {
    if (-not $harnessCommit) { throw "REFUSING: a counted run needs a git checkout of this repo with a commit ($RepoRoot); use -Rehearsal for a run that is not counted" }
    if ($harnessClean -ne $true) { throw "REFUSING: a counted run needs a clean tree in $RepoRoot; changed: $($harnessDirtyFiles -join '; ')" }
    if ($JarSha256 -notmatch '^[0-9a-f]{64}$') { throw 'REFUSING: no jar SHA-256' }
    if ($ExpectHarnessCommit) {
        if ($ExpectHarnessCommit -notmatch '^[0-9a-fA-F]{7,40}$') { throw 'REFUSING: -ExpectHarnessCommit must be 7 to 40 hex digits' }
        if (-not $harnessCommit.StartsWith($ExpectHarnessCommit.ToLowerInvariant())) { throw "REFUSING: harness commit $harnessCommit is not the expected $ExpectHarnessCommit" }
    }
    if ($ExpectJarSha256) {
        if ($ExpectJarSha256 -notmatch '^[0-9a-fA-F]{64}$') { throw 'REFUSING: -ExpectJarSha256 must be 64 hex digits' }
        if ($JarSha256 -ne $ExpectJarSha256.ToLowerInvariant()) { throw "REFUSING: jar SHA-256 $JarSha256 is not the expected $ExpectJarSha256" }
    }
}

for ($rep = $FirstRep; $rep -le $FirstRep + $Reps - 1; $rep++) {
    $runId = "$((Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ'))-$Scenario-r$rep"
    $f = @{}
    foreach ($k in @('manifest', 'samples', 'flink', 'outside', 'grouped', 'delete', 'seal-log', 'ism-explain', 'exceptions', 'plan', 'flink-log', 'driver', 'background')) {
        $ext = switch ($k) { 'manifest' { 'json' } 'samples' { 'csv' } 'flink' { 'jsonl' } 'outside' { 'jsonl' } 'seal-log' { 'jsonl' } 'flink-log' { 'log' } 'driver' { 'log' } 'background' { 'log' } default { 'json' } }
        $f[$k] = Join-Path $OutDir "$k-$runId.$ext"
    }
    $stopFile = Join-Path $OutDir ".stop-$runId"
    Write-Host "`n=== scenario=$Scenario rig=$Rig rep $rep runId=$runId ==="

    $manifest = [ordered]@{
        run_id = $runId; scenario = $Scenario; gate = $Sc.Gate; rig = $Rig; rep = $rep; rehearsal = [bool]$Rehearsal
        started_utc = (Get-Date).ToUniversalTime().ToString('o'); status = 'started'
        harness = 'experiments/episode-seal/Run-EpisodeSeal.ps1'; harness_commit = $harnessCommit; harness_clean = $harnessClean; harness_dirty_files = $harnessDirtyFiles
        expect_harness_commit = $ExpectHarnessCommit.ToLowerInvariant(); expect_jar_sha256 = $ExpectJarSha256.ToLowerInvariant()
        jar = (Get-RecordedPath $JarFull); jar_sha256 = $JarSha256; entry_class = $EntryClass
        episode_mode = $Sc.Mode; ism_policy = $(if ($PolicyPath) { Split-Path $PolicyPath -Leaf } else { '' }); ism_policy_id = $PolicyId; ism_policy_sha256 = $PolicySha
        detailed_template = (Get-RecordedPath $DetailedTemplatePath); detailed_template_sha256 = $DetailedTemplateSha
        outside_script = $Sc.Outside; count_max_docs = $CountMaxDocs; idle_seconds = $IdleSeconds
        crash_episode = $Sc.CrashEpisode; delete_episode = $FirstDetailedEpisode; kill_at_s = $KillAtSeconds; restart_delay_s = $RestartDelaySeconds
        expected_job_failures = $Sc.ExpectedFailures
        workload = [ordered]@{ rps = $Rps; sensors = $Sensors; locations = $Locations; locations_per_region = $LocationsPerRegion; anomaly_share = $AnomalyShare
                               anomaly_offset_min = $AnomalyOffsetMin; anomaly_mode = $AnomalyMode; metadata_update_min = $MetadataUpdateMinutes; load_minutes = $Minutes }
        schedule = $Schedule; schedule_entries = $ScheduleEntries; schedule_episodes = $ScheduleEpisodes
        load_lead_s = $LoadLeadSeconds; delete_at_s = $DeleteAtSeconds; tail_s = $TailSeconds
        bound_after_write_s = $BoundAfterWriteSeconds; bound_after_change_s = $BoundAfterChangeSeconds
        checkpoint = [ordered]@{ interval_ms = $CheckpointIntervalMs; min_pause_ms = $CheckpointMinPauseMs; dir = $CheckpointDir }
        coordinator_enabled = (-not $NoCoordinator); control_poll_ms = $ControlPollMs; chain_patterns = $ChainPatterns
        parallelism = $Parallelism; slots_total = $SlotsTotal; partitions = $TopicPartitions
        sampler_interval_ms = $SamplerIntervalMs; flink_poll_ms = $FlinkPollMs
        flink_rest = $FlinkRest; opensearch = $OpenSearch; kafka_bootstrap = $KafkaBootstrap
        jobmanager = $Jm; taskmanagers = $Tms
        files = [ordered]@{}
    }
    foreach ($k in $f.Keys) { $manifest.files[$k] = Split-Path $f[$k] -Leaf }
    if ($Rig -eq 'multihost') {
        $manifest.rig_detail = [ordered]@{ service_addr = $ServiceAddr; service_docker_host = $ServiceDockerHost; kafka_addr = $KafkaAddr; kafka_docker_host = $KafkaDockerHost
            prometheus_docker_host = $PrometheusDockerHost; worker_addrs = $WorkerAddrs; worker_docker_hosts = $WorkerDockerHosts; slots_per_worker = $Slots
            host_network = [bool]$HostNetwork; tm_mem_limit = $TmMemLimit; tm_process_size = $TmProcessSize
            service_machine = $ServiceMachine; worker_machine = $WorkerMachine; driver_machine = $DriverMachine; kafka_machine = $KafkaMachine }
    } else {
        $manifest.rig_detail = [ordered]@{ compose_file = (Get-RecordedPath $ComposeFile); services = $LaptopServices; host = 'single-node-machine'; cpu_count = [Environment]::ProcessorCount }
    }

    $jobId = $null; $driver = $null; $bg = @(); $row = $null
    $notes = New-Object System.Collections.Generic.List[string]
    try {
        if ($Rig -eq 'laptop') { Reset-LaptopStack } else { Reset-MultiHostStack }
        $manifest.opensearch_layer = Set-OpenSearchLayer
        # (not $tms: PowerShell names are case-blind, and $Tms holds the TaskManager containers)
        $registeredTms = @((Invoke-RestMethod -Uri "$FlinkRest/taskmanagers").taskmanagers)
        $manifest.taskmanagers_registered = $registeredTms.Count
        $manifest.flink_config = Invoke-RestMethod -Uri "$FlinkRest/jobmanager/config"
        $manifest.clock_offsets_start = Get-ClockOffsets

        Write-Step 'Upload the jar, choose the anchor minute, submit'
        $jarId = Send-Jar
        $anchor = Get-AnchorEpochMs (Get-EpochMs) (1000L * $AnchorLeadSeconds)
        $tl = Get-RunTimeline $anchor $LoadLeadSeconds $Minutes $DeleteAtSeconds $TailSeconds $KillAtSeconds
        $manifest.timeline = $tl
        $manifest.anchor_utc = Format-EpochMs $anchor
        $programArgs = Get-EpisodeProgramArgs $runId $Sc $Net $Schedule $anchor $CheckpointDir $CheckpointIntervalMs $CheckpointMinPauseMs (-not $NoCoordinator) $ControlPollMs
        $manifest.program_args = $programArgs
        $body = @{ entryClass = $EntryClass; parallelism = $Parallelism; programArgs = $programArgs } | ConvertTo-Json
        $jobId = (Invoke-RestMethod -Method Post -Uri "$FlinkRest/jars/$jarId/run" -ContentType 'application/json' -Body $body).jobid
        $manifest.job_id = $jobId; $manifest.job_submitted_ms = Get-EpochMs
        Write-Host "  job $jobId, anchor $(Format-EpochMs $anchor)"
        $job = Wait-JobRunning $jobId
        $manifest.job_running_ms = Get-EpochMs

        Write-Step 'Chain check (job plan)'
        $planJson = Invoke-RestMethod -Uri "$FlinkRest/jobs/$jobId/plan"
        Write-JsonFile $f['plan'] ([ordered]@{ vertices = @($job.vertices | ForEach-Object { [ordered]@{ id = $_.id; name = $_.name; parallelism = $_.parallelism } }); plan = $planJson.plan })
        $descs = @($planJson.plan.nodes | ForEach-Object { "$($_.description)" })
        $chained = Find-ChainedVertex $descs $ChainPatterns
        $manifest.chain_vertex = $chained; $manifest.chain_ok = [bool]$chained
        $manifest.chain_nodes = $descs.Count
        if (-not $chained) { throw "CHAIN CHECK FAILED: no plan node holds [$($ChainPatterns -join ' ... ')] in order; nodes: $($descs -join ' || ')" }
        Write-Host "  chained ($($descs.Count) plan nodes)"
        Write-JsonFile $f['manifest'] $manifest

        Write-Step 'Start the sampler, the Flink poller and the outside script'
        $until = $tl.tail_end_ms + 5000
        $bg += Start-Background 'Watch-DetailedIndices.ps1' @($OpenSearch, $f['samples'], $until, $stopFile, $SamplerIntervalMs)
        $bg += Start-Background 'Watch-FlinkJob.ps1' @($FlinkRest, $jobId, $f['flink'], $until, $stopFile, $FlinkPollMs)
        if ($Sc.Outside -eq 'count') { $bg += Start-Background 'Poll-CountRollover.ps1' @($OpenSearch, $f['outside'], $tl.tail_end_ms, $stopFile, 1000, $CountMaxDocs) }
        if ($Sc.Outside -eq 'idle')  { $bg += Start-Background 'Close-IdleEpisodes.ps1' @($OpenSearch, $f['outside'], $tl.tail_end_ms, $stopFile, 1000, $IdleSeconds) }

        Write-Step "Launch the load at $(Format-EpochMs $tl.load_launch_ms) ($LoadLeadSeconds s before the anchor)"
        if ((Get-EpochMs) -gt $tl.load_launch_ms) { throw "MISSED THE ANCHOR: setup ended after the planned load launch ($(Format-EpochMs $tl.load_launch_ms)); raise -AnchorLeadSeconds" }
        Wait-UntilEpochMs $tl.load_launch_ms
        $drvOut = [IO.Path]::GetTempFileName(); $drvErr = [IO.Path]::GetTempFileName()
        $manifest.load_launch_actual_ms = Get-EpochMs
        if ($manifest.load_launch_actual_ms - $tl.load_launch_ms -gt 1000L * $LateLaunchToleranceSeconds) { throw 'load launched late' }
        $driver = Start-LoadDriver $Minutes $drvOut $drvErr
        $watchdog = $tl.load_end_plan_ms + 1000L * $LoadDriverGraceSeconds
        $killed = $false
        while (-not $driver.HasExited) {
            $now = Get-EpochMs
            if ($now -gt $watchdog) { Stop-ProcessTree $driver; throw "load driver exceeded its watchdog ($LoadDriverGraceSeconds s past the planned end)" }
            if ($tl.kill_at_ms -ge 0 -and -not $killed -and $now -ge $tl.kill_at_ms) {
                $tm = $Tms[0]
                Write-Step "Kill TaskManager $($tm.name) at $(Format-EpochMs $now)"
                $manifest.kill_issued_ms = Get-EpochMs
                Invoke-Docker $tm.host @('kill', $tm.name) | ForEach-Object { Write-Host "    $_" }
                $manifest.kill_done_ms = Get-EpochMs
                Start-Sleep -Seconds $RestartDelaySeconds
                Invoke-Docker $tm.host @('start', $tm.name) | ForEach-Object { Write-Host "    $_" }
                $manifest.restart_done_ms = Get-EpochMs
                $killed = $true
            }
            Start-Sleep -Milliseconds 500
        }
        $driver.WaitForExit()
        $drvLines = @(Get-Content $drvOut -ErrorAction SilentlyContinue) + @(Get-Content $drvErr -ErrorAction SilentlyContinue | ForEach-Object { "[err] $_" })
        Set-Content -Path $f['driver'] -Value $drvLines -Encoding utf8
        Remove-Item $drvOut, $drvErr -ErrorAction SilentlyContinue
        $manifest.driver_exit = $driver.ExitCode
        $manifest.driver = Get-DriverFacts $drvLines
        if ($driver.ExitCode -ne 0) { $notes.Add("load driver exited $($driver.ExitCode)") }

        Write-Step "Wait for the count and delete at $(Format-EpochMs $tl.delete_at_ms)"
        Wait-UntilEpochMs $tl.delete_at_ms
        $grouped = Get-GroupedCount
        Write-JsonFile $f['grouped'] $grouped
        $del = Invoke-DeleteEpisodeOne $grouped
        Write-JsonFile $f['delete'] $del
        Write-Host "  grouped count: $($grouped.total_hits) documents in $(@($grouped.indices).Count) indices; deleted episode $($del.episode) ($(@($del.actions).Count) action(s))"

        Write-Step "Tail until $(Format-EpochMs $tl.tail_end_ms)"
        Wait-UntilEpochMs $tl.tail_end_ms
        $manifest.status = 'collected'
    } catch {
        $manifest.status = 'error'
        $manifest.error = "$_"
        Write-Warning "rep $rep failed: $_"
    } finally {
        New-Item -ItemType File -Force -Path $stopFile | Out-Null
        if ($driver) { Stop-ProcessTree $driver }
        if ($bg.Count -gt 0) {
            Wait-Job -Job $bg -Timeout 60 | Out-Null
            $bgOut = foreach ($j in $bg) { "--- $($j.Command) state=$($j.State)"; Receive-Job -Job $j -ErrorAction Continue 2>&1 | ForEach-Object { "$_" } }
            Set-Content -Path $f['background'] -Value $bgOut -Encoding utf8
            $bg | Stop-Job -ErrorAction SilentlyContinue; $bg | Remove-Job -Force -ErrorAction SilentlyContinue
        }
        Remove-Item $stopFile -ErrorAction SilentlyContinue
        if ($jobId) {
            try { $manifest.seal_log_docs = Save-SealLog $f['seal-log'] } catch { $notes.Add("seal log: $_") }
            try { Write-JsonFile $f['ism-explain'] (Invoke-RestMethod -Uri "$OpenSearch/_plugins/_ism/explain/provenance-detailed-*" -TimeoutSec 30) } catch { $notes.Add("ism explain: $_") }
            try {
                $ex = Invoke-RestMethod -Uri "$FlinkRest/jobs/$jobId/exceptions?maxExceptions=100" -TimeoutSec 30
                Write-JsonFile $f['exceptions'] $ex
                $manifest.job_failures = @($ex.exceptionHistory.entries).Count
            } catch { $notes.Add("exceptions: $_") }
            try { $manifest.job_final = (Invoke-RestMethod -Uri "$FlinkRest/jobs/$jobId" -TimeoutSec 30) | Select-Object state, duration } catch { }
            try { $manifest.flink_log_lines = Save-FlinkLogs $f['flink-log'] } catch { $notes.Add("flink logs: $_") }
            try { $manifest.clock_offsets_end = Get-ClockOffsets } catch { }
            if (-not ($KeepJobOnError -and $manifest.status -eq 'error')) { Stop-FlinkJob $jobId }
        }
        $manifest.finished_utc = (Get-Date).ToUniversalTime().ToString('o')
        $manifest.notes = @($notes)
        Write-JsonFile $f['manifest'] $manifest
    }

    # --- analysis and the CSV row ---------------------------------------------------------------------------
    $analysis = $null
    if (-not $SkipAnalysis -and $manifest.status -eq 'collected') {
        $py = if ($OnUnix) { 'python3' } else { 'python' }
        $out = Invoke-Tolerant { & $py (Join-Path $HarnessDir 'Analyze-EpisodeSeal.py') $OutDir --run-id $runId 2>&1 }
        $out | ForEach-Object { Write-Host "    $_" }
        $ap = Join-Path $OutDir "analysis-$runId.json"
        if (Test-Path $ap) { $analysis = Get-Content $ap -Raw | ConvertFrom-Json } else { $notes.Add('analysis did not run') }
    }
    $samplerRows = 0; $samplerErrors = 0
    if (Test-Path $f['samples']) { foreach ($l in [IO.File]::ReadLines($f['samples'])) { if ($l -match '^\d+,\d+,sample,') { $samplerRows++ } elseif ($l -match '^\d+,\d+,error,') { $samplerErrors++ } } }
    $d = $manifest.driver
    # Validity is computed by the analysis from the raw files (Analyze-EpisodeSeal.py, function validity); without
    # an analysis the row is not valid.
    $reasons = @()
    if ($manifest.status -ne 'collected') { $reasons += "status $($manifest.status)" }
    if ($analysis) { $reasons += @($analysis.validity_reasons | Where-Object { $_ -and $_ -notmatch '^status ' }) }
    elseif ($manifest.status -eq 'collected') { $reasons += 'no analysis' }
    $row = [pscustomobject][ordered]@{
        run_id = $runId; scenario = $Scenario; gate = $Sc.Gate; rig = $Rig; rep = $rep; status = $manifest.status; rehearsal = [bool]$Rehearsal
        jar_sha256 = $JarSha256; harness_commit = $harnessCommit; harness_clean = $harnessClean; parallelism = $Parallelism; episode_mode = $Sc.Mode; anchor_utc = $manifest.anchor_utc
        load_start_utc = $d.load_start_utc; load_end_utc = $d.load_end_utc; gen_target_rps = $Rps; gen_achieved_rps = $d.achieved_rps; gen_produced = $d.produced; gen_dropped = $d.dropped
        chain_ok = [bool]$manifest.chain_ok; job_failures = $manifest.job_failures; expected_job_failures = $Sc.ExpectedFailures
        sampler_rows = $samplerRows; sampler_errors = $samplerErrors; seal_log_docs = $manifest.seal_log_docs
        verdict = $(if ($analysis) { $analysis.verdict } else { '' }); verdict_reasons = $(if ($analysis) { (@($analysis.verdict_reasons) -join '; ') } else { '' })
        valid = ($reasons.Count -eq 0); valid_reason = ($reasons -join '; '); notes = (@($notes) -join '; ')
    }
    $rows += $row
    $rows | Export-Csv -Path $CsvPath -NoTypeInformation -Encoding utf8
    if (-not $row.valid) { Write-Warning "NOT VALID: $($row.valid_reason)" }
    if ($manifest.status -ne 'collected') { $failedReps += $runId }
}

Write-Host "Wrote $($rows.Count) row(s) -> $CsvPath"
# A repetition that did not finish its steps keeps its row and files for the record, but the invocation exits
# non-zero, so both queue runners (hypercare.py and Invoke-EpisodeSealQueue.ps1) count it void and run it once more.
if ($failedReps.Count -gt 0) { throw "repetition(s) did not finish: $($failedReps -join ', ')" }

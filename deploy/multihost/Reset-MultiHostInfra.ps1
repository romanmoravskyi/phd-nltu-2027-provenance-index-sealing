<#
.SYNOPSIS
  Tear down and re-create a clean multi-machine rig: one service machine, 1..N workers.

.DESCRIPTION
  Destructive on the machines it is pointed at: runs `docker compose down -v` for the service, Kafka, Prometheus
  and worker projects, deleting Kafka data, OpenSearch indices, RocksDB directories and checkpoints.

  Steps:

    1. docker compose down -v on every worker, Prometheus, Kafka, then the service machine
    2. docker compose up -d on the service machine (compose.service.yml) and for Kafka + ZooKeeper
       (compose.kafka.yml) on -KafkaDockerHost
    3. wait for Kafka, OpenSearch and the Flink JobManager
    4. create the Kafka topics input.raw-sensor-reading and output.sensor-anomaly-alert with -Partitions
       partitions and check the partition count
    5. apply the OpenSearch index templates deploy/opensearch/index-template.*.json of this repository and
       create the two indices
    6. docker compose up -d on every worker (compose.worker.yml), then wait until the JobManager reports
       exactly N TaskManagers and N x -Slots slots
    7. docker compose up -d for Prometheus (compose.prometheus.yml) on -PrometheusDockerHost

  The topics have 24 partitions by default, because 24 divides evenly over 4, 8 and 12 source subtasks. The
  provenance templates, the lifecycle policy and the provenance indices are applied afterwards by the
  harness (experiments/episode-seal/Run-EpisodeSeal.ps1).

  Docker access: each machine is either the local engine (empty string) or a remote engine such as
  ssh://root@10.0.0.2, passed to docker as -H. Compose files are read locally and nothing is
  bind-mounted, so no checkout is needed on the service or worker machines: only Docker and SSH.

.PARAMETER ServiceAddr
  Address the workers' TaskManagers and the driver use for the service machine: its private IP in a
  cloud, host.docker.internal on Docker Desktop. Kafka advertises it too, unless -KafkaAddr
  moves Kafka elsewhere.

.PARAMETER ServiceHostEntry
  What the workers' host entries map flink-jobmanager / kafka-broker / opensearch-node to: an IP, or the
  literal host-gateway on Docker Desktop. Defaults to -ServiceAddr.

.PARAMETER WorkerAddrs
  One address per worker, the address the TaskManager advertises (its private IP in a cloud;
  host.docker.internal for every worker on Docker Desktop). Worker i gets ports 6130+i (RPC), 6140+i (data)
  and 9250+i (Prometheus), i from 1.

.PARAMETER WorkerDockerHosts
  One Docker host per worker ('' = local engine). Defaults to all local.

.PARAMETER AllWorkerDockerHosts
  The Docker host of every worker the rig has, active or not, in worker order. The teardown
  (step 1) runs `docker compose down -v --remove-orphans` on worker projects 1..(this count), so a layout
  with fewer workers than the last one leaves no TaskManager running on a worker it does not use (such a
  TaskManager re-registers with the new JobManager, the wait for exactly N TaskManagers times out, and
  taskmanager.load-balance.mode SLOTS would place subtasks on it). Only workers 1..-WorkerAddrs.Count are
  started again. The first entries must equal -WorkerDockerHosts; write 'local' for the local engine.
  Default: the active workers only.

.PARAMETER HostNetwork
  Run every role with host networking: each compose file gets its overlay *.hostnet.yml
  (network_mode: host, no published ports, host entries for the names Docker's DNS resolved). Removes
  Docker's bridge and port translation from every hop between machines. Linux engines only; the ports
  are the same numbers, now bound on each machine. Default off: bridge networking.

.EXAMPLE
  # test on one machine: everything on Docker Desktop, three TaskManagers with smaller memory limits
  ./deploy/multihost/Reset-MultiHostInfra.ps1 -Force -ServiceAddr host.docker.internal -ServiceHostEntry host-gateway `
      -WorkerAddrs host.docker.internal,host.docker.internal,host.docker.internal -TmMemLimit 3g -TmProcessSize 2304m `
      -FlinkRest http://localhost:8081 -OpenSearch http://localhost:9200

.EXAMPLE
  # cloud (Hetzner, private network 10.0.0.0/16): run in the driver container (compose.driver.yml)
  ./deploy/multihost/Reset-MultiHostInfra.ps1 -Force -ServiceAddr 10.0.0.2 -ServiceDockerHost ssh://root@10.0.0.2 `
      -WorkerAddrs 10.0.0.3,10.0.0.4,10.0.0.5 `
      -WorkerDockerHosts ssh://root@10.0.0.3,ssh://root@10.0.0.4,ssh://root@10.0.0.5

.EXAMPLE
  # same, with Prometheus on the driver (its local engine) and Kafka + ZooKeeper on an extra machine
  ./deploy/multihost/Reset-MultiHostInfra.ps1 -Force -ServiceAddr 10.0.0.2 -ServiceDockerHost ssh://root@10.0.0.2 `
      -WorkerAddrs 10.0.0.3,10.0.0.4,10.0.0.5 `
      -WorkerDockerHosts ssh://root@10.0.0.3,ssh://root@10.0.0.4,ssh://root@10.0.0.5 `
      -PrometheusDockerHost '' -KafkaAddr 10.0.0.7 -KafkaDockerHost ssh://root@10.0.0.7

.EXAMPLE
  # step down to 2 workers on a 3-worker rig: worker 3 is torn down and stays down
  ./deploy/multihost/Reset-MultiHostInfra.ps1 -Force -ServiceAddr 10.0.0.2 -ServiceDockerHost ssh://root@10.0.0.2 `
      -WorkerAddrs 10.0.0.3,10.0.0.4 -WorkerDockerHosts ssh://root@10.0.0.3,ssh://root@10.0.0.4 `
      -AllWorkerDockerHosts ssh://root@10.0.0.3,ssh://root@10.0.0.4,ssh://root@10.0.0.5 -Slots 6
#>
[CmdletBinding()]
param(
    [switch]$Force,
    [Parameter(Mandatory = $true)][string]$ServiceAddr,
    [string]$ServiceHostEntry = '',
    [string]$ServiceDockerHost = '',
    # Where Prometheus runs: the service machine's engine by default, or the driver's ('' = local) when
    # the service machine is small. It reaches the JobManager through -ServiceHostEntry either way.
    # The default word 'service' means: the same engine as -ServiceDockerHost.
    [string]$PrometheusDockerHost = 'service',
    # Where Kafka + ZooKeeper run ('service' = the service machine's engine). When they move to their own
    # machine, also give -KafkaAddr (its address for the driver) and -KafkaHostEntry (its IP for the
    # workers' host entry kafka-broker; defaults to -KafkaAddr).
    [string]$KafkaDockerHost = 'service',
    [string]$KafkaAddr = '',
    [string]$KafkaHostEntry = '',
    [Parameter(Mandatory = $true)][string[]]$WorkerAddrs,
    [string[]]$WorkerDockerHosts = @(),
    # Docker hosts of every worker of the rig, active or not; see .PARAMETER AllWorkerDockerHosts.
    [string[]]$AllWorkerDockerHosts = @(),
    [int]$Slots = 4,
    [int]$Partitions = 24,
    [string]$TmMemLimit = '4g',
    [string]$TmProcessSize = '3g',
    [string]$FlinkRest = '',
    [string]$OpenSearch = '',
    # Host networking on every role (overlays *.hostnet.yml; Linux engines only). Default: Docker bridge
    # networking with published ports.
    [switch]$HostNetwork
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'MultiHost.Common.ps1')
$script:UseHostNetwork = [bool]$HostNetwork
$RepoRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent

if (-not $ServiceHostEntry) { $ServiceHostEntry = $ServiceAddr }
$PrometheusDockerHost = Resolve-PlacedDockerHost $PrometheusDockerHost $ServiceDockerHost
$KafkaDockerHost      = Resolve-PlacedDockerHost $KafkaDockerHost $ServiceDockerHost
if (-not $KafkaAddr)      { $KafkaAddr = $ServiceAddr }
if (-not $KafkaHostEntry) { $KafkaHostEntry = $(if ($KafkaAddr -ne $ServiceAddr) { $KafkaAddr } else { $ServiceHostEntry }) }
if (-not $FlinkRest)  { $FlinkRest  = "http://${ServiceAddr}:8081" }
if (-not $OpenSearch) { $OpenSearch = "http://${ServiceAddr}:9200" }
$WorkerAddrs = Split-ListArg $WorkerAddrs
$WorkerDockerHosts = Resolve-WorkerDockerHosts $WorkerAddrs $WorkerDockerHosts
$AllWorkerDockerHosts = Resolve-AllWorkerDockerHosts $WorkerDockerHosts $AllWorkerDockerHosts

$InputTopic  = 'input.raw-sensor-reading'
$OutputTopic = 'output.sensor-anomaly-alert'

if (-not $Force) {
    Write-Host "This DELETES all containers and volumes of the multi-host rig on every machine named." -ForegroundColor Yellow
    if ((Read-Host "Type 'yes' to continue") -ne 'yes') { Write-Host 'Aborted.'; exit 1 }
}
Initialize-SshForDocker

# --- 1. Destroy -----------------------------------------------------------------------------------
Write-Step "Tearing down $($AllWorkerDockerHosts.Count) worker(s) ($($WorkerAddrs.Count) active) and the service machine"
for ($i = 1; $i -le $AllWorkerDockerHosts.Count; $i++) {
    # An inactive worker has no address in -WorkerAddrs; compose needs TM_HOST set to interpolate the file,
    # and `down` does not use its value.
    $tmHost = $(if ($i -le $WorkerAddrs.Count) { $WorkerAddrs[$i - 1] } else { 'inactive-worker' })
    $envMap = Get-WorkerEnv $i $tmHost $ServiceHostEntry $KafkaHostEntry $Slots $TmMemLimit $TmProcessSize
    Invoke-Compose $AllWorkerDockerHosts[$i - 1] (Get-WorkerProject $i) $WorkerComposeFile $envMap @('down', '-v', '--remove-orphans')
}
$promEnv = Get-PrometheusEnv $ServiceHostEntry $WorkerAddrs
Invoke-Compose $PrometheusDockerHost '' $PrometheusComposeFile $promEnv @('down', '-v', '--remove-orphans')
$kafkaEnv = Get-KafkaEnv $KafkaAddr
Invoke-Compose $KafkaDockerHost '' $KafkaComposeFile $kafkaEnv @('down', '-v', '--remove-orphans')
$serviceEnv = Get-ServiceEnv $KafkaHostEntry
Invoke-Compose $ServiceDockerHost '' $ServiceComposeFile $serviceEnv @('down', '-v', '--remove-orphans')

# --- 2. Service machine up ------------------------------------------------------------------------
Write-Step "Starting the service machine ($ServiceAddr)"
Invoke-Compose $ServiceDockerHost '' $ServiceComposeFile $serviceEnv @('up', '-d')
Write-Step "Starting Kafka + ZooKeeper ($KafkaAddr)"
Invoke-Compose $KafkaDockerHost '' $KafkaComposeFile $kafkaEnv @('up', '-d')

# --- 3. Readiness ---------------------------------------------------------------------------------
Write-Step 'Waiting for services'
Wait-Until 'Kafka broker' {
    Invoke-Docker $KafkaDockerHost @('exec', 'kafka-broker', 'kafka-topics', '--bootstrap-server', 'kafka-broker:29092', '--list') | Out-Null
    $LASTEXITCODE -eq 0
}
Wait-Until 'OpenSearch' {
    $h = Invoke-RestMethod -Uri "$OpenSearch/_cluster/health" -TimeoutSec 5
    $h.status -in @('green', 'yellow')
}
Wait-Until 'Flink JobManager' {
    (Invoke-WebRequest -Uri "$FlinkRest/overview" -UseBasicParsing -TimeoutSec 5).StatusCode -eq 200
}

# --- 4. Kafka topics ------------------------------------------------------------------------------
Write-Step "Creating Kafka topics ($Partitions partitions)"
foreach ($t in @($InputTopic, $OutputTopic)) {
    Invoke-Docker $KafkaDockerHost @('exec', 'kafka-broker', 'kafka-topics', '--bootstrap-server', 'kafka-broker:29092',
        '--create', '--if-not-exists', '--topic', $t, '--partitions', "$Partitions", '--replication-factor', '1') | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "creating topic '$t' failed ($LASTEXITCODE)" }
    $desc = Invoke-Docker $KafkaDockerHost @('exec', 'kafka-broker', 'kafka-topics', '--bootstrap-server', 'kafka-broker:29092',
        '--describe', '--topic', $t)
    $n = @($desc | Select-String -Pattern '^\s*Topic:\s*\S+\s+Partition:').Count
    if ($n -ne $Partitions) { throw "topic '$t' has $n partition(s), expected $Partitions" }
    Write-Host "  topic: $t  $n partitions  ok"
}

# --- 5. OpenSearch index templates + indices ------------------------------------------------------
Write-Step 'Applying the OpenSearch index templates + creating indices'
$templateDir = Join-Path $RepoRoot 'deploy/opensearch'
foreach ($f in (Get-ChildItem -Path $templateDir -Filter 'index-template.*.json')) {
    $body      = Get-Content -LiteralPath $f.FullName -Raw
    $indexName = ($body | ConvertFrom-Json).index_patterns[0]
    Invoke-RestMethod -Method Put -Uri "$OpenSearch/_index_template/$indexName" -ContentType 'application/json' -Body $body | Out-Null
    Write-Host "  template: $indexName  (from $($f.Name))"
    try {
        Invoke-RestMethod -Method Put -Uri "$OpenSearch/$indexName" -TimeoutSec 15 | Out-Null
        Write-Host "  index:    $indexName  created"
    } catch {
        $errorBody = $null
        if ($_.ErrorDetails) { $errorBody = $_.ErrorDetails.Message }
        if ($errorBody -match 'resource_already_exists_exception') { Write-Host "  index:    $indexName  (already exists)" }
        else { throw "creating index '$indexName' failed: $($_.Exception.Message)" }
    }
}

# --- 6. Workers up, wait for registration ---------------------------------------------------------
Write-Step "Starting $($WorkerAddrs.Count) worker(s)"
for ($i = 1; $i -le $WorkerAddrs.Count; $i++) {
    $envMap = Get-WorkerEnv $i $WorkerAddrs[$i - 1] $ServiceHostEntry $KafkaHostEntry $Slots $TmMemLimit $TmProcessSize
    Invoke-Compose $WorkerDockerHosts[$i - 1] (Get-WorkerProject $i) $WorkerComposeFile $envMap @('up', '-d')
}
$expectedTms = $WorkerAddrs.Count
Wait-Until "$expectedTms TaskManager(s) with $($expectedTms * $Slots) slots" {
    $tms = @((Invoke-RestMethod -Uri "$FlinkRest/taskmanagers" -TimeoutSec 5).taskmanagers)
    $slotSum = 0; foreach ($tm in $tms) { $slotSum += [int]$tm.slotsNumber }
    ($tms.Count -eq $expectedTms) -and ($slotSum -eq $expectedTms * $Slots)
} 240 3

# --- 7. Prometheus, last, so every target it is given already exists ------------------------------
Write-Step "Starting Prometheus ($(if ($PrometheusDockerHost) { $PrometheusDockerHost } else { 'local engine' }))"
Invoke-Compose $PrometheusDockerHost '' $PrometheusComposeFile $promEnv @('up', '-d')

$tms = @((Invoke-RestMethod -Uri "$FlinkRest/taskmanagers").taskmanagers)
foreach ($tm in $tms) { Write-Host ("  taskmanager {0}  path {1}  slots {2}" -f $tm.id, $tm.path, $tm.slotsNumber) }
Write-Step 'Multi-host rig ready'

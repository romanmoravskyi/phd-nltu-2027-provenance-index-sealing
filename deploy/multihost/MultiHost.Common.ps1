<#
.SYNOPSIS
  Helpers shared by Reset-MultiHostInfra.ps1, Initialize-Driver.ps1 and the experiment harness
  (experiments/episode-seal/Run-EpisodeSeal.ps1). Dot-source it.

.DESCRIPTION
  Console and wait helpers, the names and ports of the worker projects, and Docker calls that may target a
  remote engine.

  Names and ports:
    worker i (from 1): compose project pav2mh-worker-<i>, container pav2mh-tm-<i>,
                       ports 6130+i (TaskManager RPC), 6140+i (data exchange), 9250+i (Prometheus)
    service machine:   compose project pav2mh-service (name: in compose.service.yml)
    Prometheus:        compose project pav2mh-prometheus, on the service machine or the driver
    Kafka + ZooKeeper: compose project pav2mh-kafka, on the service machine or an extra machine
#>

# No Set-StrictMode here: dot-sourcing would impose it on the calling script.

# $IsLinux does not exist in Windows PowerShell 5.1, so the platform test is this one.
$script:OnUnix = ([Environment]::OSVersion.Platform -eq [PlatformID]::Unix)

$script:ServiceComposeFile = Join-Path $PSScriptRoot 'compose.service.yml'
$script:WorkerComposeFile  = Join-Path $PSScriptRoot 'compose.worker.yml'
$script:PrometheusComposeFile = Join-Path $PSScriptRoot 'compose.prometheus.yml'
$script:KafkaComposeFile   = Join-Path $PSScriptRoot 'compose.kafka.yml'

# Host networking: when the calling script sets $script:UseHostNetwork, Invoke-Compose adds the
# overlay <name>.hostnet.yml next to each compose file (network_mode: host, ports dropped, host entries for
# the names Docker's DNS used to resolve). Bridge networking stays the default.
$script:UseHostNetwork = $false

function Write-Step([string]$msg) { Write-Host "`n=== $msg ===" -ForegroundColor Cyan }

function Wait-Until([string]$label, [scriptblock]$check, [int]$timeoutSec = 180, [int]$everySec = 3) {
    Write-Host -NoNewline "  waiting for $label "
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        $ok = $false
        try { $ok = [bool](& $check) } catch { $ok = $false }
        if ($ok) { Write-Host ' ready' -ForegroundColor Green; return }
        Write-Host -NoNewline '.'
        Start-Sleep -Seconds $everySec
    }
    throw "$label did not become ready within ${timeoutSec}s"
}

function Get-WorkerProject([int]$i)       { return "pav2mh-worker-$i" }
function Get-TaskManagerName([int]$i)     { return "pav2mh-tm-$i" }
function Get-TaskManagerPromPort([int]$i) { return 9250 + $i }

# `powershell -File script.ps1 -WorkerAddrs a,b,c` hands the script one string "a,b,c" (only -Command and
# in-session calls build an array), so every list parameter is split on commas here.
function Split-ListArg([string[]]$values) {
    return @($values | ForEach-Object { "$_" -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne '' })
}

function Resolve-WorkerDockerHosts([string[]]$workerAddrs, [string[]]$workerDockerHosts) {
    $workerDockerHosts = Split-ListArg $workerDockerHosts
    if (-not $workerDockerHosts -or $workerDockerHosts.Count -eq 0) { return @($workerAddrs | ForEach-Object { '' }) }
    if ($workerDockerHosts.Count -ne $workerAddrs.Count) {
        throw "WorkerDockerHosts has $($workerDockerHosts.Count) entries, WorkerAddrs $($workerAddrs.Count): give one per worker"
    }
    return $workerDockerHosts
}

# Docker hosts of every worker the rig has, active or not, so the reset can tear down a worker a
# smaller layout does not use: left running, its TaskManager re-registers with the new JobManager. Worker i
# is project pav2mh-worker-<i> on entry i, so the first N entries must be the active workers' hosts. The word
# 'local' stands for the local engine (an empty entry is dropped by Split-ListArg). Empty = the active ones.
function Resolve-AllWorkerDockerHosts([string[]]$activeDockerHosts, [string[]]$allWorkerDockerHosts) {
    $all = @(Split-ListArg $allWorkerDockerHosts | ForEach-Object { if ($_ -eq 'local') { '' } else { $_ } })
    if ($all.Count -eq 0) { return @($activeDockerHosts) }
    if ($all.Count -lt $activeDockerHosts.Count) {
        throw "AllWorkerDockerHosts has $($all.Count) entries, fewer than the $($activeDockerHosts.Count) active worker(s)"
    }
    for ($i = 0; $i -lt $activeDockerHosts.Count; $i++) {
        if ($all[$i] -ne $activeDockerHosts[$i]) {
            throw "AllWorkerDockerHosts entry $($i + 1) is '$($all[$i])' but active worker $($i + 1) runs on '$($activeDockerHosts[$i])': list the active workers first, in the same order"
        }
    }
    return $all
}

function Get-WorkerEnv([int]$i, [string]$tmHost, [string]$serviceHostEntry, [string]$kafkaHostEntry, [int]$slots, [string]$memLimit, [string]$processSize) {
    return [ordered]@{
        SERVICE_HOST_ENTRY = $serviceHostEntry
        KAFKA_HOST_ENTRY   = $kafkaHostEntry
        TM_NAME            = Get-TaskManagerName $i
        TM_HOST            = $tmHost
        TM_RPC_PORT        = "$(6130 + $i)"
        TM_DATA_PORT       = "$(6140 + $i)"
        TM_PROM_PORT       = "$(Get-TaskManagerPromPort $i)"
        TM_SLOTS           = "$slots"
        TM_MEM_LIMIT       = $memLimit
        TM_PROCESS_SIZE    = $processSize
    }
}

function Get-ServiceEnv([string]$kafkaHostEntry) { return [ordered]@{ KAFKA_HOST_ENTRY = $kafkaHostEntry } }

function Get-KafkaEnv([string]$kafkaAddr) { return [ordered]@{ KAFKA_ADVERTISED_ADDR = $kafkaAddr } }

# 'service' as a Docker host means: the same engine as the service machine (the default placement of
# Prometheus and of Kafka). Resolved here so the reset script and the harness agree.
function Resolve-PlacedDockerHost([string]$value, [string]$serviceDockerHost) {
    if ($value -eq 'service') { return $serviceDockerHost }
    return $value
}

function Get-PrometheusEnv([string]$serviceHostEntry, [string[]]$workerAddrs) {
    $targets = for ($i = 1; $i -le $workerAddrs.Count; $i++) { '{0}:{1}' -f $workerAddrs[$i - 1], (Get-TaskManagerPromPort $i) }
    return [ordered]@{ SERVICE_HOST_ENTRY = $serviceHostEntry; PROM_TM_TARGETS = ($targets -join ', ') }
}

# A native docker call, optionally against a remote engine (-H ssh://user@host). Runs with
# $ErrorActionPreference relaxed, so progress on stderr is not a terminating error under PowerShell 5.1.
# Returns stdout+stderr as strings; callers check $LASTEXITCODE.
function Invoke-Docker([string]$dockerHost, [string[]]$dockerArgs) {
    $all = @()
    if ($dockerHost) { $all += @('-H', $dockerHost) }
    $all += $dockerArgs
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & docker @all 2>&1 | ForEach-Object { "$_" } }
    finally { $ErrorActionPreference = $prev }
}

# docker compose with variables passed through the process environment (compose interpolates ${VAR} from
# it), restored afterwards so one worker's values never leak into the next call.
function Invoke-Compose([string]$dockerHost, [string]$project, [string]$file, $envMap, [string[]]$composeArgs) {
    $saved = @{}
    foreach ($k in $envMap.Keys) { $saved[$k] = [Environment]::GetEnvironmentVariable($k); [Environment]::SetEnvironmentVariable($k, [string]$envMap[$k]) }
    try {
        $a = @('compose', '-f', $file)
        if ($script:UseHostNetwork) {
            $overlay = [IO.Path]::ChangeExtension($file, '.hostnet.yml')
            if (-not (Test-Path $overlay)) { throw "host networking asked for, but $overlay is missing" }
            $a += @('-f', $overlay)
        }
        if ($project) { $a += @('-p', $project) }
        $a += $composeArgs
        $out = Invoke-Docker $dockerHost $a
        $code = $LASTEXITCODE
        $out | ForEach-Object { Write-Host "    $_" }
        if ($code -ne 0) { throw "docker compose $($composeArgs -join ' ') failed ($code) on '$(if ($dockerHost) { $dockerHost } else { 'local' })' for $file" }
    } finally {
        foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k]) }
    }
}

# Inside the driver container the host's ~/.ssh is mounted read-only at $env:PAV2MH_SSH_SOURCE with the
# host's file modes, which ssh rejects for a private key. Copy it once to ~/.ssh with 0600. No-op elsewhere.
function Initialize-SshForDocker {
    $src = $env:PAV2MH_SSH_SOURCE
    if (-not $src -or -not (Test-Path $src)) { return }
    $dst = Join-Path $HOME '.ssh'
    if (Test-Path (Join-Path $dst '.pav2mh-copied')) { return }
    New-Item -ItemType Directory -Force -Path $dst | Out-Null
    Copy-Item -Path (Join-Path $src '*') -Destination $dst -Recurse -Force
    & chmod 700 $dst
    Get-ChildItem $dst -File | ForEach-Object { & chmod 600 $_.FullName }
    New-Item -ItemType File -Path (Join-Path $dst '.pav2mh-copied') -Force | Out-Null
}

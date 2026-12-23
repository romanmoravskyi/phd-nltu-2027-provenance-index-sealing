<#
.SYNOPSIS
  Pure helpers of Run-EpisodeSeal.ps1. Dot-source it. No I/O in this file.

.DESCRIPTION
  Everything here except Get-EpochMs is a function of its arguments, so tests/Test-EpisodeSealCommon.ps1 checks it
  without a
  stack: scenario table, schedule parsing, anchor minute, episode timeline, job program arguments, the
  chain check on the plan of the running job, the delete plan for the first detailed episode.
#>

# --- scenario table --------------------------------------------------------------------------------------
# Mode       = the job's episode.mode (seal | naming | off).
# Policy     = the ISM policy installed before the bootstrap indices ('' = none attaches to detailed indices);
#              'method' = the job's deploy/opensearch/episode-seal/ism-policy.provenance-episode-seal.json, only
#              with episode.mode=seal.
# Outside    = the outside script run at 1 s beside the job ('' | count | idle).
# Rps        = offered rate when -Rps is not given.
# KillAtS    = offset from the anchor at which one TaskManager is killed (-1 = never).
# CrashEpisode = value of test.crash.after.rollover.episode ('' = unset; 'first' = the episodeSeq of the first
#              detailed episode of the schedule, resolved by Run-EpisodeSeal.ps1: 2 for the default schedule).
# ExpectedFailures = entries the job's exception history must hold for the run to count as the scenario.
# Gate       = which set of criteria the analysis applies (Analyze-EpisodeSeal.py, function judge).
function Get-EpisodeScenario([string]$scenario) {
    $base = @{ Mode = 'seal'; Policy = 'method'; Outside = ''; Rps = 2500; KillAtS = -1; CrashEpisode = ''; ExpectedFailures = 0 }
    $over = switch ($scenario) {
        'method'  { @{ Gate = 'method' } }
        'polled'  { @{ Mode = 'off';    Policy = 'polled'; Gate = 'polled' } }
        'count'   { @{ Mode = 'off';    Policy = '';       Outside = 'count'; Gate = 'count' } }
        'naming'  { @{ Mode = 'naming'; Policy = '';       Outside = 'idle';  Gate = 'naming' } }
        'restart' { @{ KillAtS = 413; ExpectedFailures = 1; Gate = 'restart' } }   # 6:53
        'crash'   { @{ CrashEpisode = 'first'; ExpectedFailures = 1; Gate = 'crash' } }
        'backlog' { @{ Rps = 15000; Gate = 'backlog' } }
        default   { throw "unknown scenario '$scenario' (method | polled | count | naming | restart | crash | backlog)" }
    }
    $s = @{}
    foreach ($k in $base.Keys) { $s[$k] = $base[$k] }
    foreach ($k in $over.Keys) { $s[$k] = $over[$k] }
    $s['Scenario'] = $scenario
    return $s
}

# --- schedule ---------------------------------------------------------------------------------------------
# Entry format as in the job's ScheduledControlSource: <offset>:<LEVEL>. For a run use the units s or m: this
# function also reads ms and h, but the job rejects them.
# Returns entries sorted by offset: @{ OffsetMs; Level }.
function ConvertFrom-ControlSchedule([string]$schedule) {
    if (-not $schedule) { throw 'empty control schedule' }
    $entries = foreach ($tok in ($schedule -split ',')) {
        $t = $tok.Trim()
        if (-not $t) { continue }
        if ($t -notmatch '^(\d+)(ms|s|m|h):(DETAILED|SUMMARY|NONE)$') { throw "malformed schedule entry '$t'" }
        $n = [long]$Matches[1]
        $mult = switch ($Matches[2]) { 'ms' { 1 } 's' { 1000 } 'm' { 60000 } 'h' { 3600000 } }
        [pscustomobject]@{ OffsetMs = $n * $mult; Level = $Matches[3] }
    }
    return @($entries | Sort-Object OffsetMs)
}

# Detailed episodes of a schedule, in order: @{ K; StartMs; EndMs }. K is the job's episodeSeq:
# the job starts at DETAILED with episodeSeq 0, and every entry whose level differs from the
# current one adds 1; an entry with the same level adds nothing. So the default schedule
# 0s:SUMMARY,30s:DETAILED,150s:SUMMARY,... has its detailed episodes at episodeSeq 2, 4 and 6. EndMs = offset
# of the change that leaves DETAILED, -1 if the schedule ends in DETAILED. A schedule whose first entry is
# DETAILED gives episode 0 with StartMs 0.
function Get-ScheduleEpisodes($entries) {
    $eps = @(); $seq = 0; $level = 'DETAILED'
    $open = [pscustomobject]@{ K = 0; StartMs = 0; EndMs = -1 }
    foreach ($e in $entries) {
        if ($e.Level -eq $level) { continue }
        $seq++; $level = $e.Level
        if ($level -eq 'DETAILED') { $open = [pscustomobject]@{ K = $seq; StartMs = $e.OffsetMs; EndMs = -1 } }
        elseif ($null -ne $open) {
            # an episode 0 closed at offset 0 never held a window: the job is SUMMARY from its first message
            if (-not ($open.K -eq 0 -and $e.OffsetMs -eq 0)) { $open.EndMs = $e.OffsetMs; $eps += $open }
            $open = $null
        }
    }
    if ($null -ne $open) { $eps += $open }
    return ,$eps
}

# The anchor minute: the first wall-clock minute boundary at least $minLeadMs after $nowMs (epoch ms).
function Get-AnchorEpochMs([long]$nowMs, [long]$minLeadMs) {
    $t = $nowMs + $minLeadMs
    return [long]([math]::Ceiling($t / 60000.0) * 60000)
}

# The run's timeline in epoch ms, from the anchor.
function Get-RunTimeline([long]$anchorMs, [int]$loadLeadS, [int]$loadMinutes, [int]$deleteAtS, [int]$tailS, [int]$killAtS) {
    $loadLaunch = $anchorMs - 1000L * $loadLeadS
    return [ordered]@{
        anchor_ms        = $anchorMs
        load_launch_ms   = $loadLaunch
        load_end_plan_ms = $loadLaunch + 60000L * $loadMinutes
        delete_at_ms     = $anchorMs + 1000L * $deleteAtS
        tail_end_ms      = $anchorMs + 1000L * ($deleteAtS + $tailS)
        kill_at_ms       = $(if ($killAtS -ge 0) { $anchorMs + 1000L * $killAtS } else { -1 })
    }
}

# --- job program arguments --------------------------------------------------------------------------------
# $net: @{ Kafka = 'host:port' in the Flink network; OpenSearchHost; OpenSearchPort }.
# The parameters up to --control.schedule set up the pipeline (Kafka, OpenSearch, deduplication, storage tiers);
# the anchor, --episode.mode, --checkpoint.* and --test.crash.* belong to episode sealing.
function Get-EpisodeProgramArgs([string]$runId, $scenario, $net, [string]$schedule, [long]$anchorMs, [string]$checkpointDir,
                                [int]$checkpointIntervalMs = 5000, [int]$checkpointMinPauseMs = 2000, [bool]$coordinatorEnabled = $true,
                                [int]$controlPollMs = 5000) {
    $tf = { param($b) if ($b) { 'true' } else { 'false' } }
    $a = @(
        '--job.type', 'episode-seal',
        '--run.id', $runId,
        '--source.bootstrap.servers', $net.Kafka,
        '--source.topic', 'input.raw-sensor-reading',
        '--source.group', 'sensor-reading-processor',
        '--processing.windows.size.seconds', '60',
        '--sink.bootstrap.servers', $net.Kafka,
        '--sink.topic', 'output.sensor-anomaly-alert',
        '--sink.opensearch.hostname', $net.OpenSearchHost,
        '--sink.opensearch.port', "$($net.OpenSearchPort)",
        '--sink.opensearch.batch.size', '100',
        '--sink.opensearch.batch.interval.milliseconds', '1000',
        '--sink.opensearch.aggregated-readings.index', 'sensor-readings.aggregated',
        '--sink.opensearch.anomaly-provenance.index', 'sensor-readings.anomaly.provenance',
        '--source.metadata.topic', 'input.sensor-metadata',
        '--source.metadata.group', 'sensor-metadata-processor',
        '--sink.opensearch.provenance.detailed.alias', 'provenance-detailed-write',
        '--sink.opensearch.provenance.summary.alias', 'provenance-summary-write',
        '--sink.opensearch.provenance.subgraphs.alias', 'provenance-subgraphs-write',
        '--dedup.enabled', 'true',
        '--dedup.cache.maxEntries', '10000',
        '--storage.tiering.enabled', 'true',
        '--storage.coordinator.enabled', (& $tf $coordinatorEnabled),
        '--storage.coordinator.refresh.relax.enabled', 'true',
        '--control.source.type', 'scheduled',
        '--control.poll.ms', "$controlPollMs",
        '--control.schedule', $schedule,
        '--control.schedule.anchor.epoch.ms', "$anchorMs",
        '--episode.mode', $scenario.Mode,
        '--checkpoint.interval.ms', "$checkpointIntervalMs",
        '--checkpoint.min-pause.ms', "$checkpointMinPauseMs"
    )
    # '' = omit: the cluster's state.checkpoints.dir stays (on several machines: a folder local to each)
    if ($checkpointDir) { $a += @('--checkpoint.dir', $checkpointDir) }
    if ($scenario.CrashEpisode) { $a += @('--test.crash.after.rollover.episode', "$($scenario.CrashEpisode)") }
    foreach ($x in $a) { if ("$x" -match '\s') { throw "program argument with whitespace: '$x'" } }
    return ($a -join ' ')
}

# --- chain check ------------------------------------------------------------------------------------------
# Sealing is correct only if the window, its process function, the episode router and the detailed sink writer
# run in one task: then a checkpoint that covers the end of an episode also covers all its writes. In
# GET /jobs/<id>/plan one node's description must hold, in this order, the window,
# anomaly-detection-result-process-function, episode-router and tiered-provenance-opensearch-sink: Writer. The
# patterns are literal substrings, matched in order. Returns that description or $null.
function Find-ChainedVertex([string[]]$descriptions, [string[]]$patterns) {
    foreach ($n in $descriptions) {
        if (-not $n) { continue }
        $pos = 0; $all = $true
        foreach ($p in $patterns) {
            $i = $n.IndexOf($p, $pos, [StringComparison]::Ordinal)
            if ($i -lt 0) { $all = $false; break }
            $pos = $i + $p.Length
        }
        if ($all) { return $n }
    }
    return $null
}

# --- delete of the first detailed episode ----------------------------------------------------------------
# $groups: rows @{ index; seq; count } from the grouped count (seq = $null for documents without episodeSeq).
# $episode = the episodeSeq to delete (Run-EpisodeSeal.ps1 passes the first detailed episode of the schedule, 2);
# -1 = the lowest episodeSeq with documents. An index that holds only documents of that episode is deleted
# whole (its bytes go at once); an index that also holds other documents can only lose the episode by
# delete-by-query (tombstones, docs.deleted rises, bytes stay until a merge).
function Get-DeletePlan($groups, [long]$episode = -1) {
    $withSeq = @($groups | Where-Object { $null -ne $_.seq -and "$($_.seq)" -ne '' -and [long]$_.count -gt 0 })
    if ($episode -ge 0) { $withSeq = @($withSeq | Where-Object { [long]$_.seq -eq $episode }) }
    if ($withSeq.Count -eq 0) { return [pscustomobject]@{ Episode = $(if ($episode -ge 0) { $episode } else { $null }); Actions = @() } }
    $ep = ($withSeq | ForEach-Object { [long]$_.seq } | Measure-Object -Minimum).Minimum
    $actions = @()
    foreach ($ix in @($withSeq | Where-Object { [long]$_.seq -eq $ep } | ForEach-Object { $_.index } | Sort-Object -Unique)) {
        $epDocs = [long](($groups | Where-Object { $_.index -eq $ix -and "$($_.seq)" -ne '' -and $null -ne $_.seq -and [long]$_.seq -eq $ep } | Measure-Object -Property count -Sum).Sum)
        $all = [long](($groups | Where-Object { $_.index -eq $ix } | Measure-Object -Property count -Sum).Sum)
        $actions += [pscustomobject]@{ Index = $ix; Kind = $(if ($all -eq $epDocs) { 'delete-index' } else { 'delete-by-query' }); EpisodeDocs = $epDocs; ForeignDocs = $all - $epDocs }
    }
    return [pscustomobject]@{ Episode = $ep; Actions = $actions }
}

# --- small formatting -------------------------------------------------------------------------------------
function Get-EpochMs { return [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() }
function Format-EpochMs([long]$ms) { return [DateTimeOffset]::FromUnixTimeMilliseconds($ms).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ss.fffZ') }

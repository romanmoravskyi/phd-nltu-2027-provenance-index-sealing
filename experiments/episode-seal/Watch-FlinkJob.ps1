<#
.SYNOPSIS
  Polls the Flink REST API every -IntervalMs for the job state and its checkpoint statistics; one JSON line
  per poll.

.DESCRIPTION
  The sealing step waits for a completed checkpoint, and the time bounds assume a 5 s checkpoint interval and a
  checkpoint of at most 5 s, so the checkpoints are part of the record. Flink keeps only the last 10
  checkpoints in its history (web.checkpoints.history), so a 17-minute run at 5 s needs this poll to keep
  them all; Analyze-EpisodeSeal.py de-duplicates by checkpoint id.

  Each line: t_ms, state (job state: RUNNING, RESTARTING, ...), counts (completed, failed, in_progress,
  restored, total), latest (completed, failed, restored, savepoint: id, trigger and ack time, duration,
  size), history (id, status, trigger_timestamp, latest_ack_timestamp, end_to_end_duration, checkpointed_size).
  A failed call writes {t_ms, error}. Runs until -UntilEpochMs or -StopFile.
#>
param(
    [Parameter(Mandatory = $true)][string]$FlinkRest,
    [Parameter(Mandatory = $true)][string]$JobId,
    [Parameter(Mandatory = $true)][string]$OutFile,
    [Parameter(Mandatory = $true)][long]$UntilEpochMs,
    [string]$StopFile = '',
    [int]$IntervalMs = 2000
)
$ErrorActionPreference = 'Stop'
function Get-NowMs { [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() }
# Appends lines with FileShare.ReadWrite and retries, so a reader that opens the file mid-run (an analysis
# pass, a tail) cannot end this script: Add-Content fails with "Stream was not readable" in that case.
# Lines that still cannot be written stay in $script:Pending for the next call.
$script:Pending = New-Object System.Collections.Generic.List[string]
function Add-Lines([string]$path, [string[]]$lines) {
    foreach ($l in $lines) { $script:Pending.Add($l) }
    for ($i = 0; $i -lt 10; $i++) {
        try {
            $fs = New-Object System.IO.FileStream($path, [System.IO.FileMode]::Append, [System.IO.FileAccess]::Write, [System.IO.FileShare]::ReadWrite)
            try {
                $w = New-Object System.IO.StreamWriter($fs, (New-Object System.Text.UTF8Encoding($false)))
                foreach ($l in $script:Pending) { $w.WriteLine($l) }
                $w.Flush()
            } finally { $fs.Dispose() }
            $script:Pending.Clear()
            return
        } catch { Start-Sleep -Milliseconds 50 }
    }
}
function Select-Ckpt($c) {
    if ($null -eq $c) { return $null }
    return [ordered]@{
        id = $c.id; status = $c.status; trigger_timestamp = $c.trigger_timestamp; latest_ack_timestamp = $c.latest_ack_timestamp
        end_to_end_duration = $c.end_to_end_duration; checkpointed_size = $c.checkpointed_size
        restore_timestamp = $c.restore_timestamp; failure_timestamp = $c.failure_timestamp; failure_message = $c.failure_message
    }
}

while ($true) {
    $now = Get-NowMs
    if ($now -ge $UntilEpochMs -or ($StopFile -and (Test-Path $StopFile))) { break }
    $next = [long]([math]::Floor($now / $IntervalMs) + 1) * $IntervalMs
    Start-Sleep -Milliseconds ([int]($next - $now))
    $t0 = Get-NowMs
    try {
        $job = Invoke-RestMethod -Uri "$FlinkRest/jobs/$JobId" -TimeoutSec 5
        $ck = Invoke-RestMethod -Uri "$FlinkRest/jobs/$JobId/checkpoints" -TimeoutSec 5
        $rec = [ordered]@{
            t_ms = $t0; state = $job.state
            counts = $ck.counts
            latest = [ordered]@{
                completed = Select-Ckpt $ck.latest.completed; failed = Select-Ckpt $ck.latest.failed
                restored = Select-Ckpt $ck.latest.restored; savepoint = Select-Ckpt $ck.latest.savepoint
            }
            history = @($ck.history | ForEach-Object { Select-Ckpt $_ })
        }
    } catch {
        $rec = [ordered]@{ t_ms = $t0; error = $_.Exception.Message }
    }
    Add-Lines $OutFile @($rec | ConvertTo-Json -Compress -Depth 6)
}

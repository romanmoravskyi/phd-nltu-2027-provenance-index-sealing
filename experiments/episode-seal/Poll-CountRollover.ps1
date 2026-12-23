<#
.SYNOPSIS
  Baseline "1 s poller on document count" of the episode-seal experiment: every second refresh the write
  alias, roll it over if the write index holds at least -MaxDocs documents, and then block and merge the old
  index at once.

.DESCRIPTION
  The default threshold of 3 000 documents is the size of the shortest episode of the experiment (two windows of
  1 500 documents). It is chosen knowing the schedule, which favours this baseline.

  One tick:
    POST <alias>/_refresh
    POST <alias>/_rollover   {"conditions":{"max_docs":<MaxDocs>}}   (OpenSearch rolls over only if met)
    if rolled_over:  PUT <old>/_settings {"index.blocks.write":true}
                     POST <old>/_forcemerge?max_num_segments=1        (waits for the merge)
  Every tick that rolled over, and every failed call, is one JSON line in -OutFile with the epoch-ms time
  of each step; a heartbeat line every 60 s shows the poller was alive. The sampler
  (Watch-DetailedIndices.ps1) is the record the analysis uses for times; this log is the cross-check.
  Runs until -UntilEpochMs or -StopFile.
#>
param(
    [Parameter(Mandatory = $true)][string]$OpenSearch,
    [Parameter(Mandatory = $true)][string]$OutFile,
    [Parameter(Mandatory = $true)][long]$UntilEpochMs,
    [string]$StopFile = '',
    [int]$IntervalMs = 1000,
    [long]$MaxDocs = 3000,
    [string]$Alias = 'provenance-detailed-write'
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
function Write-Line($rec) { Add-Lines $OutFile @($rec | ConvertTo-Json -Compress -Depth 5) }

$body = @{ conditions = @{ max_docs = $MaxDocs } } | ConvertTo-Json -Compress
$lastBeat = 0L
while ($true) {
    $now = Get-NowMs
    if ($now -ge $UntilEpochMs -or ($StopFile -and (Test-Path $StopFile))) { break }
    $next = [long]([math]::Floor($now / $IntervalMs) + 1) * $IntervalMs
    Start-Sleep -Milliseconds ([int]($next - $now))
    $rec = [ordered]@{ actor = 'count-poller'; t_ms = (Get-NowMs) }
    try {
        Invoke-RestMethod -Method Post -Uri "$OpenSearch/$Alias/_refresh" -TimeoutSec 10 | Out-Null
        $rec.refresh_done_ms = Get-NowMs
        $r = Invoke-RestMethod -Method Post -Uri "$OpenSearch/$Alias/_rollover" -ContentType 'application/json' -Body $body -TimeoutSec 10
        $rec.rollover_done_ms = Get-NowMs
        if ($r.rolled_over) {
            $rec.action = 'rollover'; $rec.old_index = $r.old_index; $rec.new_index = $r.new_index; $rec.conditions = $r.conditions
            Invoke-RestMethod -Method Put -Uri "$OpenSearch/$($r.old_index)/_settings" -ContentType 'application/json' `
                -Body '{"index.blocks.write":true}' -TimeoutSec 10 | Out-Null
            $rec.block_done_ms = Get-NowMs
            Invoke-RestMethod -Method Post -Uri "$OpenSearch/$($r.old_index)/_forcemerge?max_num_segments=1" -TimeoutSec 300 | Out-Null
            $rec.merge_done_ms = Get-NowMs
            Write-Line $rec
        } elseif ($rec.t_ms - $lastBeat -ge 60000) {
            $rec.action = 'heartbeat'; $rec.conditions = $r.conditions; Write-Line $rec; $lastBeat = $rec.t_ms
        }
    } catch {
        $rec.action = 'error'; $rec.error = $_.Exception.Message
        if ($_.ErrorDetails) { $rec.error_body = $_.ErrorDetails.Message }
        Write-Line $rec
    }
}

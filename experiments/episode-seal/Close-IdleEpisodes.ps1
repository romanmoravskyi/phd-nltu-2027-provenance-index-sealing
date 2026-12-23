<#
.SYNOPSIS
  Baseline "naming with an idle close" of the episode-seal experiment: every second, block and merge any
  episode index that has had no write for -IdleSeconds.

.DESCRIPTION
  The job runs with episode.mode=naming (the sink writes provenance-detailed-ep-<n>, no sealing); this outside
  script checks every second and blocks and merges an episode index after 90 s without writes. Index State
  Management has no "no writes for N minutes" condition, so the idle close is emulated outside the store.

  "A write" is a rise of the index's primary indexing counter (_stats indexing.index_total), the same
  counter the sampler records. An index is first seen with its counter; if that is above 0 the first-seen
  time counts as its last write. An index whose counter has not moved for -IdleSeconds and is above 0 is
  closed: PUT index.blocks.write=true, then POST _forcemerge?max_num_segments=1. An index found already
  blocked is never touched. Each close and each failed call is one JSON line in -OutFile; a heartbeat every
  60 s. Runs until -UntilEpochMs or -StopFile.
#>
param(
    [Parameter(Mandatory = $true)][string]$OpenSearch,
    [Parameter(Mandatory = $true)][string]$OutFile,
    [Parameter(Mandatory = $true)][long]$UntilEpochMs,
    [string]$StopFile = '',
    [int]$IntervalMs = 1000,
    [int]$IdleSeconds = 90,
    [string]$Pattern = 'provenance-detailed-ep-*'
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

$state = @{}   # index -> @{ total; last_change_ms; closed }
$lastBeat = 0L
while ($true) {
    $now = Get-NowMs
    if ($now -ge $UntilEpochMs -or ($StopFile -and (Test-Path $StopFile))) { break }
    $next = [long]([math]::Floor($now / $IntervalMs) + 1) * $IntervalMs
    Start-Sleep -Milliseconds ([int]($next - $now))
    $t = Get-NowMs
    try {
        $stats = Invoke-RestMethod -Uri "$OpenSearch/$Pattern/_stats/indexing?level=indices&expand_wildcards=open&allow_no_indices=true" -TimeoutSec 5
        $settings = Invoke-RestMethod -Uri "$OpenSearch/$Pattern/_settings?flat_settings=true&expand_wildcards=open&allow_no_indices=true" -TimeoutSec 5
        if ($null -ne $stats.indices) {
            foreach ($ip in $stats.indices.PSObject.Properties) {
                $ix = $ip.Name
                $total = [long]$ip.Value.primaries.indexing.index_total
                $blocked = $false
                $sp = $settings.PSObject.Properties[$ix]
                if ($sp -and $sp.Value.settings.PSObject.Properties['index.blocks.write'] -and "$($sp.Value.settings.'index.blocks.write')" -eq 'true') { $blocked = $true }
                if (-not $state.ContainsKey($ix)) { $state[$ix] = @{ total = $total; last_change_ms = $t; closed = $blocked } ; continue }
                $s = $state[$ix]
                if ($total -ne $s.total) { $s.total = $total; $s.last_change_ms = $t }
                if ($s.closed -or $blocked) { $s.closed = $true; continue }
                if ($total -gt 0 -and ($t - $s.last_change_ms) -ge (1000L * $IdleSeconds)) {
                    $rec = [ordered]@{ actor = 'idle-closer'; action = 'close'; index = $ix; t_ms = $t; last_change_ms = $s.last_change_ms; index_total = $total }
                    try {
                        Invoke-RestMethod -Method Put -Uri "$OpenSearch/$ix/_settings" -ContentType 'application/json' -Body '{"index.blocks.write":true}' -TimeoutSec 10 | Out-Null
                        $rec.block_done_ms = Get-NowMs
                        Invoke-RestMethod -Method Post -Uri "$OpenSearch/$ix/_forcemerge?max_num_segments=1" -TimeoutSec 300 | Out-Null
                        $rec.merge_done_ms = Get-NowMs
                        $s.closed = $true
                    } catch { $rec.action = 'close-error'; $rec.error = $_.Exception.Message }
                    Write-Line $rec
                }
            }
        }
        if ($t - $lastBeat -ge 60000) { Write-Line ([ordered]@{ actor = 'idle-closer'; action = 'heartbeat'; t_ms = $t; seen = @($state.Keys) }); $lastBeat = $t }
    } catch {
        Write-Line ([ordered]@{ actor = 'idle-closer'; action = 'error'; t_ms = $t; error = $_.Exception.Message })
    }
}

<#
.SYNOPSIS
  The one external sampler of the episode-seal experiment: every second, for every detailed index, the
  write block, the read-only settings, the indexing counter, the segment count and the store size.

.DESCRIPTION
  The same sampler runs at 1 s in every scenario, and the last write and the block time of every episode come from
  it, so the method and the baselines are timed in the same way.

  Each tick starts on a whole multiple of -IntervalMs of the UTC clock, so ticks do not drift. A tick makes
  three read-only calls (none of them writes or refreshes):
    GET <pattern>/_stats/docs,indexing,segments,store?level=indices   (primaries)
    GET <pattern>/_settings?flat_settings=true                          (index.blocks.*)
    GET _alias/<alias>                                                  (which index the alias writes to)
  and appends one CSV row per index, all rows of a tick in one write. A failed _stats or _settings call writes
  one row of kind 'error' with the message, so a gap in the record is visible as a gap, never as a zero. A failed
  alias call writes no error row: is_write_index is then false in all rows of that tick. A tick that runs
  past the next boundary skips it (column t_ms keeps the real start).

  Columns: t_ms (tick start, epoch ms UTC), t_end_ms (all three answers in), kind (sample | error), index,
  docs_count, docs_deleted, index_total, index_failed, segments, store_bytes, blocks_write,
  blocks_read_only, blocks_read_only_allow_delete, is_write_index, note.

  Runs until -UntilEpochMs or until -StopFile exists. Started by Run-EpisodeSeal.ps1 with Start-Job, but it
  is a plain script and runs on its own too.
#>
param(
    [Parameter(Mandatory = $true)][string]$OpenSearch,
    [Parameter(Mandatory = $true)][string]$OutFile,
    [Parameter(Mandatory = $true)][long]$UntilEpochMs,
    [string]$StopFile = '',
    [int]$IntervalMs = 1000,
    [string]$Pattern = 'provenance-detailed-*',
    [string]$Alias = 'provenance-detailed-write'
)
$ErrorActionPreference = 'Stop'

function Get-NowMs { [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() }
function Get-Prop($obj, [string]$name) {
    if ($null -eq $obj) { return $null }
    $p = $obj.PSObject.Properties[$name]
    if ($p) { return $p.Value }
    return $null
}
function ConvertTo-Flag($v) {
    if ($null -eq $v) { return 'false' }
    if ("$v" -eq 'true' -or $v -eq $true) { return 'true' }
    return 'false'
}
function Format-Cell($v) { if ($null -eq $v) { return '' }; return ("$v" -replace '[,\r\n]', ' ') }

$header = 't_ms,t_end_ms,kind,index,docs_count,docs_deleted,index_total,index_failed,segments,store_bytes,blocks_write,blocks_read_only,blocks_read_only_allow_delete,is_write_index,note'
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
if (-not (Test-Path $OutFile)) { Add-Lines $OutFile @($header) }

$enc = [uri]::EscapeDataString($Pattern) -replace '%2A', '*'
while ($true) {
    $now = Get-NowMs
    if ($now -ge $UntilEpochMs -or ($StopFile -and (Test-Path $StopFile))) { break }
    $next = [long]([math]::Floor($now / $IntervalMs) + 1) * $IntervalMs
    Start-Sleep -Milliseconds ([int]($next - $now))

    $t0 = Get-NowMs
    $rows = New-Object System.Collections.Generic.List[string]
    try {
        $stats = Invoke-RestMethod -Uri "$OpenSearch/$enc/_stats/docs,indexing,segments,store?level=indices&expand_wildcards=open" -TimeoutSec 5
        $settings = Invoke-RestMethod -Uri "$OpenSearch/$enc/_settings?flat_settings=true&expand_wildcards=open" -TimeoutSec 5
        $writeIndex = ''
        try {
            $al = Invoke-RestMethod -Uri "$OpenSearch/_alias/$Alias" -TimeoutSec 5
            foreach ($p in $al.PSObject.Properties) {
                $w = Get-Prop (Get-Prop (Get-Prop $p.Value 'aliases') $Alias) 'is_write_index'
                if ("$w" -eq 'True' -or "$w" -eq 'true') { $writeIndex = $p.Name }
            }
        } catch { $writeIndex = '' }   # no such alias (404) or a failed call: no index is marked, no error row
        $t1 = Get-NowMs
        $indices = Get-Prop $stats 'indices'
        if ($null -ne $indices) {
            foreach ($ip in $indices.PSObject.Properties) {
                $pr = Get-Prop $ip.Value 'primaries'
                $st = Get-Prop (Get-Prop $settings $ip.Name) 'settings'
                $rows.Add(('{0},{1},sample,{2},{3},{4},{5},{6},{7},{8},{9},{10},{11},{12},' -f `
                    $t0, $t1, $ip.Name,
                    (Format-Cell (Get-Prop (Get-Prop $pr 'docs') 'count')),
                    (Format-Cell (Get-Prop (Get-Prop $pr 'docs') 'deleted')),
                    (Format-Cell (Get-Prop (Get-Prop $pr 'indexing') 'index_total')),
                    (Format-Cell (Get-Prop (Get-Prop $pr 'indexing') 'index_failed')),
                    (Format-Cell (Get-Prop (Get-Prop $pr 'segments') 'count')),
                    (Format-Cell (Get-Prop (Get-Prop $pr 'store') 'size_in_bytes')),
                    (ConvertTo-Flag (Get-Prop $st 'index.blocks.write')),
                    (ConvertTo-Flag (Get-Prop $st 'index.blocks.read_only')),
                    (ConvertTo-Flag (Get-Prop $st 'index.blocks.read_only_allow_delete')),
                    $(if ($ip.Name -eq $writeIndex) { 'true' } else { 'false' })))
            }
        }
    } catch {
        $rows.Add(('{0},{1},error,,,,,,,,,,,,{2}' -f $t0, (Get-NowMs), (Format-Cell $_.Exception.Message)))
    }
    if ($rows.Count -gt 0) { Add-Lines $OutFile $rows.ToArray() }
}

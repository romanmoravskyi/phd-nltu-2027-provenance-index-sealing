<#
.SYNOPSIS
  Offline checks of EpisodeSeal.Common.ps1 (no stack, no Docker) and a parse check of every script of the
  episode-seal experiment. Exit code 0 when all pass.

.EXAMPLE
  powershell -NoProfile -File experiments/episode-seal/tests/Test-EpisodeSealCommon.ps1
#>
$ErrorActionPreference = 'Stop'
$dir = Split-Path $PSScriptRoot -Parent
. (Join-Path $dir 'EpisodeSeal.Common.ps1')
$fails = 0; $n = 0
function Check([string]$name, [bool]$ok, $detail = '') {
    $script:n++
    if ($ok) { Write-Host "ok   $name" } else { $script:fails++; Write-Host "FAIL $name $detail" -ForegroundColor Red }
}

# parse check of every script
foreach ($ps in (Get-ChildItem -Path $dir -Filter '*.ps1' -Recurse)) {
    $tokens = $null; $errs = $null
    [System.Management.Automation.Language.Parser]::ParseFile($ps.FullName, [ref]$tokens, [ref]$errs) | Out-Null
    Check "parse $($ps.Name)" ($errs.Count -eq 0) (($errs | ForEach-Object { "$($_.Extent.StartLineNumber): $($_.Message)" }) -join '; ')
}

# the default schedule of Run-EpisodeSeal.ps1
$sched = '0s:SUMMARY,30s:DETAILED,150s:SUMMARY,178s:DETAILED,418s:NONE,485s:DETAILED,665s:SUMMARY'
$e = ConvertFrom-ControlSchedule $sched
Check 'schedule has 7 entries' ($e.Count -eq 7)
Check 'schedule offsets in ms' (($e | ForEach-Object { $_.OffsetMs }) -join ',' -eq '0,30000,150000,178000,418000,485000,665000')
$eps = Get-ScheduleEpisodes $e
Check '3 detailed episodes' ($eps.Count -eq 3)
Check 'episode 1 is 0:30 to 2:30' ($eps[0].StartMs -eq 30000 -and $eps[0].EndMs -eq 150000)
Check 'episode 2 is 2:58 to 6:58' ($eps[1].StartMs -eq 178000 -and $eps[1].EndMs -eq 418000)
Check 'episode 3 is 8:05 to 11:05' ($eps[2].StartMs -eq 485000 -and $eps[2].EndMs -eq 665000)
Check 'detailed episodes are episodeSeq 2, 4, 6' ((($eps | ForEach-Object { $_.K }) -join ',') -eq '2,4,6')
$e0 = Get-ScheduleEpisodes (ConvertFrom-ControlSchedule '0s:DETAILED,60s:SUMMARY,90s:SUMMARY,120s:DETAILED')
Check 'schedule starting DETAILED: episode 0, repeated level adds nothing' ((($e0 | ForEach-Object { "$($_.K):$($_.StartMs):$($_.EndMs)" }) -join ',') -eq '0:0:60000,2:120000:-1')
Check 'units m and ms' (((ConvertFrom-ControlSchedule '1m:NONE,500ms:DETAILED') | ForEach-Object { $_.OffsetMs }) -join ',' -eq '500,60000')
$threw = $false; try { ConvertFrom-ControlSchedule '10x:DETAILED' | Out-Null } catch { $threw = $true }
Check 'malformed entry throws' $threw
$open = Get-ScheduleEpisodes (ConvertFrom-ControlSchedule '0s:DETAILED')
Check 'open episode has EndMs -1' ($open.Count -eq 1 -and $open[0].EndMs -eq -1 -and $open[0].K -eq 0)

# anchor and timeline
Check 'anchor is a minute boundary at least the lead ahead' ((Get-AnchorEpochMs 1700000000000 100000) -eq 1700000100000 -or ((Get-AnchorEpochMs 1700000000000 100000) % 60000 -eq 0))
$a = Get-AnchorEpochMs 1700000005000 100000
Check 'anchor >= now + lead' ($a -ge 1700000105000 -and $a % 60000 -eq 0 -and $a - 1700000105000 -lt 60000)
$tl = Get-RunTimeline 1700000040000 20 13 880 120 413
Check 'load launch 20 s before the anchor' ($tl.load_launch_ms -eq 1700000020000)
Check 'load ends 12:40 after the anchor' ($tl.load_end_plan_ms - 1700000040000 -eq 760000)
Check 'delete at 14:40' ($tl.delete_at_ms - 1700000040000 -eq 880000)
Check 'tail ends at 16:40' ($tl.tail_end_ms - 1700000040000 -eq 1000000)
Check 'kill at 6:53' ($tl.kill_at_ms - 1700000040000 -eq 413000)
Check 'no kill' ((Get-RunTimeline 0 20 13 880 120 -1).kill_at_ms -eq -1)

# scenarios
$m = Get-EpisodeScenario 'method'
Check 'method: seal, method policy, 2500, no failures' ($m.Mode -eq 'seal' -and $m.Policy -eq 'method' -and $m.Rps -eq 2500 -and $m.ExpectedFailures -eq 0 -and $m.KillAtS -eq -1)
$p = Get-EpisodeScenario 'polled'
Check 'polled: off, polled policy' ($p.Mode -eq 'off' -and $p.Policy -eq 'polled' -and $p.Outside -eq '')
$c = Get-EpisodeScenario 'count'
Check 'count: off, no policy, count poller' ($c.Mode -eq 'off' -and $c.Policy -eq '' -and $c.Outside -eq 'count')
$nm = Get-EpisodeScenario 'naming'
Check 'naming: naming, no policy, idle closer' ($nm.Mode -eq 'naming' -and $nm.Policy -eq '' -and $nm.Outside -eq 'idle')
$r = Get-EpisodeScenario 'restart'
Check 'restart: seal, kill at 413, 1 failure' ($r.Mode -eq 'seal' -and $r.KillAtS -eq 413 -and $r.ExpectedFailures -eq 1)
$cr = Get-EpisodeScenario 'crash'
Check 'crash: first detailed episode, 1 failure' ($cr.CrashEpisode -eq 'first' -and $cr.ExpectedFailures -eq 1)
Check 'backlog: 15000' ((Get-EpisodeScenario 'backlog').Rps -eq 15000)
$threw = $false; try { Get-EpisodeScenario 'nope' | Out-Null } catch { $threw = $true }
Check 'unknown scenario throws' $threw

# program arguments
$net = @{ Kafka = 'idxseal-kafka-broker:29092'; OpenSearchHost = 'idxseal-opensearch-node'; OpenSearchPort = 9200 }
$args1 = Get-EpisodeProgramArgs 'R1' $m $net $sched 1700000040000 'file:///data/flink/checkpoints'
Check 'args: job type' ($args1 -match '--job\.type episode-seal ')
Check 'args: mode seal' ($args1 -match '--episode\.mode seal ')
Check 'args: anchor' ($args1 -match '--control\.schedule\.anchor\.epoch\.ms 1700000040000 ')
Check 'args: checkpoints 5000/2000' ($args1 -match '--checkpoint\.interval\.ms 5000 --checkpoint\.min-pause\.ms 2000 --checkpoint\.dir file:///data/flink/checkpoints$')
Check 'args: no crash flag' ($args1 -notmatch 'test\.crash')
$cr2 = Get-EpisodeScenario 'crash'; $cr2.CrashEpisode = '2'
$args2 = Get-EpisodeProgramArgs 'R2' $cr2 $net $sched 1 ''
Check 'args: crash flag' ($args2 -match '--test\.crash\.after\.rollover\.episode 2$')
Check 'args: no checkpoint dir when empty' ($args2 -notmatch 'checkpoint\.dir')
Check 'args: naming mode' ((Get-EpisodeProgramArgs 'R3' $nm $net $sched 1 'x') -match '--episode\.mode naming ')
Check 'args: coordinator off switch' ((Get-EpisodeProgramArgs 'R4' $m $net $sched 1 'x' 5000 2000 $false) -match '--storage\.coordinator\.enabled false ')
$threw = $false; try { Get-EpisodeProgramArgs 'R 5' $m $net $sched 1 'x' | Out-Null } catch { $threw = $true }
Check 'args: whitespace refused' $threw

# chain check
$pat = @('Window(TumblingProcessingTimeWindows(60000)', 'anomaly-detection-result-process-function', 'episode-router', 'tiered-provenance-opensearch-sink: Writer')
$v = @('Source: readings-kafka-source<br/>+- sensor-reading-map-function<br/>',
       'Window(TumblingProcessingTimeWindows(60000), ProcessingTimeTrigger, sensor-reading-anomaly-process-window-function)<br/>+- anomaly-detection-result-process-function<br/>   :- episode-router<br/>   :  +- tiered-provenance-opensearch-sink: Writer<br/>   :- anomaly-alert-kafka-sink: Writer<br/>')
Check 'chain found (plan description of the running job)' ((Find-ChainedVertex $v $pat) -eq $v[1])
$v2 = @('Window(TumblingProcessingTimeWindows(60000), x)<br/>+- anomaly-detection-result-process-function', 'episode-router<br/>+- tiered-provenance-opensearch-sink: Writer')
Check 'broken chain refused' ($null -eq (Find-ChainedVertex $v2 $pat))
$v3 = @('Window(TumblingProcessingTimeWindows(60000))<br/>+- tiered-provenance-opensearch-sink: Writer<br/>+- anomaly-detection-result-process-function<br/>+- episode-router')
Check 'wrong order refused' ($null -eq (Find-ChainedVertex $v3 $pat))

# delete plan
$g = @(
    [pscustomobject]@{ index = 'provenance-detailed-000001'; seq = 1; count = 3000 },
    [pscustomobject]@{ index = 'provenance-detailed-000002'; seq = 2; count = 6000 },
    [pscustomobject]@{ index = 'provenance-detailed-000003'; seq = 3; count = 4500 })
$dp = Get-DeletePlan $g
Check 'delete: episode 1, one whole-index delete' ($dp.Episode -eq 1 -and @($dp.Actions).Count -eq 1 -and $dp.Actions[0].Kind -eq 'delete-index' -and $dp.Actions[0].ForeignDocs -eq 0)
$g2 = @(
    [pscustomobject]@{ index = 'provenance-detailed-000001'; seq = 4; count = 1500 },
    [pscustomobject]@{ index = 'provenance-detailed-000002'; seq = 4; count = 1500 },
    [pscustomobject]@{ index = 'provenance-detailed-000002'; seq = 5; count = 3000 },
    [pscustomobject]@{ index = 'provenance-detailed-000002'; seq = $null; count = 7 })
$dp2 = Get-DeletePlan $g2
Check 'delete: lowest seq is episode 1' ($dp2.Episode -eq 4)
Check 'delete: exclusive index deleted whole' ((@($dp2.Actions | Where-Object { $_.Index -eq 'provenance-detailed-000001' })[0]).Kind -eq 'delete-index')
$mixed = @($dp2.Actions | Where-Object { $_.Index -eq 'provenance-detailed-000002' })[0]
Check 'delete: mixed index by query, foreign counted' ($mixed.Kind -eq 'delete-by-query' -and $mixed.EpisodeDocs -eq 1500 -and $mixed.ForeignDocs -eq 3007)
$dp3 = Get-DeletePlan $g 2
Check 'delete: named episode 2' ($dp3.Episode -eq 2 -and @($dp3.Actions).Count -eq 1 -and $dp3.Actions[0].Index -eq 'provenance-detailed-000002')
Check 'delete: named episode absent' ((Get-DeletePlan $g 9).Episode -eq 9 -and @((Get-DeletePlan $g 9).Actions).Count -eq 0)
Check 'delete: nothing to delete' ($null -eq (Get-DeletePlan @([pscustomobject]@{ index = 'x'; seq = $null; count = 5 })).Episode)

Write-Host "`n$($n - $fails) of $n passed"
if ($fails -gt 0) { exit 1 }
exit 0

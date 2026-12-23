<#
.SYNOPSIS
  Runs a queue of Run-EpisodeSeal.ps1 calls on a single machine, one after another, unattended.

.DESCRIPTION
  The single-machine counterpart of the queue runner of the cloud rig (deploy/multihost/hypercare/hypercare.py,
  run-queue). Both read the same queue file format:

    # comment
    * <arguments every run gets>
    <run id> <arguments of Run-EpisodeSeal.ps1>     (each run says -Reps 1 -FirstRep <k>)

  Runs go in file order. Each call runs Run-EpisodeSeal.ps1 in a fresh Windows PowerShell (or pwsh) process;
  its output goes to <StateDir>/<id>.attempt-<n>.log and its error stream to the same name with .stderr added.
  A run is done when the call exits 0 and its log
  holds "Wrote 1 row(s) -> ..." (the last line of Run-EpisodeSeal.ps1); <StateDir>/<id>.done then records the CSV path, and
  a done run is never run again. A run that ends otherwise (script error, a repetition that did not finish, the
  machine slept) is void and runs once more, up to -MaxAttempts; the queue then moves on. Run-EpisodeSeal.ps1
  exits non-zero exactly when a repetition's manifest status is not "collected" (or it refuses before
  starting), so void here means status not "collected"; a collected run that the analysis finds not valid is
  done (it has its row) and is rerun only by hand. Restarting this script resumes at the first run that is
  neither done nor out of attempts. No log or result file is deleted, but each run removes the containers and
  volumes of the single-machine stack (see Run-EpisodeSeal.ps1).

  -StateDir defaults to <repo>/results/queue-state. To run the same queue a second time from the start, give
  another -StateDir (or remove that folder).

.EXAMPLE
  ./experiments/episode-seal/Invoke-EpisodeSealQueue.ps1 -Queue ./experiments/episode-seal/queue.laptop.txt
.EXAMPLE
  ./experiments/episode-seal/Invoke-EpisodeSealQueue.ps1 -Queue my-queue.txt -DryRun
#>
param(
    [Parameter(Mandatory = $true)][string]$Queue,
    [string]$StateDir = '',
    [int]$MaxAttempts = 2,
    [switch]$DryRun
)
$ErrorActionPreference = 'Stop'
$harness = Join-Path $PSScriptRoot 'Run-EpisodeSeal.ps1'
$RepoRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
if (-not $StateDir) { $StateDir = Join-Path $RepoRoot 'results/queue-state' }
New-Item -ItemType Directory -Force -Path $StateDir | Out-Null

$common = @(); $runs = @(); $errors = @(); $seen = @{}
$n = 0
foreach ($line in (Get-Content -Path $Queue)) {
    $n++
    $s = $line.Trim()
    if (-not $s -or $s.StartsWith('#')) { continue }
    if ($s.StartsWith('*')) { $common += $s.Substring(1).Trim(); continue }
    if ($s -notmatch '^([A-Za-z0-9][A-Za-z0-9._-]{0,63})\s+(.+)$') { $errors += "line ${n}: expected '<id> <arguments>'"; continue }
    $id = $Matches[1]; $a = $Matches[2]
    if ($seen.ContainsKey($id)) { $errors += "line ${n}: duplicate run id $id" }
    $seen[$id] = $true
    $full = (($common -join ' ') + ' ' + $a).Trim()
    if ($full -notmatch '(^|\s)-Reps\s+1(\s|$)') { $errors += "run ${id}: needs -Reps 1" }
    if ($full -notmatch '(^|\s)-FirstRep\s+\d+(\s|$)') { $errors += "run ${id}: needs -FirstRep <k>" }
    $runs += [pscustomobject]@{ Id = $id; Args = $a }
}
if ($errors.Count -gt 0) { $errors | ForEach-Object { Write-Host "ERROR $_" -ForegroundColor Red }; exit 2 }
$commonArgs = ($common -join ' ')   # '*' lines anywhere in the file apply to every run
Write-Host "$($runs.Count) run(s); common arguments: $commonArgs; state in $StateDir"

$exe = if ([Environment]::OSVersion.Platform -eq [PlatformID]::Unix) { 'pwsh' } else { 'powershell' }
foreach ($r in $runs) {
    $done = Join-Path $StateDir "$($r.Id).done"
    if (Test-Path $done) { Write-Host "  $($r.Id): done"; continue }
    $attempt = @(Get-ChildItem -Path $StateDir -Filter "$($r.Id).attempt-*.log" -ErrorAction SilentlyContinue).Count
    while ($attempt -lt $MaxAttempts) {
        $attempt++
        $cmd = "& '$harness' $commonArgs $($r.Args)"
        Write-Host "`n=== $($r.Id) attempt $attempt  $(Get-Date -Format o)`n    $cmd"
        if ($DryRun) { break }
        $log = Join-Path $StateDir "$($r.Id).attempt-$attempt.log"
        $err = "$log.stderr"
        $ps = "`$ErrorActionPreference = 'Stop'; try { $cmd } catch { Write-Host `"QUEUE_HARNESS_ERROR: `$_`"; exit 1 }; exit 0"
        $enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($ps))
        $p = Start-Process -FilePath $exe -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', $enc) `
            -NoNewWindow -PassThru -RedirectStandardOutput $log -RedirectStandardError $err
        $null = $p.Handle
        $p.WaitForExit()
        $wrote = Select-String -Path $log -Pattern 'Wrote (\d+) row\(s\) -> (.+?)\s*$' | Select-Object -Last 1
        if ($p.ExitCode -eq 0 -and $wrote -and [int]$wrote.Matches[0].Groups[1].Value -ge 1) {
            Set-Content -Path $done -Value ([ordered]@{ time = (Get-Date).ToUniversalTime().ToString('o'); attempt = $attempt; csv = $wrote.Matches[0].Groups[2].Value } | ConvertTo-Json)
            Write-Host "  $($r.Id): done ($($wrote.Matches[0].Groups[2].Value))" -ForegroundColor Green
            break
        }
        Write-Warning "$($r.Id) attempt ${attempt}: exit $($p.ExitCode), void (log $log)"
    }
    if (-not (Test-Path $done) -and -not $DryRun) { Write-Warning "$($r.Id): gave up after $attempt attempt(s)" }
}
Write-Host "`nQueue finished $(Get-Date -Format o)"

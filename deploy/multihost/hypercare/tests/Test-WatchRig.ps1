<#
  Offline test of Watch-Rig.ps1, for Windows PowerShell 5.1 and WSL Ubuntu. The "driver" is
  /tmp/hc-watch in WSL (watch-prep.sh); fake-ssh.ps1 / fake-scp.ps1 stand in for ssh and scp. Checks, with
  auto-destroy off (the default): the first run copies and verifies every result file and, the queue being
  finished, says terraform destroy is safe; a later run copies only what is new; a running queue is not done;
  an unreachable driver is reported without an error. The allow-driver-delete path (auto-destroy on) is
  covered by tests/test_hypercare.py.
#>
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
$watch = Join-Path (Split-Path $here) 'Watch-Rig.ps1'
$local = Join-Path $env:TEMP ('hc-watch-test-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
$wslHere = (wsl.exe -d Ubuntu -- wslpath -a ($here -replace '\\', '/')).Trim()
$fails = 0
function Check([string]$name, [bool]$ok) { if ($ok) { Write-Host "PASS $name" } else { Write-Host "FAIL $name" -ForegroundColor Red; $script:fails++ } }
function Watch([string[]]$extra) {
    $p = @{ DriverAddr = 'test-driver'; LocalDir = $local; Once = $true; IdentityFile = ''; SshExe = (Join-Path $here 'fake-ssh.ps1'); ScpExe = (Join-Path $here 'fake-scp.ps1'); RemoteHypercare = "python3 $wslHere/../hypercare.py" }
    return (& $watch @p @extra *>&1 | Out-String)
}
function Prep([string]$arg) { wsl.exe -d Ubuntu -- bash "$wslHere/watch-prep.sh" $arg | Out-Null }

Prep ''
$o1 = Watch @()
Write-Host $o1
Check 'tick 1 prints the status' ($o1 -match 'queue: finished; 2 run\(s\): 2 done')
Check 'tick 1 copies every file' ($o1 -match 'copy: (\d+) of \1 result files verified on the local machine \(\1 new this tick\)')
$csv = @(Get-ChildItem -Recurse -Path (Join-Path $local 'mirror') -Filter 'results-*.csv')
Check 'two result CSVs mirrored under the driver path' ($csv.Count -eq 2 -and $csv[0].FullName -match '\\mirror\\tmp\\hc-watch\\work\\out\\')
Check 'tick 1: queue finished, all copied, auto-destroy off -> says terraform destroy is safe' ($o1 -match 'ALL RESULTS COPIED')
Prep 'addfile'
$o2 = Watch @()
Check 'next run copies only the new file (safe to run twice)' ($o2 -match '\(1 new this tick\)')
$o3 = Watch @()
Check 'third run copies nothing' ($o3 -match '\(0 new this tick\)')
Check 'no delete permission is sent with auto-destroy off' ($o3 -notmatch 'allow-driver-delete')
Prep 'running'
$o4 = Watch @()
Check 'a running queue is not reported as done' ($o4 -notmatch 'ALL RESULTS COPIED')
$env:FAKE_SSH_DOWN = '1'
$o6 = Watch @()
Remove-Item Env:FAKE_SSH_DOWN
Check 'unreachable driver reported, no error' ($o6 -match 'unreachable for 0 min \(ssh exit 255\)')
Remove-Item -Recurse -Force $local
if ($fails) { Write-Host "$fails check(s) FAILED" -ForegroundColor Red; exit 1 } else { Write-Host 'ALL WATCHER CHECKS PASSED'; exit 0 }

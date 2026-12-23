<#
.SYNOPSIS
  Watcher on the local machine for a multi-machine run on Hetzner: every few minutes it checks the driver over SSH, prints the
  run status, copies new result files to the local machine, and, once every result file is copied and verified, tells
  the driver that it may delete itself. Safe to leave running, safe to stop and start again, safe to run twice.

.DESCRIPTION
  The run itself never needs this script: the queue and the auto-destroy live on the driver
  (deploy/multihost/hypercare/hypercare.py, systemd units beside it). If the local machine loses its connection the
  watcher prints "unreachable" and keeps trying; when the connection is back it carries on where it stopped.

  Each tick (one SSH call for status and the list of result files with their SHA-256):
    1. prints the driver's status (hypercare.py status): current run and progress, done and void runs and, with
       auto-destroy on, the minutes before the cluster and the driver are deleted;
    2. copies every result file whose SHA-256 the local machine does not hold yet: the driver packs them into one tar
       (only files inside its RESULT_DIRS), scp brings it down, each file is checked against its SHA-256
       before it goes into the mirror, and the index synced.json records it. A file that changed meanwhile
       (a log of the run in progress) waits for the next tick. No result file is deleted on either side, only
       the temporary list and tar;
    3. (auto-destroy on only) when the queue is finished, the cluster is gone and every listed file is
       verified on the local machine, sends allow-driver-delete with the hash of the verified list. The driver re-checks the hash before it
       deletes itself (after its grace minutes); a file added later voids the permission.
  The mirror keeps the driver's absolute paths under -LocalDir\mirror, for example
  mirror\root\phd-nltu-2027-provenance-index-sealing\results\<campaign>\...

  Auto-destroy is off by default. With it off (the driver's status says so) the watcher stops once the queue
  is finished and every result file is verified on the local machine, and prints that terraform destroy is
  safe. Step 3 applies only when the driver runs with AUTO_DESTROY=1.

.EXAMPLE
  .\deploy\multihost\hypercare\Watch-Rig.ps1 -DriverAddr 203.0.113.10
.EXAMPLE
  .\deploy\multihost\hypercare\Watch-Rig.ps1 -DriverAddr 203.0.113.10 -Once -StatusOnly   # one-shot status
#>
param(
    [Parameter(Mandatory = $true)][string]$DriverAddr,
    [string]$User = 'root',
    [string]$IdentityFile = (Join-Path $HOME '.ssh/id_ed25519'),
    [int]$IntervalMinutes = 5,
    [string]$LocalDir = (Join-Path $HOME 'pav2mh-rig-sync'),
    [switch]$Once,
    [switch]$StatusOnly,
    [switch]$NoAllowDelete,
    [string]$RemoteHypercare = 'python3 /opt/pav2mh-hypercare/hypercare.py',
    [string]$SshExe = 'ssh',
    [string]$ScpExe = 'scp',
    [string]$TarExe = (Join-Path $env:WINDIR 'System32\tar.exe')
)

$ErrorActionPreference = 'Stop'
$target = "$User@$DriverAddr"
$sshOpts = @('-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=4',
             '-o', 'StrictHostKeyChecking=accept-new')
if ($IdentityFile -and (Test-Path $IdentityFile)) { $sshOpts = @('-i', $IdentityFile, '-o', 'IdentitiesOnly=yes') + $sshOpts }
$mirror = Join-Path $LocalDir 'mirror'
$indexPath = Join-Path $LocalDir 'synced.json'
New-Item -ItemType Directory -Force -Path $mirror | Out-Null
$utf8 = New-Object System.Text.UTF8Encoding($false)

# One watcher per -LocalDir: a second one would race on the index.
try { $lock = [System.IO.File]::Open((Join-Path $LocalDir 'watch.lock'), 'OpenOrCreate', 'ReadWrite', 'None') }
catch { Write-Host "another watcher already uses $LocalDir; exiting"; exit 3 }

# Native calls run with ErrorActionPreference Continue and stderr dropped: under Windows PowerShell 5.1 a line
# on ssh's stderr would otherwise become a terminating error when the caller redirects streams. The exit
# code is what counts.
function Invoke-Driver([string]$cmd) {
    $ErrorActionPreference = 'Continue'
    $out = & $SshExe @sshOpts $target $cmd 2>$null
    return @{ ok = ($LASTEXITCODE -eq 0); code = $LASTEXITCODE; out = (@($out) -join "`n") }
}

function Copy-FromDriver([string]$remote, [string]$local) {
    $ErrorActionPreference = 'Continue'
    & $ScpExe @sshOpts -q "${target}:$remote" $local 2>$null
    return ($LASTEXITCODE -eq 0)
}

function Copy-ToDriver([string]$local, [string]$remote) {
    $ErrorActionPreference = 'Continue'
    & $ScpExe @sshOpts -q $local "${target}:$remote" 2>$null
    return ($LASTEXITCODE -eq 0)
}

function Read-Index {
    $h = @{}
    if (Test-Path $indexPath) {
        $o = Get-Content -Raw -LiteralPath $indexPath | ConvertFrom-Json
        foreach ($p in $o.PSObject.Properties) { $h[$p.Name] = $p.Value }
    }
    return $h
}

function Save-Index($h) {
    $tmp = "$indexPath.tmp"
    [System.IO.File]::WriteAllText($tmp, ($h | ConvertTo-Json -Depth 3), $utf8)
    Move-Item -Force -LiteralPath $tmp -Destination $indexPath
}

function Get-LocalPath([string]$remotePath, [string]$base) {
    return Join-Path $base ($remotePath.TrimStart('/') -replace '/', '\')
}

function Get-Sha([string]$path) { return (Get-FileHash -Algorithm SHA256 -LiteralPath $path).Hash.ToLowerInvariant() }

# Copies what is missing, verifies each file by SHA-256. Returns @{ total; verified; fetched; pending }.
function Sync-Results($manifest) {
    $index = Read-Index
    $files = @($manifest.files)
    $want = @($files | Where-Object { $index[$_.path] -ne $_.sha256 -or -not (Test-Path -LiteralPath (Get-LocalPath $_.path $mirror)) })
    $fetched = 0
    if ($want.Count -gt 0) {
        $name = 'pav2mh-sync-' + [guid]::NewGuid().ToString('N').Substring(0, 12)
        $work = Join-Path $LocalDir 'incoming'
        $stage = Join-Path $work $name
        New-Item -ItemType Directory -Force -Path $stage | Out-Null
        $listLocal = Join-Path $work "$name.list"
        $tarLocal = Join-Path $work "$name.tar"
        [System.IO.File]::WriteAllText($listLocal, ((@($want | ForEach-Object { $_.path }) -join "`n") + "`n"), $utf8)
        try {
            if (-not (Copy-ToDriver $listLocal "/tmp/$name.list")) { throw 'scp of the file list failed' }
            $r = Invoke-Driver "$RemoteHypercare pack /tmp/$name.list /tmp/$name.tar; rc=`$?; rm -f /tmp/$name.list; exit `$rc"
            if (-not $r.ok) { throw "pack failed: $($r.out)" }
            $got = Copy-FromDriver "/tmp/$name.tar" $tarLocal
            Invoke-Driver "rm -f /tmp/$name.tar" | Out-Null
            if (-not $got) { throw 'scp of the tar failed' }
            & $TarExe -xf $tarLocal -C $stage
            if ($LASTEXITCODE -ne 0) { throw "tar -x failed ($LASTEXITCODE)" }
            foreach ($f in $want) {
                $staged = Get-LocalPath $f.path $stage
                if (-not (Test-Path -LiteralPath $staged)) { continue }
                if ((Get-Sha $staged) -ne $f.sha256) { continue }   # changed since the list: next tick
                $dest = Get-LocalPath $f.path $mirror
                New-Item -ItemType Directory -Force -Path (Split-Path $dest) | Out-Null
                Move-Item -Force -LiteralPath $staged -Destination $dest
                $index[$f.path] = $f.sha256
                $fetched++
            }
            Save-Index $index
        }
        catch { Write-Host "  copy: $_" -ForegroundColor Yellow }
        finally {
            Remove-Item -Recurse -Force -LiteralPath $stage -ErrorAction SilentlyContinue
            Remove-Item -Force -LiteralPath $listLocal, $tarLocal -ErrorAction SilentlyContinue
        }
    }
    $verified = @($files | Where-Object { $index[$_.path] -eq $_.sha256 -and (Test-Path -LiteralPath (Get-LocalPath $_.path $mirror)) }).Count
    return @{ total = $files.Count; verified = $verified; fetched = $fetched; pending = $files.Count - $verified }
}

$downSince = $null
while ($true) {
    $stamp = (Get-Date).ToString('yyyy-MM-dd HH:mm')
    $r = Invoke-Driver "$RemoteHypercare watch-info"
    $info = $null
    if ($r.ok) { try { $info = $r.out | ConvertFrom-Json } catch { $info = $null } }
    if (-not $info) {
        if (-not $downSince) { $downSince = Get-Date }
        $downMin = ((Get-Date) - $downSince).TotalMinutes
        Write-Host "[$stamp] driver $DriverAddr unreachable for $([int]$downMin) min (ssh exit $($r.code)); the run does not need the local machine" -ForegroundColor Yellow
    }
    else {
        $downSince = $null
        $s = $info.status
        Write-Host "[$stamp] driver $DriverAddr reachable" -ForegroundColor Green
        Write-Host (($s.text -split "`n" | ForEach-Object { "  $_" }) -join "`n")
        if (-not $StatusOnly) {
            $sync = Sync-Results $info.manifest
            Write-Host "  copy: $($sync.verified) of $($sync.total) result files verified on the local machine ($($sync.fetched) new this tick) -> $mirror"
            $queueDone = ($null -ne $s.queue_finished) -and -not $s.queue_active
            if (-not $s.auto_destroy -and $queueDone -and $sync.pending -eq 0 -and $sync.total -gt 0) {
                Write-Host '  ALL RESULTS COPIED and verified; the queue is finished: safe to run terraform destroy. Watcher done.' -ForegroundColor Green
                break
            }
            $finished = $queueDone -and ($null -ne $s.cluster_destroyed)
            if ($s.auto_destroy -and $finished -and $sync.pending -eq 0 -and $sync.total -gt 0) {
                if ($s.driver_delete_allowed -and $s.driver_delete_allowed.hash -eq $info.manifest.hash) {
                    Write-Host '  all results are on the local machine and the driver may delete itself; watcher done.' -ForegroundColor Green
                    break
                }
                if ($NoAllowDelete) {
                    Write-Host '  all results verified; -NoAllowDelete: the driver stays until its hard deadline or terraform destroy'
                }
                else {
                    $a = Invoke-Driver "$RemoteHypercare allow-driver-delete $($info.manifest.hash)"
                    Write-Host "  allow-driver-delete: $($a.out)"
                }
            }
        }
    }
    if ($Once) { break }
    Start-Sleep -Seconds ($IntervalMinutes * 60)
}
$lock.Close()

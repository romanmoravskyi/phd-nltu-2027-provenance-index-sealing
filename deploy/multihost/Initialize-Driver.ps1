<#
.SYNOPSIS
  Put this repository and the exact job jar on the cloud driver machine, over SSH, from the local machine.

.DESCRIPTION
  Run it on the local machine after `terraform apply` and before the first harness run.

    1. Send this repository at its current commit: `git bundle create` of HEAD, scp, then a clone, or a
       fast-forward if the clone is already there, at /root/phd-nltu-2027-provenance-index-sealing on the
       driver. The driver needs no access to GitHub, and the harness finds a real git commit there, which it
       writes into every manifest (harness_commit). Uncommitted changes are not part of a commit, so the
       script stops when there are any; with -AllowDirty it goes on and sends HEAD without them.
    2. `scp` the job jar built on the local machine (it is not rebuilt on the driver) to
       src/jobs/episode-seal-job/target/episode-seal-job-2.0.0.jar of that clone, then compare its SHA-256 on
       both ends and stop on a mismatch. The harness records the same hash in every manifest (jar_sha256).
    3. Build the driver image there (compose.driver.yml), so the harness can run in it.
    4. Hypercare pre-flight (deploy/multihost/hypercare/): record the jar's SHA-256 on the driver, upload
       -Queue (if given) and check it, run `hypercare preflight --warm` (repository, jar hash, image, Docker
       over SSH on every rig machine, a .NET build that fills the NuGet cache), and with -Start enable the
       queue unit. Everything that needs the local machine is done by then: the queue runs as a systemd unit
       on the driver and survives SSH drops and reboots. Follow it with
       deploy/multihost/hypercare/Watch-Rig.ps1, or `hypercare status` on the driver.

  Needs: git, ssh and scp on the local machine, a full clone of this repository (not a shallow one), and root
  SSH access to the driver with the key Terraform attached. SSH runs without prompts, so a key with a
  passphrase must be loaded into ssh-agent first. The remote commands (except one short sha256sum) go as one
  base64 token, so no quoting passes through Windows PowerShell 5.1.

.EXAMPLE
  ./deploy/multihost/Initialize-Driver.ps1 -DriverAddr 203.0.113.10
.EXAMPLE
  ./deploy/multihost/Initialize-Driver.ps1 -DriverAddr 203.0.113.10 -Queue ./my-queue.txt -Start
#>
param(
    [Parameter(Mandatory = $true)][string]$DriverAddr,
    [string]$User = 'root',
    # Jar on the local machine; default: the job jar built in this checkout.
    [string]$Jar = '',
    # Send HEAD even when the local tree has uncommitted changes (the changes themselves are not sent).
    [switch]$AllowDirty,
    [switch]$SkipImageBuild,
    # Private key that belongs to the SSH key Terraform attached to the servers (variable ssh_key_name).
    [string]$IdentityFile = (Join-Path $HOME '.ssh/id_ed25519'),
    # Queue file to upload (format: hypercare/queue.example.txt), and whether to start the queue after a
    # passing preflight. -SkipPreflight is only for an interactive session.
    [string]$Queue = '',
    [switch]$Start,
    [switch]$SkipPreflight,
    # Lines KEY=VALUE for /var/lib/pav2mh-hypercare/overrides.env on the driver (each replaces that key's
    # earlier line), e.g. MAX_ATTEMPTS=1. The keys are listed in DEFAULTS of hypercare/hypercare.py.
    [string[]]$HypercareOverride = @()
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'MultiHost.Common.ps1')

$RepoRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
$jarRel = 'src/jobs/episode-seal-job/target/episode-seal-job-2.0.0.jar'
if (-not $Jar) { $Jar = Join-Path $RepoRoot $jarRel }
if (-not (Test-Path $Jar)) { throw "jar not found: $Jar" }
if (-not (Test-Path $IdentityFile)) { throw "identity file not found: $IdentityFile (give -IdentityFile)" }
$localSha = (Get-FileHash -Algorithm SHA256 -Path $Jar).Hash.ToLowerInvariant()
$target = "$User@$DriverAddr"
$remoteRoot = '/root/phd-nltu-2027-provenance-index-sealing'
$driverJar = "$remoteRoot/$jarRel"
$sshBase = @('-i', $IdentityFile, '-o', 'IdentitiesOnly=yes', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=accept-new')

function Invoke-Remote([string]$bash) {
    $b64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($bash -replace "`r", '')))
    & ssh @sshBase $target "echo $b64 | base64 -d | bash"
    if ($LASTEXITCODE -ne 0) { throw "remote step failed ($LASTEXITCODE) on $target" }
}

# --- 1. The repository ------------------------------------------------------------------------------------
$commit = "$(& git -C $RepoRoot rev-parse HEAD)".Trim()
if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-f]{40}$') { throw "$RepoRoot is not a git clone with a commit: the driver needs a commit to check out" }
if ("$(& git -C $RepoRoot rev-parse --is-shallow-repository)".Trim() -eq 'true') { throw 'this is a shallow clone, which a git bundle cannot carry: run git fetch --unshallow first' }
$dirty = @(& git -C $RepoRoot status --porcelain)
if ($LASTEXITCODE -ne 0) { throw "git status failed ($LASTEXITCODE)" }
if ($dirty.Count -gt 0) {
    if (-not $AllowDirty) { throw "uncommitted changes in ${RepoRoot}: $($dirty -join '; '). Commit them, or use -AllowDirty to send HEAD without them" }
    Write-Warning "uncommitted changes are NOT sent (-AllowDirty): the driver gets commit $commit only"
}

Write-Step "Send commit $($commit.Substring(0, 12)) of this repository to $target"
$bundle = Join-Path ([IO.Path]::GetTempPath()) "provenance-index-sealing-$commit.bundle"
$remoteBundle = "/tmp/provenance-index-sealing-$commit.bundle"
try {
    & git -C $RepoRoot bundle create -q $bundle HEAD
    if ($LASTEXITCODE -ne 0) { throw "git bundle create failed ($LASTEXITCODE)" }
    & scp -q @sshBase $bundle "${target}:$remoteBundle"
    if ($LASTEXITCODE -ne 0) { throw "scp of the bundle failed ($LASTEXITCODE)" }
} finally { Remove-Item -Force -LiteralPath $bundle -ErrorAction SilentlyContinue }
$checkout = @"
set -euo pipefail
repo=$remoteRoot
bundle=$remoteBundle
want=$commit
trap 'rm -f "`$bundle"' EXIT
[ -d "`$repo/.git" ] || git init -q "`$repo"
git -C "`$repo" fetch -q "`$bundle" HEAD
if git -C "`$repo" rev-parse -q --verify HEAD >/dev/null; then
  git -C "`$repo" merge -q --ff-only "`$want"
else
  git -C "`$repo" checkout -q -B main "`$want"
fi
have=`$(git -C "`$repo" rev-parse HEAD)
if [ "`$have" != "`$want" ]; then
  echo "`$repo is at `$have, which is newer than `$want: move it by hand (git checkout) or delete it" >&2
  exit 3
fi
echo "`$repo `$have"
mkdir -p "`$(dirname "$driverJar")"
"@
Invoke-Remote $checkout

# --- 2. The jar -------------------------------------------------------------------------------------------
Write-Step 'Copy the jar and compare SHA-256'
& scp -q @sshBase $Jar "${target}:$driverJar"
if ($LASTEXITCODE -ne 0) { throw "scp failed ($LASTEXITCODE)" }
$remoteSha = (& ssh @sshBase $target "sha256sum $driverJar").Split(' ')[0].Trim()
Write-Host "  local:  $localSha"
Write-Host "  driver: $remoteSha"
if ($remoteSha -ne $localSha) { throw 'jar SHA-256 differs between the local machine and the driver' }

# --- 3. The driver image ----------------------------------------------------------------------------------
if (-not $SkipImageBuild) {
    Write-Step 'Build the driver image on the driver'
    Invoke-Remote "set -e; cd $remoteRoot/deploy/multihost; docker compose -f compose.driver.yml build -q; docker image ls pav2mh-driver:local --format '{{.Repository}}:{{.Tag}} {{.Size}}'"
}

# --- 4. Hypercare -----------------------------------------------------------------------------------------
Write-Step 'Hypercare pre-flight'
$hc = '/usr/local/bin/hypercare'
Invoke-Remote "set -e; test -x $hc || { echo 'hypercare is not installed (cloud-init of deploy/multihost/hetzner installs it)' >&2; exit 4; }; mkdir -p /var/lib/pav2mh-hypercare; echo $localSha > /var/lib/pav2mh-hypercare/jar-sha256"
if ($HypercareOverride.Count -gt 0) {
    $ov = '/var/lib/pav2mh-hypercare/overrides.env'
    $lines = foreach ($kv in $HypercareOverride) {
        if ($kv -notmatch '^([A-Z_]+)=(.+)$') { throw "-HypercareOverride needs KEY=VALUE, got '$kv'" }
        "touch $ov; grep -v '^$($Matches[1])=' $ov > $ov.tmp || true; echo '$kv' >> $ov.tmp; mv $ov.tmp $ov"
    }
    Invoke-Remote ("set -e`n" + ($lines -join "`n") + "`ncat $ov")
}
if ($Queue) {
    if (-not (Test-Path $Queue)) { throw "queue file not found: $Queue" }
    & scp -q @sshBase $Queue "${target}:/var/lib/pav2mh-hypercare/queue.txt"
    if ($LASTEXITCODE -ne 0) { throw "scp of the queue failed ($LASTEXITCODE)" }
    Invoke-Remote "$hc check-queue"
}
if (-not $SkipPreflight) { Invoke-Remote "$hc preflight --warm" }
if ($Start) {
    if (-not $Queue) { throw '-Start needs -Queue' }
    Invoke-Remote "$hc start --skip-preflight"
    Write-Host "`nQueue started on the driver; the local machine is no longer needed. Watch and copy results:"
    Write-Host "  .\deploy\multihost\hypercare\Watch-Rig.ps1 -DriverAddr $DriverAddr"
}

Write-Host "`nDriver ready. Commit $commit, jar $driverJar sha256 $localSha"
Write-Host "Run the harness there: ssh $target, cd $remoteRoot/deploy/multihost,"
Write-Host "  docker compose -f compose.driver.yml run --rm driver -File experiments/episode-seal/Run-EpisodeSeal.ps1 -Rig multihost ..."

<#
.SYNOPSIS
  Copy the API token of the active hcloud CLI context into $env:HCLOUD_TOKEN of the current shell, for
  Terraform's hcloud provider. Dot-source it:  . .\Set-HcloudToken.ps1

.DESCRIPTION
  The token stays where it is (the hcloud CLI's own cli.toml) and in this shell's
  environment; it is never printed and never written to a file. If HCLOUD_TOKEN is already set, nothing
  changes. cli.toml location: $env:HCLOUD_CONFIG, else %APPDATA%\hcloud\cli.toml (Windows) or
  ~/.config/hcloud/cli.toml.
#>
if ($env:HCLOUD_TOKEN) { Write-Host 'HCLOUD_TOKEN already set; left as is.'; return }

$cfg = $env:HCLOUD_CONFIG
if (-not $cfg) {
    $cfg = if ($env:APPDATA) { Join-Path $env:APPDATA 'hcloud\cli.toml' } else { Join-Path $HOME '.config/hcloud/cli.toml' }
}
if (-not (Test-Path $cfg)) { throw "hcloud CLI config not found at $cfg; set HCLOUD_TOKEN yourself" }

$text = Get-Content -Raw -LiteralPath $cfg
$active = [regex]::Match($text, '(?m)^\s*active_context\s*=\s*"([^"]+)"').Groups[1].Value
if (-not $active) { throw "no active_context in $cfg" }

# Contexts are [[contexts]] blocks with name = "..." and token = "...".
$token = $null
foreach ($block in ($text -split '(?m)^\s*\[\[contexts\]\]\s*$')) {
    if ([regex]::IsMatch($block, '(?m)^\s*name\s*=\s*"' + [regex]::Escape($active) + '"\s*$')) {
        $token = [regex]::Match($block, '(?m)^\s*token\s*=\s*"([^"]+)"').Groups[1].Value
    }
}
if (-not $token) { throw "context '$active' has no token in $cfg" }
$env:HCLOUD_TOKEN = $token
Write-Host "HCLOUD_TOKEN set from hcloud context '$active' (this shell only)."

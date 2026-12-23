# Test stand-in for scp: copies between Windows and WSL Ubuntu's file system.
$src = $args[-2]; $dst = $args[-1]
$root = '\\wsl.localhost\Ubuntu'
if ($src -match '^[^@]+@[^:]+:(.+)$') { Copy-Item -Force -LiteralPath ($root + ($Matches[1] -replace '/', '\')) -Destination $dst }
elseif ($dst -match '^[^@]+@[^:]+:(.+)$') { Copy-Item -Force -LiteralPath $src -Destination ($root + ($Matches[1] -replace '/', '\')) }
else { exit 1 }
exit 0

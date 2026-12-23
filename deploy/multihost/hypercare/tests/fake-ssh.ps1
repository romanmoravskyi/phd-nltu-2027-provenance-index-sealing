# Test stand-in for ssh: runs the remote command in WSL Ubuntu with the test config.
# FAKE_SSH_DOWN=1 makes it behave like an unreachable host (exit 255).
if ($env:FAKE_SSH_DOWN -eq '1') { exit 255 }
$cmd = $args[-1]
wsl.exe -d Ubuntu -- bash -c "export HC_CONFIG=/tmp/hc-watch/hc.env FAKE_DIR=/tmp/hc-watch/fake; $cmd"
exit $LASTEXITCODE

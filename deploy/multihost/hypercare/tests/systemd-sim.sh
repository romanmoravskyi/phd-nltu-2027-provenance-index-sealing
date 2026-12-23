#!/usr/bin/env bash
# systemd simulation of the hypercare units. Linux with a user systemd (WSL Ubuntu
# with systemd on works); no root, no Docker, no Hetzner. Installs copies of the three units as user units
# that point at a temporary state dir, a fake docker and a fake Hetzner API, then checks:
#   1. the queue runs as a service, detached from this shell;
#   2. a crash (SIGKILL of the whole unit, as in a reboot) mid-run: systemd restarts the runner, the cut-off
#      run is marked void-cutoff and runs again, the queue resumes;
#   3. at queue end the queue runner deletes the 4 cluster machines (never the driver); the guard timer would do
#      it at its next tick if that failed;
#   4. set-ttl --driver-min 0 ("fire early"): the next timer tick deletes the driver.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; HC="$HERE/../hypercare.py"
T="$(mktemp -d /tmp/hc-sim-XXXX)"; U="$HOME/.config/systemd/user"; PORT=18765
mkdir -p "$T"/{state,fake,work} "$U"
cp "$HERE/test_hypercare.py" "$T/fake/"
python3 -c "import sys; sys.path.insert(0,'$HERE'); import test_hypercare as t; open('$T/fake/docker','w').write(t.FAKE_DOCKER)"
chmod +x "$T/fake/docker"
printf '#!/bin/sh\nexec systemctl --user "$@"\n' > "$T/fake/systemctl"; chmod +x "$T/fake/systemctl"
echo fake-token-for-tests > "$T/token"; date +%s > "$T/state/t0"
echo '{"-FirstRep 2": ["hang", "ok"]}' > "$T/fake/plan.json"
cat > "$T/state/queue.txt" <<Q
* -ServiceAddr 10.0.0.2 -WorkerAddrs 10.0.0.3 -OutDir /work/out
r1 -Scenario method -Minutes 1 -Reps 1 -FirstRep 1
r2 -Scenario method -Minutes 1 -Reps 1 -FirstRep 2
r3 -Scenario method -Minutes 1 -Reps 1 -FirstRep 3
Q
cat > "$T/hc.env" <<C
STATE_DIR=$T/state
TOKEN_FILE=$T/token
HCLOUD_API=http://127.0.0.1:$PORT/v1
METADATA_URL=http://127.0.0.1:9/none
DRIVER_SERVER_ID=105
DOCKER_BIN=$T/fake/docker
SYSTEMCTL=$T/fake/systemctl
WORK_ROOT=$T/work
RUN_OVERHEAD_MIN=1
AUTO_DESTROY=1
C
python3 "$HERE/fake_hetzner_server.py" $PORT "$T/calls.json" & API=$!
trap 'kill $API 2>/dev/null; systemctl --user stop pav2mh-queue.service pav2mh-guard.timer 2>/dev/null; systemctl --user disable pav2mh-queue.service pav2mh-guard.timer 2>/dev/null; rm -rf "$U"/pav2mh-*; systemctl --user daemon-reload' EXIT
for u in pav2mh-guard.service pav2mh-guard.timer pav2mh-queue.service; do
  sed -e "s#/usr/bin/python3 /opt/pav2mh-hypercare/hypercare.py#/usr/bin/python3 $HC#" \
      -e 's#^Requires=docker.service##' -e 's#^RestartSec=30#RestartSec=3#' -e 's#WantedBy=multi-user.target#WantedBy=default.target#' \
      "$HERE/../$u" > "$U/$u"
done
mkdir -p "$U/pav2mh-queue.service.d" "$U/pav2mh-guard.service.d"
for d in pav2mh-queue.service.d pav2mh-guard.service.d; do
  printf '[Service]\nEnvironment=HC_CONFIG=%s FAKE_DIR=%s FAKE_WORK=%s FAKE_RUN_SEC=4\n' "$T/hc.env" "$T/fake" "$T/work" > "$U/$d/sim.conf"
done
systemctl --user daemon-reload
export HC_CONFIG="$T/hc.env"
hc() { python3 "$HC" "$@"; }
st() { python3 -c "import json;print([a['outcome'] for a in json.load(open('$T/state/runs/$1/state.json'))['attempts']])"; }
wait_for() { for i in $(seq 1 "$2"); do eval "$1" && return 0; sleep 1; done; echo "TIMEOUT: $1"; return 1; }

echo '--- 1. start the guard timer and the queue as units'
systemctl --user enable --now pav2mh-guard.timer
hc start --skip-preflight
wait_for "[ -f $T/fake/harness.pid ] && grep -q running $T/state/runs/r2/state.json 2>/dev/null" 60
echo "r1: $(st r1)   r2: $(st r2) (hanging, as if the harness were mid-run)"
hc status | sed -n '1,12p'
echo '--- 2. crash: SIGKILL every process of the unit'
systemctl --user kill -s KILL pav2mh-queue.service
wait_for "grep -q void-cutoff $T/state/runs/r2/state.json 2>/dev/null" 60
wait_for "[ -f $T/state/queue-finished.json ]" 90
echo "after restart  r1: $(st r1)  r2: $(st r2)  r3: $(st r3)"
echo "NRestarts=$(systemctl --user show -p NRestarts --value pav2mh-queue.service)"
echo '--- 3. queue end -> cluster teardown'
wait_for "[ -f $T/state/cluster-destroyed.json ]" 150
python3 -c "import json;c=json.load(open('$T/calls.json'));print('DELETEs:',[x[1] for x in c if x[0]=='DELETE'])"
echo '--- 4. fire the driver deadline early; wait for a timer tick'
hc set-ttl --driver-min 0
wait_for "python3 -c \"import json,sys;sys.exit(0 if any(x[0]=='DELETE' and x[1].endswith('/105') for x in json.load(open('$T/calls.json'))) else 1)\"" 150
python3 -c "import json;c=json.load(open('$T/calls.json'));print('DELETEs:',[x[1] for x in c if x[0]=='DELETE'])"
hc status
echo '--- guard events'; cat "$T/state/guard/events.log"
echo SIM-PASSED

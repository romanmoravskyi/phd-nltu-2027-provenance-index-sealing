#!/usr/bin/env bash
# Driver side of Test-WatchRig.ps1: builds a finished two-run queue in /tmp/hc-watch with
# the fake docker and systemctl of test_hypercare.py (no Hetzner, no Docker), so the watcher has a
# "driver" to read and copy from. "addfile" adds a result file; "running" makes the queue unit look active.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; T=/tmp/hc-watch
if [ "${1:-}" = running ]; then touch $T/fake/active-pav2mh-queue.service; exit 0; fi
if [ "${1:-}" = addfile ]; then echo late > $T/work/out/late.txt; exit 0; fi
rm -rf $T; mkdir -p $T/{state,fake,work/out}
python3 -c "import sys; sys.path.insert(0,'$HERE'); import test_hypercare as t; open('$T/fake/docker','w').write(t.FAKE_DOCKER); open('$T/fake/systemctl','w').write(t.FAKE_SYSTEMCTL)"
chmod +x $T/fake/docker $T/fake/systemctl
echo '{}' > $T/fake/plan.json; date +%s > $T/state/t0
printf '* -ServiceAddr 10.0.0.2 -WorkerAddrs 10.0.0.3 -OutDir /work/out\nr1 -Scenario method -Minutes 1 -Reps 1 -FirstRep 1\nr2 -Scenario method -Minutes 1 -Reps 1 -FirstRep 2\n' > $T/state/queue.txt
cat > $T/hc.env <<C
STATE_DIR=$T/state
TOKEN_FILE=$T/no-token
DOCKER_BIN=$T/fake/docker
SYSTEMCTL=$T/fake/systemctl
WORK_ROOT=$T/work
RESULT_DIRS=$T/state:$T/work/out
TEARDOWN_ON_QUEUE_END=0
C
HC_CONFIG=$T/hc.env FAKE_DIR=$T/fake FAKE_WORK=$T/work python3 "$HERE/../hypercare.py" run-queue

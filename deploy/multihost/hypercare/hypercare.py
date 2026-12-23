#!/usr/bin/env python3
"""pav2mh hypercare: the driver-side layer that keeps a multi-machine run going without the local machine.

Runs on the cloud driver machine (Ubuntu 24.04, python3 standard library only). Cloud-init installs it at
/opt/pav2mh-hypercare/hypercare.py (deploy/multihost/hetzner/cloud-init.yaml.tftpl) with the queue unit
pav2mh-queue.service. The guard units (pav2mh-guard.timer / .service) are in this folder too, not installed.

Auto-destroy is off by default (AUTO_DESTROY=0). Then the guard does nothing, the queue tears nothing down at
its end and starts runs whatever the time, no token is needed, and the rig is destroyed by hand
(terraform destroy). AUTO_DESTROY=1 plus a token and the guard timer switch it on; that part was tested
offline only, never on real machines.

Subcommands:
  guard               one tick of the auto-destroy guard (the timer runs it every minute):
                        * cluster machines deleted at T + CLUSTER_TTL_MIN (default 220), or as soon as the
                          run queue is finished (TEARDOWN_ON_QUEUE_END=1); the driver is kept, so the
                          results survive;
                        * the driver deletes itself at T + DRIVER_TTL_MIN (default 1440, the hard backstop),
                          or earlier once the watcher on the local machine has confirmed a verified copy
                          of the results (allow-driver-delete) and DRIVER_DELETE_GRACE_MIN has passed.
                      T is the driver's first boot (STATE_DIR/t0, written by cloud-init).
  run-queue           the queue runner (pav2mh-queue.service): runs every queue entry as one harness call
                      in the driver container, one at a time, resumes after a crash or reboot.
  status [--json]     one-shot status: current run and progress, done / void runs; with auto-destroy on, also
                      the minutes to destroy.
  check-queue [FILE]  parse and validate a queue file (default STATE_DIR/queue.txt).
  preflight [--warm]  checks after which the local machine is not needed any more (repository, jar SHA-256,
                      driver image, Docker on every rig machine, queue file; with auto-destroy on, also guard,
                      token, and whether the queue fits the time left).
  start               preflight, then enable and start the queue service.
  set-ttl             change CLUSTER_TTL_MIN / DRIVER_TTL_MIN (minutes from T; kept in STATE_DIR/overrides.env).
  destroy-cluster --yes   delete the cluster machines now (the guard's own path; for the "fire early" check).
  manifest [--json]   SHA-256 of every result file (RESULT_DIRS, files git does not track).
  allow-driver-delete HASH   the local machine holds a verified copy of the manifest with this hash.
  pack LIST OUT       tar the result files named in LIST (only files inside RESULT_DIRS) for the watcher.
  watch-info          status and manifest in one JSON document (Watch-Rig.ps1 reads this).

Queue file: one run per line, "<id> <harness arguments>"; lines starting with "*" hold arguments common to
every run (rig addresses, machine labels, -Campaign or -OutDir ...); "#" starts a comment.
Every run must say -Reps 1 and -FirstRep <k>. Example: queue.example.txt beside this file.

Void rule: a run is done when its harness call exits with 0 and has written its CSV row. Any other end (driver
crash or reboot, the harness throwing, a repetition that did not finish, the queue stopped) makes it void. Its
partial output and log are kept, and it runs again once, under the same rules; both attempts are reported. A
second void attempt is not run again by the queue (status "gave-up"); you decide.

Configuration: defaults below < /etc/pav2mh-hypercare/hypercare.env (HC_CONFIG) < STATE_DIR/overrides.env <
environment variables HC_<KEY> (tests). The Hetzner API token is read from TOKEN_FILE and never printed.
"""
import argparse
import csv
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request

DEFAULTS = {
    'AUTO_DESTROY': '0',
    # Private addresses of the cluster machines, for the preflight's Docker-over-SSH check when auto-destroy is off
    # and the API is not asked for them (deploy/multihost/hetzner/main.tf, local.ip).
    'RIG_HOSTS': '10.0.0.2 10.0.0.3 10.0.0.4 10.0.0.5',
    'STATE_DIR': '/var/lib/pav2mh-hypercare',
    'TOKEN_FILE': '/etc/pav2mh-hypercare/hcloud-token',
    'CLUSTER_TTL_MIN': '220',
    'DRIVER_TTL_MIN': '1440',
    'TEARDOWN_ON_QUEUE_END': '1',
    'DRIVER_DELETE_GRACE_MIN': '10',
    # Both labels are set on every rig machine by deploy/multihost/hetzner/main.tf (local.labels).
    'RIG_LABEL': 'rig=pav2mh',
    'PROJECT_LABEL': 'project=provenance-index-sealing',
    'HCLOUD_API': 'https://api.hetzner.cloud/v1',
    'METADATA_URL': 'http://169.254.169.254/hetzner/v1/metadata/instance-id',
    'DRIVER_SERVER_ID': '',
    'MAX_ATTEMPTS': '2',
    'RUN_OVERHEAD_MIN': '8',
    'STOP_GRACE_SEC': '60',
    'WORK_ROOT': '/root/phd-nltu-2027-provenance-index-sealing',
    'CONTAINER_WORK_ROOT': '/work',
    'COMPOSE_FILE': '{WORK_ROOT}/deploy/multihost/compose.driver.yml',
    'HARNESS': '{CONTAINER_WORK_ROOT}/experiments/episode-seal/Run-EpisodeSeal.ps1',
    'JAR': '{WORK_ROOT}/src/jobs/episode-seal-job/target/episode-seal-job-2.0.0.jar',
    'DRIVER_IMAGE': 'pav2mh-driver:local',
    'HARNESS_CONTAINER': 'pav2mh-harness',
    'DOCKER_BIN': 'docker',
    'SSH_BIN': 'ssh',
    'SYSTEMCTL': 'systemctl',
    'QUEUE_UNIT': 'pav2mh-queue.service',
    'GUARD_TIMER': 'pav2mh-guard.timer',
    'RESULT_DIRS': '{STATE_DIR}:{WORK_ROOT}/results',
}

EXIT_CONFIG = 2      # bad queue or config: systemd must not restart (RestartPreventExitStatus=2)
EXIT_LOCKED = 3
EXIT_REFUSED = 4

STEP_RE = re.compile(r'^=== (.+) ===\s*$')
WROTE_RE = re.compile(r'Wrote (\d+) row\(s\) -> (.+?)\s*$')
RUN_LINE_RE = re.compile(r'^([A-Za-z0-9][A-Za-z0-9._-]{0,63})\s+(.+)$')
PARAM_RE = re.compile(r'(?:(?<=\s)|^)-([A-Za-z][A-Za-z0-9]*)\b')


# ---------------------------------------------------------------- config and small helpers

def _read_env_file(path):
    out = {}
    try:
        with open(path, encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#') or '=' not in line:
                    continue
                k, v = line.split('=', 1)
                out[k.strip()] = v.strip().strip('"').strip("'")
    except FileNotFoundError:
        pass
    return out


def load_config():
    raw = dict(DEFAULTS)
    raw.update(_read_env_file(os.environ.get('HC_CONFIG', '/etc/pav2mh-hypercare/hypercare.env')))
    for k in list(DEFAULTS):
        if os.environ.get('HC_' + k) is not None:
            raw[k] = os.environ['HC_' + k]
    state_dir = raw['STATE_DIR']
    raw.update(_read_env_file(os.path.join(state_dir, 'overrides.env')))
    for k in list(DEFAULTS):  # the environment wins over overrides too (tests only)
        if os.environ.get('HC_' + k) is not None:
            raw[k] = os.environ['HC_' + k]
    cfg = {}
    for _ in range(3):  # resolve {KEY} references
        cfg = {k: (v.format(**raw) if isinstance(v, str) else v) for k, v in raw.items()}
        raw = cfg
    return cfg


def now():
    return time.time()


def iso(ts):
    return time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime(ts)) if ts else ''


def p(cfg, *parts):
    return os.path.join(cfg['STATE_DIR'], *parts)


def ensure_dirs(cfg):
    for d in (cfg['STATE_DIR'], p(cfg, 'runs'), p(cfg, 'guard')):
        os.makedirs(d, exist_ok=True)


def write_json(path, obj):
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(obj, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_json(path, default=None):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, ValueError):
        return default


def log_event(cfg, msg):
    line = '%s %s' % (iso(now()), msg)
    print(line, flush=True)
    try:
        with open(p(cfg, 'guard', 'events.log'), 'a', encoding='utf-8') as f:
            f.write(line + '\n')
    except OSError:
        pass


def get_t0(cfg, create=True):
    path = p(cfg, 't0')
    try:
        with open(path) as f:
            return float(f.read().strip())
    except (FileNotFoundError, ValueError):
        if not create:
            return None
        t = now()
        with open(path, 'w') as f:
            f.write('%d\n' % t)
        log_event(cfg, 'WARNING t0 was missing (cloud-init writes it at first boot); set to now')
        return t


def deadlines(cfg):
    t0 = get_t0(cfg)
    return t0, t0 + 60 * float(cfg['CLUSTER_TTL_MIN']), t0 + 60 * float(cfg['DRIVER_TTL_MIN'])


def read_token(cfg):
    try:
        with open(cfg['TOKEN_FILE'], encoding='utf-8') as f:
            tok = f.read().strip()
        return tok or None
    except (FileNotFoundError, PermissionError):
        return None


def run(cmd, timeout=120, **kw):
    try:
        r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout,
                           stdin=subprocess.DEVNULL, **kw)
        return r.returncode, r.stdout.decode('utf-8', 'replace')
    except (OSError, subprocess.TimeoutExpired) as e:
        return 127, str(e)


def unit_active(cfg, unit):
    rc, out = run([cfg['SYSTEMCTL'], 'is-active', unit], timeout=20)
    return out.strip() == 'active'


# ---------------------------------------------------------------- Hetzner Cloud API

class ApiError(Exception):
    pass


def api(cfg, method, path, body=None, token=None):
    token = token or read_token(cfg)
    if not token:
        raise ApiError('no Hetzner API token in %s' % cfg['TOKEN_FILE'])
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(cfg['HCLOUD_API'].rstrip('/') + path, data=data, method=method)
    req.add_header('Authorization', 'Bearer ' + token)
    if data is not None:
        req.add_header('Content-Type', 'application/json')
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            txt = r.read().decode() or '{}'
            return json.loads(txt)
    except urllib.error.HTTPError as e:
        raise ApiError('%s %s -> HTTP %s %s' % (method, path, e.code, e.read()[:300].decode('utf-8', 'replace')))
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise ApiError('%s %s -> %s' % (method, path, e))


def _labels(cfg):
    pairs = []
    for key in ('RIG_LABEL', 'PROJECT_LABEL'):
        v = cfg[key].strip()
        if not re.match(r'^[A-Za-z0-9._/-]+=[A-Za-z0-9._-]+$', v):
            raise ApiError('%s must be key=value, got %r (refusing: an empty selector would match every server)' % (key, v))
        pairs.append(tuple(v.split('=', 1)))
    return pairs


def list_rig_servers(cfg):
    """Every server carrying both rig labels. Checked again on the client side."""
    pairs = _labels(cfg)
    sel = urllib.parse.quote(','.join('%s=%s' % kv for kv in pairs))
    servers, page = [], 1
    while True:
        r = api(cfg, 'GET', '/servers?label_selector=%s&per_page=50&page=%d' % (sel, page))
        for s in r.get('servers', []):
            labels = s.get('labels') or {}
            if all(labels.get(k) == v for k, v in pairs):
                servers.append(s)
        nxt = ((r.get('meta') or {}).get('pagination') or {}).get('next_page')
        if not nxt:
            return servers
        page = nxt


def own_server_id(cfg, servers=None):
    if cfg['DRIVER_SERVER_ID'].strip():
        return int(cfg['DRIVER_SERVER_ID'])
    try:
        with urllib.request.urlopen(cfg['METADATA_URL'], timeout=3) as r:
            return int(r.read().decode().strip())
    except (OSError, ValueError):
        pass
    drivers = [s for s in (servers or []) if (s.get('labels') or {}).get('role') == 'driver']
    return drivers[0]['id'] if len(drivers) == 1 else None


def is_driver(s, own_id):
    return s['id'] == own_id or (s.get('labels') or {}).get('role') == 'driver'


# ---------------------------------------------------------------- teardown

def teardown_cluster(cfg, reason, stop_queue=True, dry_run=False):
    """Delete every rig machine except the driver. Idempotent; True when none is left."""
    marker = p(cfg, 'cluster-teardown.json')
    if not dry_run and not os.path.exists(marker):
        write_json(marker, {'time': now(), 'reason': reason})
        log_event(cfg, 'TEARDOWN of the cluster requested: %s' % reason)
    if stop_queue and not dry_run and unit_active(cfg, cfg['QUEUE_UNIT']):
        rc, out = run([cfg['SYSTEMCTL'], 'stop', cfg['QUEUE_UNIT']], timeout=180)
        log_event(cfg, 'stopped %s (rc %s) %s' % (cfg['QUEUE_UNIT'], rc, out.strip()[:200]))
    servers = list_rig_servers(cfg)
    own = own_server_id(cfg, servers)
    targets = [s for s in servers if not is_driver(s, own)]
    if dry_run:
        for s in targets:
            print('would delete %s (id %s, %s)' % (s.get('name'), s['id'], (s.get('server_type') or {}).get('name', '?')))
        kept = [s.get('name') for s in servers if is_driver(s, own)]
        print('would keep: %s' % (', '.join(kept) or 'none'))
        return not targets
    for s in targets:
        try:
            api(cfg, 'DELETE', '/servers/%d' % s['id'])
            log_event(cfg, 'DELETE server %s (id %s): sent' % (s.get('name'), s['id']))
        except ApiError as e:
            log_event(cfg, 'DELETE server %s (id %s) failed: %s' % (s.get('name'), s['id'], e))
    left = [s for s in list_rig_servers(cfg) if not is_driver(s, own)]
    if left:
        log_event(cfg, 'cluster teardown: %d server(s) still listed (%s); next tick checks again'
                  % (len(left), ', '.join(s.get('name', '?') for s in left)))
        return False
    if not os.path.exists(p(cfg, 'cluster-destroyed.json')):  # keep the first record
        write_json(p(cfg, 'cluster-destroyed.json'), {'time': now(), 'reason': reason,
                                                       'deleted': [s.get('name') for s in targets]})
        log_event(cfg, 'cluster destroyed (%s); driver kept' % reason)
    return True


def delete_driver(cfg, reason):
    log_event(cfg, 'DRIVER self-delete: %s' % reason)
    try:
        teardown_cluster(cfg, reason, stop_queue=True)
    except ApiError as e:
        log_event(cfg, 'cluster teardown before driver delete failed: %s' % e)
    servers = list_rig_servers(cfg)
    own = own_server_id(cfg, servers)
    if own is None:
        raise ApiError('cannot tell the driver server id (metadata and labels both failed)')
    write_json(p(cfg, 'driver-delete-sent.json'), {'time': now(), 'reason': reason, 'id': own})
    api(cfg, 'DELETE', '/servers/%d' % own)
    log_event(cfg, 'DELETE driver (id %s): sent' % own)


def cmd_guard(cfg, args):
    ensure_dirs(cfg)
    if cfg['AUTO_DESTROY'] != '1':
        print('auto-destroy is off (AUTO_DESTROY=0): nothing to do')
        return 0
    t0, cdl, ddl = deadlines(cfg)
    t = now()
    gs = {'tick': t, 'armed': bool(read_token(cfg)), 'error': ''}
    try:
        if not gs['armed']:
            raise ApiError('NOT ARMED: no token in %s; nothing can be deleted from here' % cfg['TOKEN_FILE'])
        if not os.path.exists(p(cfg, 'cluster-destroyed.json')):
            reason = None
            if t >= cdl:
                reason = 'cluster deadline T+%s min' % cfg['CLUSTER_TTL_MIN']
            elif os.path.exists(p(cfg, 'cluster-teardown.json')):
                reason = (read_json(p(cfg, 'cluster-teardown.json'), {}) or {}).get('reason', 'teardown requested')
            elif cfg['TEARDOWN_ON_QUEUE_END'] == '1' and os.path.exists(p(cfg, 'queue-finished.json')):
                reason = 'queue finished: ' + (read_json(p(cfg, 'queue-finished.json'), {}) or {}).get('reason', '')
            if reason:
                teardown_cluster(cfg, reason, stop_queue=True, dry_run=args.dry_run)
        if t >= ddl:
            if args.dry_run:
                print('would delete the driver: hard deadline T+%s min passed' % cfg['DRIVER_TTL_MIN'])
            else:
                delete_driver(cfg, 'driver hard deadline T+%s min' % cfg['DRIVER_TTL_MIN'])
        else:
            allow = read_json(p(cfg, 'driver-delete-allowed.json'))
            if allow and os.path.exists(p(cfg, 'cluster-destroyed.json')) \
                    and not unit_active(cfg, cfg['QUEUE_UNIT']) \
                    and t >= allow['time'] + 60 * float(cfg['DRIVER_DELETE_GRACE_MIN']):
                current = build_manifest(cfg)['hash']
                if current != allow['hash']:
                    log_event(cfg, 'driver delete allowance VOID: results changed since the check on the local machine')
                    os.replace(p(cfg, 'driver-delete-allowed.json'), p(cfg, 'driver-delete-allowed.void.json'))
                elif args.dry_run:
                    print('would delete the driver: the local machine holds a verified copy')
                else:
                    delete_driver(cfg, 'the local machine holds a verified copy of the results (manifest %s)' % current[:12])
    except ApiError as e:
        gs['error'] = str(e)
        log_event(cfg, 'guard error: %s' % e)
    if not args.dry_run:
        write_json(p(cfg, 'guard', 'state.json'), gs)
    return 0


# ---------------------------------------------------------------- queue

def parse_queue(text):
    """-> (common_args, runs, errors). Pure."""
    common, runs, errors, seen = [], [], [], set()
    for n, line in enumerate(text.replace('\r', '').split('\n'), 1):
        s = line.strip()
        if not s or s.startswith('#'):
            continue
        if s.startswith('*'):
            common.append(s[1:].strip())
            continue
        m = RUN_LINE_RE.match(s)
        if not m:
            errors.append('line %d: expected "<id> <harness arguments>": %s' % (n, s[:80]))
            continue
        rid, rargs = m.group(1), m.group(2).strip()
        if rid in seen:
            errors.append('line %d: duplicate run id %s' % (n, rid))
        seen.add(rid)
        runs.append({'id': rid, 'args': rargs, 'line': n})
    common_s = ' '.join(common)
    common_params = [x.lower() for x in PARAM_RE.findall(common_s)]
    for d in sorted({x for x in common_params if common_params.count(x) > 1}):
        errors.append('common arguments name -%s more than once' % d)
    for r in runs:
        full = (common_s + ' ' + r['args']).strip()
        names = [x.lower() for x in PARAM_RE.findall(full)]
        dup = sorted({x for x in names if names.count(x) > 1})
        if dup:
            errors.append('run %s: parameter(s) given twice (line and "*" lines): %s' % (r['id'], ', '.join('-' + d for d in dup)))
        reps = re.findall(r'(?:^|\s)-Reps\s+(\S+)', full, re.I)
        if reps != ['1']:
            errors.append('run %s: needs exactly "-Reps 1" (found %s)' % (r['id'], reps or 'none'))
        fr = re.findall(r'(?:^|\s)-FirstRep\s+(\S+)', full, re.I)
        if len(fr) != 1 or not fr[0].isdigit():
            errors.append('run %s: needs exactly one "-FirstRep <k>" (found %s)' % (r['id'], fr or 'none'))
        mins = re.findall(r'(?:^|\s)-Minutes\s+(\d+)', full, re.I)
        r['minutes'] = int(mins[0]) if mins else 13  # the harness default
        r['full_args'] = full
    return common_s, runs, errors


def load_queue(cfg, path=None):
    path = path or p(cfg, 'queue.txt')
    try:
        with open(path, encoding='utf-8-sig') as f:
            return parse_queue(f.read())
    except FileNotFoundError:
        return '', [], ['no queue file at %s' % path]


def run_dir(cfg, rid):
    d = p(cfg, 'runs', rid)
    os.makedirs(d, exist_ok=True)
    return d


def run_state(cfg, rid):
    return read_json(os.path.join(p(cfg, 'runs', rid), 'state.json'), None) or {'id': rid, 'attempts': []}


def save_run_state(cfg, st):
    write_json(os.path.join(run_dir(cfg, st['id']), 'state.json'), st)


def run_status(cfg, rid, st=None):
    st = st or run_state(cfg, rid)
    if os.path.exists(os.path.join(p(cfg, 'runs', rid), 'DONE')):
        return 'done'
    atts = st['attempts']
    if atts and atts[-1]['outcome'] == 'running':
        return 'running'
    if len(atts) >= int(cfg['MAX_ATTEMPTS']):
        return 'gave-up'
    return 'pending'


def estimate_min(cfg, r):
    return r['minutes'] + float(cfg['RUN_OVERHEAD_MIN'])


def recover_cutoffs(cfg, runs):
    """A run still marked running belongs to a runner that died (crash, kill, reboot): void-cutoff."""
    for r in runs:
        st = run_state(cfg, r['id'])
        if st['attempts'] and st['attempts'][-1]['outcome'] == 'running':
            a = st['attempts'][-1]
            logp = os.path.join(p(cfg, 'runs', r['id']), a['log'])
            a['end'] = os.path.getmtime(logp) if os.path.exists(logp) else now()
            a['outcome'] = 'void-cutoff'
            a['note'] = 'the runner was not there to finish it (driver crash, reboot or runner killed); found at restart %s' % iso(now())
            save_run_state(cfg, st)
            log_event(cfg, 'run %s attempt %d marked void-cutoff' % (r['id'], a['n']))


def harness_command(cfg, full_args):
    ps = ("$ErrorActionPreference = 'Stop'; try { & '%s' %s } catch { Write-Host \"HYPERCARE_HARNESS_ERROR: $_\"; exit 1 }; exit 0"
          % (cfg['HARNESS'], full_args))
    return [cfg['DOCKER_BIN'], 'compose', '-f', cfg['COMPOSE_FILE'], 'run', '--rm', '-T',
            '--name', cfg['HARNESS_CONTAINER'], 'driver', '-NonInteractive', '-Command', ps]


def host_path(cfg, container_path):
    c = cfg['CONTAINER_WORK_ROOT'].rstrip('/')
    if container_path.startswith(c + '/'):
        return cfg['WORK_ROOT'].rstrip('/') + container_path[len(c):]
    return container_path


def read_validity(path):
    try:
        with open(path, encoding='utf-8-sig', newline='') as f:
            rows = list(csv.DictReader(f))
        if rows:
            return rows[-1].get('valid', ''), rows[-1].get('valid_reason', '')
    except OSError:
        pass
    return '', ''


def parse_harness_log(path):
    """-> (rows_written, csv_path, last_step). Pure apart from reading the file."""
    rows, csvp, step = None, None, ''
    try:
        with open(path, encoding='utf-8', errors='replace') as f:
            for line in f:
                m = WROTE_RE.search(line)
                if m:
                    rows, csvp = int(m.group(1)), m.group(2)
                m = STEP_RE.match(line.strip())
                if m:
                    step = m.group(1)
    except OSError:
        pass
    return rows, csvp, step


class Runner:
    def __init__(self, cfg):
        self.cfg = cfg
        self.proc = None
        self.stop = False

    def on_signal(self, signum, frame):
        self.stop = True
        log_event(self.cfg, 'runner got signal %d: stopping the current run' % signum)
        if self.proc and self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except OSError:
                pass

    def remove_container(self):
        run([self.cfg['DOCKER_BIN'], 'rm', '-f', self.cfg['HARNESS_CONTAINER']], timeout=120)

    def attempt(self, r):
        cfg = self.cfg
        st = run_state(cfg, r['id'])
        n = len(st['attempts']) + 1
        a = {'n': n, 'start': now(), 'end': None, 'outcome': 'running', 'exit': None,
             'log': 'attempt-%d.log' % n, 'csv': None, 'rows': None, 'valid': '', 'valid_reason': '',
             'est_min': estimate_min(cfg, r), 'args': r['full_args'], 'note': ''}
        st['attempts'].append(a)
        save_run_state(cfg, st)
        log_event(cfg, 'run %s attempt %d started (about %.0f min)' % (r['id'], n, a['est_min']))
        logp = os.path.join(run_dir(cfg, r['id']), a['log'])
        with open(logp, 'ab') as lf:
            lf.write(('# hypercare %s run %s attempt %d\n# args: %s\n' % (iso(now()), r['id'], n, r['full_args'])).encode())
            lf.flush()
            self.proc = subprocess.Popen(harness_command(cfg, r['full_args']), stdout=lf, stderr=subprocess.STDOUT,
                                         stdin=subprocess.DEVNULL, start_new_session=True)
            kill_at = None
            while True:
                try:
                    rc = self.proc.wait(timeout=5)
                    break
                except subprocess.TimeoutExpired:
                    if self.stop:
                        kill_at = kill_at or now() + float(cfg['STOP_GRACE_SEC'])
                        if now() >= kill_at:
                            try:
                                os.killpg(self.proc.pid, signal.SIGKILL)
                            except OSError:
                                pass
        self.proc = None
        rows, csvp, _ = parse_harness_log(logp)
        st = run_state(cfg, r['id'])
        a = st['attempts'][-1]
        a.update({'end': now(), 'exit': rc, 'rows': rows, 'csv': csvp})
        if self.stop:
            self.remove_container()
            a['outcome'] = 'void-deadline' if os.path.exists(p(cfg, 'cluster-teardown.json')) else 'void-stopped'
            a['note'] = 'stopped by systemd (queue stop or cluster teardown)'
        elif rc == 0 and rows and rows >= 1:
            a['outcome'] = 'done'
            if csvp:
                a['valid'], a['valid_reason'] = read_validity(host_path(cfg, csvp))
            write_json(os.path.join(run_dir(cfg, r['id']), 'DONE'), {'time': now(), 'attempt': n, 'csv': csvp})
        else:
            self.remove_container()
            a['outcome'] = 'void-error'
            a['note'] = 'harness exit %s, rows %s' % (rc, rows)
        save_run_state(cfg, st)
        log_event(cfg, 'run %s attempt %d: %s (exit %s)' % (r['id'], n, a['outcome'], rc))

    def finish(self, reason, runs):
        summary = {r['id']: run_status(self.cfg, r['id']) for r in runs}
        write_json(p(self.cfg, 'queue-finished.json'), {'time': now(), 'reason': reason, 'runs': summary})
        log_event(self.cfg, 'queue finished: %s' % reason)
        if self.cfg['AUTO_DESTROY'] == '1' and self.cfg['TEARDOWN_ON_QUEUE_END'] == '1':
            try:
                teardown_cluster(self.cfg, 'queue finished: ' + reason, stop_queue=False)
            except ApiError as e:
                log_event(self.cfg, 'teardown at queue end failed (%s); the guard retries every minute' % e)

    def main(self):
        cfg = self.cfg
        ensure_dirs(cfg)
        import fcntl
        lockf = open(p(cfg, 'queue.lock'), 'w')
        try:
            fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print('another queue runner holds %s' % p(cfg, 'queue.lock'), file=sys.stderr)
            return EXIT_LOCKED
        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)
        _, runs, errors = load_queue(cfg)
        if errors:
            for e in errors:
                log_event(cfg, 'queue error: ' + e)
            return EXIT_CONFIG
        recover_cutoffs(cfg, runs)
        self.remove_container()  # a harness container left by a runner that died
        while not self.stop:
            if os.path.exists(p(cfg, 'cluster-teardown.json')) or os.path.exists(p(cfg, 'cluster-destroyed.json')):
                log_event(cfg, 'cluster teardown requested or done: the queue does not start another run')
                return 0
            if os.path.exists(p(cfg, 'queue-finished.json')):
                return 0
            _, runs, errors = load_queue(cfg)  # re-read: runs may be appended while it works
            if errors:
                for e in errors:
                    log_event(cfg, 'queue error: ' + e)
                return EXIT_CONFIG
            nxt = next((r for r in runs if run_status(cfg, r['id']) == 'pending'), None)
            if nxt is None:
                self.finish('all %d run(s) resolved' % len(runs), runs)
                return 0
            _, cdl, _ = deadlines(cfg)
            left_min = (cdl - now()) / 60
            if cfg['AUTO_DESTROY'] == '1' and estimate_min(cfg, nxt) > left_min:
                self.finish('not enough time: %s needs about %.0f min, %.0f min left before the cluster deadline'
                            % (nxt['id'], estimate_min(cfg, nxt), left_min), runs)
                return 0
            self.attempt(nxt)
        return 0


def cmd_run_queue(cfg, args):
    return Runner(cfg).main()


def cmd_check_queue(cfg, args):
    common, runs, errors = load_queue(cfg, args.file)
    for e in errors:
        print('ERROR ' + e)
    total = sum(estimate_min(cfg, r) for r in runs)
    print('%d run(s), about %.0f min with %s min overhead each; common args: %s'
          % (len(runs), total, cfg['RUN_OVERHEAD_MIN'], common or '(none)'))
    for r in runs:
        print('  %-24s %3d min load  %s' % (r['id'], r['minutes'], r['args']))
    return EXIT_CONFIG if errors else 0


# ---------------------------------------------------------------- manifest, allow, pack

def _git_tracked(root):
    if not os.path.isdir(os.path.join(root, '.git')):
        return set()
    rc, out = run(['git', '-C', root, 'ls-files', '-z'], timeout=120)
    if rc != 0:
        return set()
    return {os.path.join(root, x) for x in out.split('\0') if x}


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def result_dirs(cfg):
    return [d for d in cfg['RESULT_DIRS'].split(':') if d]


def _excluded(cfg, path):
    sd = cfg['STATE_DIR'].rstrip('/') + '/'
    if path.startswith(sd):
        rel = path[len(sd):]
        return rel.startswith('guard/') or rel in ('queue.lock',) or rel.startswith('driver-delete-') or rel.endswith('.tmp')
    return False


def build_manifest(cfg):
    tracked = _git_tracked(cfg['WORK_ROOT'])
    files = []
    for d in result_dirs(cfg):
        for root, dirs, names in os.walk(d):
            dirs[:] = [x for x in dirs if x != '.git']
            for n in names:
                fp = os.path.join(root, n)
                if fp in tracked or _excluded(cfg, fp) or not os.path.isfile(fp):
                    continue
                files.append({'path': fp, 'size': os.path.getsize(fp), 'sha256': sha256_file(fp)})
    files.sort(key=lambda x: x['path'])
    h = hashlib.sha256('\n'.join('%s  %d  %s' % (f['sha256'], f['size'], f['path']) for f in files).encode()).hexdigest()
    return {'hash': h, 'files': files}


def cmd_manifest(cfg, args):
    m = build_manifest(cfg)
    if args.json:
        print(json.dumps(m))
    else:
        for f in m['files']:
            print('%s  %d  %s' % (f['sha256'], f['size'], f['path']))
        print('MANIFEST %s (%d files)' % (m['hash'], len(m['files'])))
    return 0


def cmd_allow(cfg, args):
    ensure_dirs(cfg)
    m = build_manifest(cfg)
    if m['hash'] != args.hash:
        print('REFUSED: the results changed since that manifest (now %s); sync again' % m['hash'])
        return EXIT_REFUSED
    write_json(p(cfg, 'driver-delete-allowed.json'), {'time': now(), 'hash': m['hash'], 'files': len(m['files'])})
    log_event(cfg, 'the local machine confirmed a verified copy (manifest %s, %d files); driver may delete itself after %s min'
              % (m['hash'][:12], len(m['files']), cfg['DRIVER_DELETE_GRACE_MIN']))
    print('ALLOWED: the driver deletes itself once the cluster is gone, the queue is stopped and %s min have passed'
          % cfg['DRIVER_DELETE_GRACE_MIN'])
    return 0


def cmd_pack(cfg, args):
    roots = [os.path.realpath(d).rstrip('/') + '/' for d in result_dirs(cfg)]
    with open(args.list, encoding='utf-8') as f:
        wanted = [x.strip() for x in f.read().replace('\r', '').split('\n') if x.strip()]
    n = 0
    with tarfile.open(args.out, 'w') as tf:
        for w in wanted:
            rp = os.path.realpath(w)
            if not any(rp.startswith(r) for r in roots) or _excluded(cfg, rp) or not os.path.isfile(rp):
                print('skipped (outside RESULT_DIRS or missing): %s' % w, file=sys.stderr)
                continue
            tf.add(rp, arcname=rp.lstrip('/'), recursive=False)
            n += 1
    print('packed %d file(s) into %s' % (n, args.out))
    return 0


# ---------------------------------------------------------------- status

def collect_status(cfg):
    ensure_dirs(cfg)
    t = now()
    t0, cdl, ddl = deadlines(cfg)
    common, runs, errors = load_queue(cfg)
    gs = read_json(p(cfg, 'guard', 'state.json'), {}) or {}
    out = {
        'auto_destroy': cfg['AUTO_DESTROY'] == '1',
        'now': t, 't0': t0, 'cluster_deadline': cdl, 'driver_deadline': ddl,
        'cluster_ttl_min': float(cfg['CLUSTER_TTL_MIN']), 'driver_ttl_min': float(cfg['DRIVER_TTL_MIN']),
        'armed': bool(read_token(cfg)), 'guard_last_tick': gs.get('tick'), 'guard_error': gs.get('error', ''),
        'guard_timer_active': unit_active(cfg, cfg['GUARD_TIMER']),
        'queue_active': unit_active(cfg, cfg['QUEUE_UNIT']),
        'queue_started': read_json(p(cfg, 'queue-started.json')),
        'queue_finished': read_json(p(cfg, 'queue-finished.json')),
        'cluster_teardown': read_json(p(cfg, 'cluster-teardown.json')),
        'cluster_destroyed': read_json(p(cfg, 'cluster-destroyed.json')),
        'driver_delete_allowed': read_json(p(cfg, 'driver-delete-allowed.json')),
        'queue_errors': errors, 'runs': [], 'current': None,
    }
    for r in runs:
        st = run_state(cfg, r['id'])
        s = run_status(cfg, r['id'], st)
        atts = st['attempts']
        voids = [a for a in atts if a['outcome'].startswith('void')]
        last = atts[-1] if atts else {}
        out['runs'].append({'id': r['id'], 'status': s, 'attempts': len(atts), 'voids': len(voids),
                            'void_kinds': [a['outcome'] for a in voids], 'csv': last.get('csv'),
                            'valid': last.get('valid', ''), 'valid_reason': last.get('valid_reason', ''),
                            'minutes': r['minutes']})
        if s == 'running':
            _, _, step = parse_harness_log(os.path.join(p(cfg, 'runs', r['id']), last['log']))
            out['current'] = {'id': r['id'], 'attempt': last['n'], 'elapsed_min': (t - last['start']) / 60,
                              'est_min': last['est_min'], 'step': step}
    pend = [r for r in runs if run_status(cfg, r['id']) in ('pending', 'running')]
    out['remaining_est_min'] = sum(estimate_min(cfg, r) for r in pend)
    return out


def _fmt_min(m):
    return '%dh%02dm' % (m // 60, m % 60) if m >= 60 else '%.0f min' % m


def _until(m):
    return 'in ' + _fmt_min(m) if m >= 0 else 'due %s ago' % _fmt_min(-m)


def format_status(s):
    t = s['now']
    L = ['pav2mh hypercare  %s  (T+%s)' % (iso(t), _fmt_min((t - s['t0']) / 60))]
    if not s['auto_destroy']:
        L.append('auto-destroy: OFF; destroy the rig by hand (terraform destroy) when the queue is finished')
    elif not s['armed']:
        L.append('!! NOT ARMED: no Hetzner token on the driver; auto-destroy cannot work')
    tick = s['guard_last_tick']
    if s['auto_destroy']:
        L.append('guard: timer %s, last tick %s%s' % ('on' if s['guard_timer_active'] else 'OFF',
                                                 ('%.1f min ago' % ((t - tick) / 60)) if tick else 'never',
                                                 ('; error: ' + s['guard_error']) if s['guard_error'] else ''))
    if not s['auto_destroy']:
        pass
    elif s['cluster_destroyed']:
        L.append('cluster: destroyed %s (%s)' % (iso(s['cluster_destroyed']['time']), s['cluster_destroyed']['reason']))
    elif s['cluster_teardown']:
        L.append('cluster: teardown in progress (%s)' % s['cluster_teardown']['reason'])
    else:
        L.append('cluster: up; auto-destroy %s (T+%.0f min)' % (_until((s['cluster_deadline'] - t) / 60), s['cluster_ttl_min']))
    allow = s['driver_delete_allowed']
    if s['auto_destroy']:
        L.append('driver: self-delete %s (T+%.0f min)%s' % (_until((s['driver_deadline'] - t) / 60), s['driver_ttl_min'],
                                                          '; local copy verified %s' % iso(allow['time']) if allow else '; local copy not confirmed yet'))
    counts = {}
    for r in s['runs']:
        counts[r['status']] = counts.get(r['status'], 0) + 1
    qstate = 'running' if s['queue_active'] else ('finished' if s['queue_finished'] else ('stopped' if s['queue_started'] else 'not started'))
    L.append('queue: %s; %d run(s): %s; about %s of work left'
             % (qstate, len(s['runs']), ', '.join('%d %s' % (v, k) for k, v in sorted(counts.items())) or 'none',
                _fmt_min(s['remaining_est_min'])))
    if s['queue_finished']:
        L.append('  finished: %s' % s['queue_finished']['reason'])
    for e in s['queue_errors']:
        L.append('  !! queue error: %s' % e)
    c = s['current']
    if c:
        L.append('now: %s attempt %d, %.0f of about %.0f min; step: %s' % (c['id'], c['attempt'], c['elapsed_min'], c['est_min'], c['step'] or '-'))
    for r in s['runs']:
        extra = ''
        if r['voids']:
            extra += ' void x%d (%s)' % (r['voids'], ','.join(k.replace('void-', '') for k in r['void_kinds']))
        if r['status'] == 'done' and r['valid'] != '':
            extra += ' valid=%s%s' % (r['valid'], '' if r['valid'] in ('True', 'true') else ' (%s)' % r['valid_reason'])
        L.append('  %-24s %-8s%s' % (r['id'], r['status'], extra))
    return '\n'.join(L)


def cmd_status(cfg, args):
    s = collect_status(cfg)
    print(json.dumps(s) if args.json else format_status(s))
    return 0


def cmd_watch_info(cfg, args):
    s = collect_status(cfg)
    s['text'] = format_status(s)
    print(json.dumps({'status': s, 'manifest': build_manifest(cfg)}))
    return 0


# ---------------------------------------------------------------- preflight, start, ttl, manual destroy

def cmd_preflight(cfg, args):
    ensure_dirs(cfg)
    fails = []

    def check(name, ok, detail=''):
        print('%-4s %s%s' % ('OK' if ok else 'FAIL', name, (': ' + detail) if detail else ''))
        if not ok:
            fails.append(name)

    auto = cfg['AUTO_DESTROY'] == '1'
    t0, cdl, ddl = deadlines(cfg)
    servers = []
    if auto:
        check('guard timer active', unit_active(cfg, cfg['GUARD_TIMER']), cfg['GUARD_TIMER'])
    try:
        if not auto:
            raise StopIteration
        servers = list_rig_servers(cfg)
        own = own_server_id(cfg, servers)
        check('Hetzner token reads the rig', bool(servers), ', '.join(s.get('name', '?') for s in servers))
        me = [s for s in servers if s['id'] == own]
        check('driver found in the rig', bool(me), 'id %s' % own)
        if me:  # proves the token can write, without touching another machine
            labels = dict(me[0].get('labels') or {})
            labels['hypercare'] = 'armed'
            api(cfg, 'PUT', '/servers/%d' % own, {'labels': labels})
            check('token can write (label hypercare=armed on the driver)', True)
    except ApiError as e:
        check('Hetzner API', False, str(e))
    except StopIteration:
        print('--   auto-destroy off: no token, guard or API checks')
    hosts = [((s.get('private_net') or [{}])[0] or {}).get('ip') or '' for s in servers
             if (s.get('labels') or {}).get('role') != 'driver'] if auto else cfg['RIG_HOSTS'].split()
    rc, out = run(['git', '-C', cfg['WORK_ROOT'], 'rev-parse', '--short', 'HEAD'], timeout=30)
    check('repo %s' % os.path.basename(cfg['WORK_ROOT'].rstrip('/')), rc == 0, out.strip())
    want = ''
    try:
        with open(p(cfg, 'jar-sha256')) as f:
            want = f.read().strip().lower()
    except FileNotFoundError:
        pass
    have = sha256_file(cfg['JAR']) if os.path.exists(cfg['JAR']) else ''
    check('jar SHA-256 equals the local copy', bool(want) and have == want,
          'driver %s, local %s' % (have[:16] or 'missing', want[:16] or 'not recorded (Initialize-Driver.ps1 writes it)'))
    rc, _ = run([cfg['DOCKER_BIN'], 'image', 'inspect', cfg['DRIVER_IMAGE']], timeout=60)
    check('driver image %s' % cfg['DRIVER_IMAGE'], rc == 0)
    for ip in hosts:
        if not ip:
            check('private address of a rig machine', False)
            continue
        rc, out = run([cfg['SSH_BIN'], '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', 'root@' + ip,
                       'test -f /var/lib/pav2mh-ready && docker info --format {{.ServerVersion}}'], timeout=60)
        check('Docker over SSH on %s' % ip, rc == 0, out.strip()[-80:])
    common, runs, errors = load_queue(cfg)
    check('queue parses', not errors, '; '.join(errors))
    need = sum(estimate_min(cfg, r) for r in runs if run_status(cfg, r['id']) in ('pending', 'running'))
    left = (cdl - now()) / 60
    if auto:
        check('queue fits before the cluster deadline', need <= left, 'needs about %.0f min, %.0f min left' % (need, left))
    else:
        print('--   queue needs about %.0f min (%.1f h); destroy by hand afterwards' % (need, need / 60))
    if args.warm:
        ps = "dotnet build -c Release '%s/src/experiments/shared/load-driver'; exit $LASTEXITCODE" % cfg['CONTAINER_WORK_ROOT']
        rc, out = run([cfg['DOCKER_BIN'], 'compose', '-f', cfg['COMPOSE_FILE'], 'run', '--rm', '-T', 'driver',
                       '-NonInteractive', '-Command', ps], timeout=900)
        check('load driver builds in the driver container (NuGet cache warm)', rc == 0, out.strip()[-120:])
    print('PREFLIGHT %s' % ('PASSED' if not fails else 'FAILED: ' + '; '.join(fails)))
    return 0 if not fails else 1


def cmd_start(cfg, args):
    if not args.skip_preflight and cmd_preflight(cfg, args) != 0:
        print('not started: preflight failed (use --skip-preflight only on purpose, for a test)')
        return 1
    if os.path.exists(p(cfg, 'cluster-teardown.json')) or os.path.exists(p(cfg, 'cluster-destroyed.json')):
        print('not started: the cluster is torn down')
        return 1
    if os.path.exists(p(cfg, 'queue-finished.json')):
        os.replace(p(cfg, 'queue-finished.json'), p(cfg, 'queue-finished.%d.json' % now()))
    write_json(p(cfg, 'queue-started.json'), {'time': now()})
    rc, out = run([cfg['SYSTEMCTL'], 'enable', '--now', cfg['QUEUE_UNIT']], timeout=60)
    print(out.strip())
    print('queue %s' % ('started; it survives SSH drops and reboots' if rc == 0 else 'FAILED to start (rc %d)' % rc))
    return rc


def cmd_set_ttl(cfg, args):
    ensure_dirs(cfg)
    path = p(cfg, 'overrides.env')
    cur = _read_env_file(path)
    if args.cluster_min is not None:
        cur['CLUSTER_TTL_MIN'] = str(args.cluster_min)
    if args.driver_min is not None:
        cur['DRIVER_TTL_MIN'] = str(args.driver_min)
    with open(path + '.tmp', 'w') as f:
        f.write(''.join('%s=%s\n' % kv for kv in sorted(cur.items())))
    os.replace(path + '.tmp', path)
    log_event(cfg, 'TTL changed: %s' % ', '.join('%s=%s' % kv for kv in sorted(cur.items())))
    cfg = load_config()
    t0, cdl, ddl = deadlines(cfg)
    print('cluster deadline %s (%s), driver deadline %s (%s)'
          % (iso(cdl), _until((cdl - now()) / 60), iso(ddl), _until((ddl - now()) / 60)))
    return 0


def cmd_destroy_cluster(cfg, args):
    ensure_dirs(cfg)
    if not args.yes and not args.dry_run:
        print('refusing without --yes (or use --dry-run)')
        return EXIT_REFUSED
    try:
        ok = teardown_cluster(cfg, 'manual destroy-cluster', stop_queue=True, dry_run=args.dry_run)
    except ApiError as e:
        print('FAILED: %s' % e)
        return 1
    return 0 if ok or args.dry_run else 1


def main(argv=None):
    ap = argparse.ArgumentParser(prog='hypercare', description=__doc__.split('\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    g = sub.add_parser('guard'); g.add_argument('--dry-run', action='store_true'); g.set_defaults(f=cmd_guard)
    sub.add_parser('run-queue').set_defaults(f=cmd_run_queue)
    s = sub.add_parser('status'); s.add_argument('--json', action='store_true'); s.set_defaults(f=cmd_status)
    c = sub.add_parser('check-queue'); c.add_argument('file', nargs='?'); c.set_defaults(f=cmd_check_queue)
    pf = sub.add_parser('preflight'); pf.add_argument('--warm', action='store_true'); pf.set_defaults(f=cmd_preflight)
    st = sub.add_parser('start'); st.add_argument('--warm', action='store_true'); st.add_argument('--skip-preflight', action='store_true'); st.set_defaults(f=cmd_start)
    t = sub.add_parser('set-ttl'); t.add_argument('--cluster-min', type=float); t.add_argument('--driver-min', type=float); t.set_defaults(f=cmd_set_ttl)
    d = sub.add_parser('destroy-cluster'); d.add_argument('--yes', action='store_true'); d.add_argument('--dry-run', action='store_true'); d.set_defaults(f=cmd_destroy_cluster)
    m = sub.add_parser('manifest'); m.add_argument('--json', action='store_true'); m.set_defaults(f=cmd_manifest)
    a = sub.add_parser('allow-driver-delete'); a.add_argument('hash'); a.set_defaults(f=cmd_allow)
    k = sub.add_parser('pack'); k.add_argument('list'); k.add_argument('out'); k.set_defaults(f=cmd_pack)
    sub.add_parser('watch-info').set_defaults(f=cmd_watch_info)
    args = ap.parse_args(argv)
    return args.f(load_config(), args)


if __name__ == '__main__':
    sys.exit(main())

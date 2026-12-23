#!/usr/bin/env python3
"""Offline tests of hypercare.py. Linux only (fcntl, process groups): run in WSL or any
Linux box with python3, from this folder's parent:

    python3 tests/test_hypercare.py -v

Nothing here talks to Hetzner or Docker: a fake Hetzner API runs in a thread (fake token), and fake `docker`
and `systemctl` scripts stand in for the real ones. The fake harness prints the lines the real harness prints
("=== step ===", "Wrote 1 row(s) -> <csv>") and writes a one-row CSV with a `valid` column.
"""
import http.server
import json
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
HC = os.path.join(os.path.dirname(HERE), 'hypercare.py')
sys.path.insert(0, os.path.dirname(HERE))
import hypercare  # noqa: E402

TOKEN = 'fake-token-for-tests'


class FakeHetzner(http.server.BaseHTTPRequestHandler):
    servers = {}
    calls = []

    def log_message(self, *a):
        pass

    def _auth(self):
        if self.headers.get('Authorization') != 'Bearer ' + TOKEN:
            self.send_response(401); self.end_headers(); self.wfile.write(b'{"error":"unauthorized"}')
            return False
        return True

    def _send(self, obj, code=200):
        b = json.dumps(obj).encode()
        self.send_response(code); self.send_header('Content-Type', 'application/json'); self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        FakeHetzner.calls.append(('GET', self.path))
        if not self._auth():
            return
        from urllib.parse import urlparse, parse_qs, unquote
        q = parse_qs(urlparse(self.path).query)
        sel = unquote(q.get('label_selector', [''])[0])
        pairs = [x.split('=', 1) for x in sel.split(',') if x]
        out = [s for s in FakeHetzner.servers.values() if all(s['labels'].get(k) == v for k, v in pairs)]
        self._send({'servers': out, 'meta': {'pagination': {'next_page': None}}})

    def do_DELETE(self):
        FakeHetzner.calls.append(('DELETE', self.path))
        if not self._auth():
            return
        sid = int(self.path.rsplit('/', 1)[1])
        FakeHetzner.servers.pop(sid, None)
        self._send({'action': {'id': 1, 'status': 'running'}})

    def do_PUT(self):
        n = int(self.headers.get('Content-Length', 0))
        body = json.loads(self.rfile.read(n) or b'{}')
        FakeHetzner.calls.append(('PUT', self.path, body))
        if not self._auth():
            return
        sid = int(self.path.rsplit('/', 1)[1])
        FakeHetzner.servers[sid]['labels'] = body['labels']
        self._send({'server': FakeHetzner.servers[sid]})


def rig(include_foreign=True):
    base = {'project': 'provenance-index-sealing', 'rig': 'pav2mh'}
    s = {}
    for i, (name, role, ip) in enumerate([('pav2mh-service', 'service', '10.0.0.2'), ('pav2mh-worker-1', 'worker', '10.0.0.3'),
                                          ('pav2mh-worker-2', 'worker', '10.0.0.4'), ('pav2mh-worker-3', 'worker', '10.0.0.5'),
                                          ('pav2mh-driver', 'driver', '10.0.0.6')], start=101):
        s[i] = {'id': i, 'name': name, 'labels': dict(base, role=role), 'private_net': [{'ip': ip}],
                'server_type': {'name': 'ccx23'}}
    if include_foreign:  # another server in the project that must never be touched
        s[900] = {'id': 900, 'name': 'unrelated', 'labels': {'rig': 'other'}, 'private_net': [], 'server_type': {'name': 'cx22'}}
        s[901] = {'id': 901, 'name': 'half-labelled', 'labels': {'rig': 'pav2mh'}, 'private_net': [], 'server_type': {'name': 'cx22'}}
    return s


FAKE_DOCKER = r'''#!/usr/bin/env python3
import json, os, sys, time, signal
st = os.environ['FAKE_DIR']
argv = sys.argv[1:]
with open(os.path.join(st, 'docker-calls.log'), 'a') as f: f.write(json.dumps(argv) + '\n')
if argv[:2] == ['rm', '-f']:
    pf = os.path.join(st, 'harness.pid')
    if os.path.exists(pf):
        try: os.killpg(int(open(pf).read()), signal.SIGKILL)
        except OSError: pass
        os.remove(pf)
    sys.exit(0)
if argv[:2] == ['image', 'inspect']: sys.exit(0)
if argv[0] == 'compose':
    ps = argv[-1]
    plan = json.load(open(os.path.join(st, 'plan.json')))
    key = next((k for k in plan if k in ps), None)
    cnt_f = os.path.join(st, 'count-%s' % (key or 'none').replace(' ', '_'))
    n = int(open(cnt_f).read()) if os.path.exists(cnt_f) else 0
    open(cnt_f, 'w').write(str(n + 1))
    acts = plan.get(key, ['ok'])
    act = acts[min(n, len(acts) - 1)]
    open(os.path.join(st, 'harness.pid'), 'w').write(str(os.getpgrp()))
    print('=== scenario=method rig=multihost rep 1 runId=x ===', flush=True)
    print('=== Rep 1 : resetting infrastructure ===', flush=True)
    if act == 'hang':
        time.sleep(300)
    time.sleep(float(os.environ.get('FAKE_RUN_SEC', '0.3')))
    if act == 'fail':
        print('HYPERCARE_HARNESS_ERROR: boom', flush=True); sys.exit(1)
    out = os.path.join(os.environ['FAKE_WORK'], 'out'); os.makedirs(out, exist_ok=True)
    name = 'results-%d-%d.csv' % (os.getpid(), n)
    with open(os.path.join(out, name), 'w') as f:
        f.write('scenario,valid,valid_reason\nmethod,%s,%s\n' % ('False' if act == 'invalid' else 'True', 'steal' if act == 'invalid' else 'ok'))
    print('Wrote 1 row(s) -> /work/out/%s' % name, flush=True)
    sys.exit(0)
sys.exit(0)
'''

FAKE_SYSTEMCTL = r'''#!/usr/bin/env python3
import json, os, sys
st = os.environ['FAKE_DIR']
with open(os.path.join(st, 'systemctl-calls.log'), 'a') as f: f.write(json.dumps(sys.argv[1:]) + '\n')
if sys.argv[1] == 'is-active':
    active = os.path.exists(os.path.join(st, 'active-' + sys.argv[2]))
    print('active' if active else 'inactive'); sys.exit(0 if active else 3)
if sys.argv[1] == 'stop':
    try: os.remove(os.path.join(st, 'active-' + sys.argv[2]))
    except FileNotFoundError: pass
sys.exit(0)
'''


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeHetzner)
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()
        cls.api = 'http://127.0.0.1:%d/v1' % cls.httpd.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='hc-test-')
        self.state = os.path.join(self.tmp, 'state')
        self.fake = os.path.join(self.tmp, 'fake')
        self.work = os.path.join(self.tmp, 'work')
        for d in (self.state, self.fake, self.work):
            os.makedirs(d)
        for name, body in (('docker', FAKE_DOCKER), ('systemctl', FAKE_SYSTEMCTL)):
            fp = os.path.join(self.fake, name)
            with open(fp, 'w') as f:
                f.write(body)
            os.chmod(fp, 0o755)
        self.token = os.path.join(self.tmp, 'token')
        with open(self.token, 'w') as f:
            f.write(TOKEN + '\n')
        with open(os.path.join(self.state, 't0'), 'w') as f:
            f.write('%d\n' % time.time())
        self.plan({})
        FakeHetzner.servers = rig()
        FakeHetzner.calls = []
        self.env = dict(os.environ, HC_CONFIG=os.path.join(self.tmp, 'none.env'), HC_STATE_DIR=self.state,
                        HC_TOKEN_FILE=self.token, HC_HCLOUD_API=self.api, HC_METADATA_URL='http://127.0.0.1:9/none',
                        HC_DRIVER_SERVER_ID='105', HC_DOCKER_BIN=os.path.join(self.fake, 'docker'),
                        HC_SYSTEMCTL=os.path.join(self.fake, 'systemctl'), HC_WORK_ROOT=self.work,
                        HC_RUN_OVERHEAD_MIN='1', HC_STOP_GRACE_SEC='2', HC_AUTO_DESTROY='1', FAKE_DIR=self.fake, FAKE_WORK=self.work)

    def plan(self, plan):
        with open(os.path.join(self.fake, 'plan.json'), 'w') as f:
            json.dump(plan, f)

    def queue(self, text):
        with open(os.path.join(self.state, 'queue.txt'), 'w') as f:
            f.write(textwrap.dedent(text))

    def hc(self, *args, timeout=60, check=False):
        r = subprocess.run([sys.executable, HC] + list(args), env=self.env, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=timeout)
        if check and r.returncode != 0:
            self.fail('hypercare %s -> %d\n%s' % (args, r.returncode, r.stdout.decode()))
        return r.returncode, r.stdout.decode()

    def rs(self, rid):
        with open(os.path.join(self.state, 'runs', rid, 'state.json')) as f:
            return json.load(f)

    def deleted(self):
        return sorted(int(c[1].rsplit('/', 1)[1]) for c in FakeHetzner.calls if c[0] == 'DELETE')

    def set_active(self, unit, on=True):
        fp = os.path.join(self.fake, 'active-' + unit)
        if on:
            open(fp, 'w').close()
        elif os.path.exists(fp):
            os.remove(fp)


COMMON = '* -ServiceAddr 10.0.0.2 -WorkerAddrs 10.0.0.3,10.0.0.4 -OutDir /work/out\n'


class TestQueueParse(unittest.TestCase):
    def test_valid(self):
        c, runs, err = hypercare.parse_queue(COMMON + 'a -Scenario method -Minutes 10 -Reps 1 -FirstRep 1\nb -Scenario polled -Reps 1 -FirstRep 2\n')
        self.assertEqual(err, [])
        self.assertEqual([r['id'] for r in runs], ['a', 'b'])
        self.assertEqual([r['minutes'] for r in runs], [10, 13])
        self.assertIn('-WorkerAddrs 10.0.0.3,10.0.0.4', runs[0]['full_args'])

    def test_errors(self):
        _, _, err = hypercare.parse_queue(COMMON + textwrap.dedent('''\
            a -Scenario method -Reps 3 -FirstRep 1
            b -Scenario method -Reps 1
            a -Scenario method -Reps 1 -FirstRep 1
            c -Scenario method -Reps 1 -FirstRep 1 -OutDir /x
            !bad line
            '''))
        text = '\n'.join(err)
        for needle in ('run a: needs exactly "-Reps 1"', 'run b: needs exactly one "-FirstRep', 'duplicate run id a',
                       'run c: parameter(s) given twice', '-outdir', 'line 6'):
            self.assertIn(needle, text)

    def test_harness_command_no_shell(self):
        cfg = hypercare.load_config()
        cmd = hypercare.harness_command(cfg, "-Scenario method -DriverMachine 'CPX42, 8 shared vCPU'")
        self.assertEqual(cmd[:4], [cfg['DOCKER_BIN'], 'compose', '-f', cfg['COMPOSE_FILE']])
        self.assertIn('--name', cmd)
        self.assertIn("-DriverMachine 'CPX42, 8 shared vCPU'", cmd[-1])
        self.assertTrue(cmd[-1].endswith('exit 0'))


class TestRunner(Base):
    def test_queue_runs_rerun_once_and_tears_down(self):
        self.queue(COMMON + 'r1 -Scenario method -Minutes 1 -Reps 1 -FirstRep 1\n'
                            'r2 -Scenario method -Minutes 1 -Reps 1 -FirstRep 2\n'
                            'r3 -Scenario method -Minutes 1 -Reps 1 -FirstRep 3\n'
                            'r4 -Scenario method -Minutes 1 -Reps 1 -FirstRep 4\n')
        self.plan({'-FirstRep 2': ['fail', 'ok'], '-FirstRep 3': ['fail', 'fail'], '-FirstRep 4': ['invalid']})
        rc, out = self.hc('run-queue')
        self.assertEqual(rc, 0, out)
        self.assertEqual([a['outcome'] for a in self.rs('r1')['attempts']], ['done'])
        self.assertEqual([a['outcome'] for a in self.rs('r2')['attempts']], ['void-error', 'done'])
        self.assertEqual([a['outcome'] for a in self.rs('r3')['attempts']], ['void-error', 'void-error'])
        r4 = self.rs('r4')['attempts'][0]
        self.assertEqual((r4['outcome'], r4['valid'], r4['valid_reason']), ('done', 'False', 'steal'))
        fin = json.load(open(os.path.join(self.state, 'queue-finished.json')))
        self.assertEqual(fin['runs'], {'r1': 'done', 'r2': 'done', 'r3': 'gave-up', 'r4': 'done'})
        # teardown at queue end: the 4 cluster machines, never the driver or a foreign server
        self.assertEqual(self.deleted(), [101, 102, 103, 104])
        self.assertTrue(os.path.exists(os.path.join(self.state, 'cluster-destroyed.json')))
        self.assertIn(105, FakeHetzner.servers)
        self.assertIn(900, FakeHetzner.servers)
        self.assertIn(901, FakeHetzner.servers)
        # a second start does nothing more
        rc, out = self.hc('run-queue')
        self.assertEqual(rc, 0)
        self.assertEqual(len(self.rs('r1')['attempts']), 1)
        _, st = self.hc('status')
        self.assertIn('cluster: destroyed', st)
        self.assertIn('r3                       gave-up  void x2 (error,error)', st)
        self.assertIn('valid=False (steal)', st)

    def test_cutoff_by_kill_then_resume(self):
        """SIGKILL of the runner while the harness runs (a crash; a reboot kills both): the restarted runner
        removes the leftover harness container, marks the attempt void-cutoff and runs it once more."""
        self.queue(COMMON + 'a -Scenario method -Minutes 1 -Reps 1 -FirstRep 1\nb -Scenario method -Minutes 1 -Reps 1 -FirstRep 2\n')
        self.plan({'-FirstRep 1': ['ok'], '-FirstRep 2': ['hang', 'ok']})
        pr = subprocess.Popen([sys.executable, HC, 'run-queue'], env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                if self.rs('b')['attempts'][-1]['outcome'] == 'running' and os.path.exists(os.path.join(self.fake, 'harness.pid')):
                    break
            except (FileNotFoundError, IndexError, ValueError):
                pass
            time.sleep(0.2)
        else:
            self.fail('run b never started')
        time.sleep(0.5)
        pr.kill(); pr.wait()
        hang_pgid = int(open(os.path.join(self.fake, 'harness.pid')).read())
        os.killpg(hang_pgid, 0)  # the orphan harness is still alive, as a container would be
        _, st = self.hc('status')
        self.assertIn('now: b attempt 1', st)
        rc, out = self.hc('run-queue')
        self.assertEqual(rc, 0, out)
        with self.assertRaises(ProcessLookupError):
            os.killpg(hang_pgid, 0)
        atts = self.rs('b')['attempts']
        self.assertEqual([a['outcome'] for a in atts], ['void-cutoff', 'done'])
        self.assertIn('runner was not there', atts[0]['note'])
        self.assertEqual([a['outcome'] for a in self.rs('a')['attempts']], ['done'])

    def test_sigterm_marks_void_stopped(self):
        self.queue(COMMON + 'a -Scenario method -Minutes 1 -Reps 1 -FirstRep 1\n')
        self.plan({'-FirstRep 1': ['hang', 'ok']})
        self.env['HC_TEARDOWN_ON_QUEUE_END'] = '0'
        pr = subprocess.Popen([sys.executable, HC, 'run-queue'], env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            if os.path.exists(os.path.join(self.fake, 'harness.pid')):
                break
            time.sleep(0.1)
        time.sleep(0.5)
        pr.send_signal(signal.SIGTERM)
        self.assertEqual(pr.wait(timeout=30), 0)
        self.assertEqual(self.rs('a')['attempts'][0]['outcome'], 'void-stopped')
        rc, _ = self.hc('run-queue')
        self.assertEqual([a['outcome'] for a in self.rs('a')['attempts']], ['void-stopped', 'done'])
        self.assertEqual(self.deleted(), [])

    def test_not_enough_time(self):
        self.queue(COMMON + 'a -Scenario method -Minutes 10 -Reps 1 -FirstRep 1\nb -Scenario method -Minutes 300 -Reps 1 -FirstRep 2\n')
        self.env['HC_FAKE'] = '1'
        rc, out = self.hc('run-queue')
        self.assertEqual(rc, 0, out)
        fin = json.load(open(os.path.join(self.state, 'queue-finished.json')))
        self.assertIn('not enough time: b needs about 301 min', fin['reason'])
        self.assertEqual(fin['runs'], {'a': 'done', 'b': 'pending'})
        self.assertEqual(self.deleted(), [101, 102, 103, 104])

    def test_bad_queue_exit_2(self):
        self.queue('a -Scenario method -Reps 2 -FirstRep 1\n')
        rc, out = self.hc('run-queue')
        self.assertEqual(rc, 2, out)


class TestAutoDestroyOff(Base):
    """The default: no API call at all."""
    def setUp(self):
        super().setUp()
        del self.env['HC_AUTO_DESTROY']
        os.remove(self.token)

    def test_queue_end_and_guard_touch_nothing(self):
        self.queue(COMMON + 'a -Scenario method -Minutes 400 -Reps 1 -FirstRep 1\n')  # longer than the 220-min TTL
        rc, out = self.hc('run-queue')
        self.assertEqual(rc, 0, out)
        self.assertEqual([x['outcome'] for x in self.rs('a')['attempts']], ['done'])
        self.hc('set-ttl', '--cluster-min', '0', '--driver-min', '0', check=True)
        rc, out = self.hc('guard')
        self.assertIn('auto-destroy is off', out)
        self.assertEqual(FakeHetzner.calls, [])
        _, st = self.hc('status')
        self.assertIn('auto-destroy: OFF', st)
        self.assertNotIn('NOT ARMED', st)


class TestGuard(Base):
    def test_unarmed(self):
        os.remove(self.token)
        rc, out = self.hc('guard')
        self.assertEqual(rc, 0)
        self.assertIn('NOT ARMED', out)
        self.assertEqual(FakeHetzner.calls, [])
        _, st = self.hc('status')
        self.assertIn('!! NOT ARMED', st)

    def test_before_deadline_nothing(self):
        self.hc('guard', check=True)
        self.assertEqual(self.deleted(), [])

    def test_dry_run_lists_cluster_only(self):
        self.env['HC_CLUSTER_TTL_MIN'] = '0'
        rc, out = self.hc('guard', '--dry-run')
        self.assertEqual(self.deleted(), [])
        for n in ('service', 'worker-1', 'worker-2', 'worker-3'):
            self.assertIn('would delete pav2mh-%s' % n, out)
        self.assertIn('would keep: pav2mh-driver', out)
        self.assertNotIn('unrelated', out)

    def test_cluster_deadline_then_driver_deadline(self):
        self.set_active('pav2mh-queue.service')
        self.hc('set-ttl', '--cluster-min', '0', check=True)  # "fire the timer early"
        self.hc('guard', check=True)
        self.assertEqual(self.deleted(), [101, 102, 103, 104])
        calls = open(os.path.join(self.fake, 'systemctl-calls.log')).read()
        self.assertIn('["stop", "pav2mh-queue.service"]', calls)
        self.hc('guard', check=True)  # idempotent
        self.assertEqual(self.deleted(), [101, 102, 103, 104])
        self.hc('set-ttl', '--driver-min', '0', check=True)
        self.hc('guard', check=True)
        self.assertEqual(self.deleted(), [101, 102, 103, 104, 105])
        self.assertIn(900, FakeHetzner.servers)
        self.assertIn(901, FakeHetzner.servers)

    def test_retry_when_api_down(self):
        self.env['HC_CLUSTER_TTL_MIN'] = '0'
        self.env['HC_HCLOUD_API'] = 'http://127.0.0.1:9/v1'
        self.hc('guard')
        gs = json.load(open(os.path.join(self.state, 'guard', 'state.json')))
        self.assertIn('Connection refused', gs['error'])
        self.assertFalse(os.path.exists(os.path.join(self.state, 'cluster-destroyed.json')))
        self.env['HC_HCLOUD_API'] = self.api
        self.hc('guard', check=True)
        self.assertEqual(self.deleted(), [101, 102, 103, 104])

    def test_wrong_token_refused(self):
        with open(self.token, 'w') as f:
            f.write('wrong')
        self.env['HC_CLUSTER_TTL_MIN'] = '0'
        self.hc('guard')
        self.assertIn('401', json.load(open(os.path.join(self.state, 'guard', 'state.json')))['error'])
        self.assertEqual(self.deleted(), [])

    def test_empty_selector_refused(self):
        self.env['HC_CLUSTER_TTL_MIN'] = '0'
        self.env['HC_RIG_LABEL'] = ''
        self.hc('guard')
        self.assertIn('refusing', json.load(open(os.path.join(self.state, 'guard', 'state.json')))['error'])
        self.assertEqual(FakeHetzner.calls, [])

    def test_allow_driver_delete(self):
        out_dir = os.path.join(self.work, 'results', 'c1')
        os.makedirs(out_dir)
        with open(os.path.join(out_dir, 'results.csv'), 'w') as f:
            f.write('a,b\n1,2\n')
        self.env['HC_DRIVER_DELETE_GRACE_MIN'] = '0'
        _, out = self.hc('manifest', '--json')
        m = json.loads(out)
        self.assertIn(os.path.join(out_dir, 'results.csv'), [x['path'] for x in m['files']])
        rc, out = self.hc('allow-driver-delete', '0' * 64)
        self.assertEqual(rc, 4)
        self.hc('allow-driver-delete', m['hash'], check=True)
        self.hc('guard', check=True)  # cluster not destroyed yet: no driver delete
        self.assertEqual(self.deleted(), [])
        self.hc('destroy-cluster', '--yes', check=True)
        self.assertEqual(self.deleted(), [101, 102, 103, 104])
        with open(os.path.join(out_dir, 'late.log'), 'w') as f:  # a result appears after the check
            f.write('x')
        self.hc('guard', check=True)
        self.assertEqual(self.deleted(), [101, 102, 103, 104])
        self.assertTrue(os.path.exists(os.path.join(self.state, 'driver-delete-allowed.void.json')))
        _, out = self.hc('manifest', '--json')
        self.hc('allow-driver-delete', json.loads(out)['hash'], check=True)
        self.set_active('pav2mh-queue.service')
        self.hc('guard', check=True)  # queue still active: wait
        self.assertEqual(self.deleted(), [101, 102, 103, 104])
        self.set_active('pav2mh-queue.service', False)
        self.hc('guard', check=True)
        self.assertEqual(self.deleted(), [101, 102, 103, 104, 105])

    def test_pack_refuses_outside(self):
        out_dir = os.path.join(self.state, 'runs', 'a')
        os.makedirs(out_dir)
        with open(os.path.join(out_dir, 'attempt-1.log'), 'w') as f:
            f.write('log')
        lst = os.path.join(self.tmp, 'list')
        with open(lst, 'w') as f:
            f.write(os.path.join(out_dir, 'attempt-1.log') + '\n' + self.token + '\n')
        tar = os.path.join(self.tmp, 'x.tar')
        rc, out = self.hc('pack', lst, tar)
        self.assertIn('packed 1 file(s)', out)
        self.assertIn('skipped', out)
        import tarfile
        self.assertEqual(len(tarfile.open(tar).getnames()), 1)


if __name__ == '__main__':
    unittest.main()

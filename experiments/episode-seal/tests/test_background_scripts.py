"""Runs the PowerShell background scripts of the episode-seal experiment against a fake OpenSearch and a fake
Flink REST API (no stack).

Watch-DetailedIndices.ps1, Poll-CountRollover.ps1, Close-IdleEpisodes.ps1 and Watch-FlinkJob.ps1 each run for a
few seconds against an in-process HTTP server that answers the calls they make with the shapes OpenSearch 2.15
and Flink use, while the test adds documents. Skipped when neither `pwsh` nor Windows `powershell` is on the PATH.

    python -m unittest test_background_scripts
"""
import csv
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.dirname(HERE)
PS = shutil.which('pwsh') or shutil.which('powershell')


class FakeStore:
    def __init__(self):
        self.lock = threading.Lock()
        self.ix = {}            # name -> dict(docs, total, segs, block)
        self.alias = 'provenance-detailed-write'
        self.write_index = None
        self.calls = []

    def create(self, name, write=False):
        self.ix[name] = {'docs': 0, 'total': 0, 'segs': 0, 'block': False}
        if write:
            self.write_index = name

    def add(self, name, n):
        with self.lock:
            i = self.ix[name]
            if i['block']:
                return False
            i['docs'] += n; i['total'] += n; i['segs'] += 1
            return True

    def match(self, pattern):
        rx = re.compile('^' + re.escape(pattern).replace('\\*', '.*') + '$')
        names = [n for n in self.ix if rx.match(n)]
        if pattern == self.alias:
            names = list(self.ix) if self.write_index else []
        return names


def make_handler(store):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def reply(self, code, obj):
            b = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def body(self):
            n = int(self.headers.get('Content-Length') or 0)
            return json.loads(self.rfile.read(n) or b'{}') if n else {}

        def do_GET(self):
            path = self.path.split('?')[0]
            store.calls.append(('GET', path))
            parts = [p for p in path.split('/') if p]
            if parts[0] == 'jobs':                 # fake Flink REST for Watch-FlinkJob.ps1
                n = len([c for c in store.calls if c[1].endswith('/checkpoints')])
                if len(parts) == 2:
                    return self.reply(200, {'jid': parts[1], 'state': 'RUNNING'})
                ck = {'id': n, 'status': 'COMPLETED', 'trigger_timestamp': 1000 * n, 'latest_ack_timestamp': 1000 * n + 250,
                      'end_to_end_duration': 250, 'checkpointed_size': 10}
                return self.reply(200, {'counts': {'completed': n, 'failed': 0, 'in_progress': 0, 'restored': 0, 'total': n},
                                        'latest': {'completed': ck, 'failed': None, 'restored': None, 'savepoint': None},
                                        'history': [ck]})
            with store.lock:
                if parts[0] == '_alias':
                    if not store.write_index:
                        return self.reply(404, {'error': 'alias missing', 'status': 404})
                    return self.reply(200, {n: {'aliases': {store.alias: {'is_write_index': n == store.write_index}}} for n in store.ix})
                names = store.match(parts[0])
                if parts[1] == '_stats':
                    return self.reply(200, {'indices': {n: {'primaries': {
                        'docs': {'count': store.ix[n]['docs'], 'deleted': 0},
                        'indexing': {'index_total': store.ix[n]['total'], 'index_failed': 0},
                        'segments': {'count': store.ix[n]['segs']}, 'store': {'size_in_bytes': 1000 * store.ix[n]['docs']}}} for n in names}})
                if parts[1] == '_settings':
                    return self.reply(200, {n: {'settings': ({'index.blocks.write': 'true'} if store.ix[n]['block'] else {'index.number_of_shards': '1'})} for n in names})
            self.reply(400, {'error': 'unexpected %s' % path})

        def do_POST(self):
            path = self.path.split('?')[0]
            store.calls.append(('POST', path))
            parts = [p for p in path.split('/') if p]
            b = self.body()
            with store.lock:
                if parts[1] == '_refresh':
                    return self.reply(200, {'_shards': {}})
                if parts[1] == '_rollover':
                    old = store.write_index
                    md = b['conditions']['max_docs']
                    met = store.ix[old]['docs'] >= md
                    if met:
                        new = 'provenance-detailed-%06d' % (int(old.split('-')[-1]) + 1)
                        store.create(new, write=True)
                    return self.reply(200, {'rolled_over': met, 'old_index': old, 'new_index': new if met else old,
                                            'conditions': {'[max_docs: %d]' % md: met}})
                if parts[1] == '_forcemerge':
                    store.ix[parts[0]]['segs'] = 1
                    return self.reply(200, {'_shards': {}})
            self.reply(400, {'error': 'unexpected %s' % path})

        def do_PUT(self):
            path = self.path.split('?')[0]
            store.calls.append(('PUT', path))
            parts = [p for p in path.split('/') if p]
            b = self.body()
            with store.lock:
                if parts[1] == '_settings':
                    store.ix[parts[0]]['block'] = bool(b.get('index.blocks.write'))
                    return self.reply(200, {'acknowledged': True})
            self.reply(400, {'error': 'unexpected %s' % path})
    return H


def now_ms():
    return int(time.time() * 1000)


@unittest.skipUnless(PS, 'no PowerShell on PATH')
class BackgroundScriptTests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp(prefix='es-bg-')
        self.store = FakeStore()
        self.srv = ThreadingHTTPServer(('127.0.0.1', 0), make_handler(self.store))
        self.url = 'http://127.0.0.1:%d' % self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        shutil.rmtree(self.d, ignore_errors=True)

    def run_ps(self, script, args, seconds):
        until = now_ms() + seconds * 1000
        cmd = [PS, '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', os.path.join(SCRIPTS, script)] + args + ['-UntilEpochMs', str(until)]
        return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def test_sampler_and_count_poller(self):
        self.store.create('provenance-detailed-000001', write=True)
        samples = os.path.join(self.d, 'samples.csv')
        actions = os.path.join(self.d, 'outside.jsonl')
        p1 = self.run_ps('Watch-DetailedIndices.ps1', ['-OpenSearch', self.url, '-OutFile', samples], 12)
        p2 = self.run_ps('Poll-CountRollover.ps1', ['-OpenSearch', self.url, '-OutFile', actions, '-MaxDocs', '3000'], 12)
        time.sleep(3)
        for _ in range(3):                      # three "windows" of 1 500 documents, 2 s apart
            self.store.add(self.store.write_index, 1500)
            time.sleep(2)
        out1, out2 = p1.communicate(timeout=60)[0], p2.communicate(timeout=60)[0]
        self.assertEqual(p1.returncode, 0, out1)
        self.assertEqual(p2.returncode, 0, out2)
        with open(samples, encoding='utf-8-sig') as f:
            rows = list(csv.DictReader(f))
        self.assertGreater(len(rows), 8)
        self.assertTrue(all(r['kind'] == 'sample' for r in rows), [r for r in rows if r['kind'] != 'sample'][:2])
        first = [r for r in rows if r['index'] == 'provenance-detailed-000001']
        self.assertEqual(first[-1]['blocks_write'], 'true')
        self.assertEqual(first[-1]['segments'], '1')
        self.assertEqual(first[-1]['is_write_index'], 'false')
        self.assertEqual(first[-1]['index_total'], '3000')
        ticks = sorted({int(r['t_ms']) for r in rows})
        # ticks on the second; a sleep can end a few ms early, so up to 50 ms before it is allowed
        self.assertTrue(all((t + 50) % 1000 < 450 for t in ticks), ticks[:5])
        with open(actions, encoding='utf-8-sig') as f:
            acts = [json.loads(l) for l in f if l.strip()]
        roll = [a for a in acts if a.get('action') == 'rollover']
        self.assertEqual(len(roll), 1, acts)
        self.assertEqual(roll[0]['old_index'], 'provenance-detailed-000001')
        self.assertLessEqual(roll[0]['t_ms'], roll[0]['block_done_ms'])
        self.assertLessEqual(roll[0]['block_done_ms'], roll[0]['merge_done_ms'])
        self.assertEqual(self.store.ix['provenance-detailed-000002']['docs'], 1500)

    def test_flink_poller(self):
        out = os.path.join(self.d, 'flink.jsonl')
        p = self.run_ps('Watch-FlinkJob.ps1', ['-FlinkRest', self.url, '-JobId', 'abc', '-OutFile', out, '-IntervalMs', '1000'], 5)
        o = p.communicate(timeout=60)[0]
        self.assertEqual(p.returncode, 0, o)
        with open(out, encoding='utf-8-sig') as f:
            recs = [json.loads(l) for l in f if l.strip()]
        self.assertGreaterEqual(len(recs), 3)
        self.assertEqual(recs[-1]['state'], 'RUNNING')
        self.assertEqual(recs[-1]['latest']['completed']['end_to_end_duration'], 250)
        self.assertEqual(len(recs[-1]['history']), 1)

    def test_idle_closer(self):
        self.store.create('provenance-detailed-000001', write=True)
        self.store.create('provenance-detailed-ep-1')
        self.store.create('provenance-detailed-ep-2')
        actions = os.path.join(self.d, 'outside.jsonl')
        p = self.run_ps('Close-IdleEpisodes.ps1', ['-OpenSearch', self.url, '-OutFile', actions, '-IdleSeconds', '3'], 12)
        time.sleep(3)
        self.store.add('provenance-detailed-ep-1', 1500)
        for _ in range(4):                      # episode 2 keeps writing every 2 s: never idle for 3 s
            time.sleep(2)
            self.store.add('provenance-detailed-ep-2', 100)
        out = p.communicate(timeout=60)[0]
        self.assertEqual(p.returncode, 0, out)
        with open(actions, encoding='utf-8-sig') as f:
            acts = [json.loads(l) for l in f if l.strip()]
        closes = [a for a in acts if a.get('action') == 'close']
        self.assertEqual([c['index'] for c in closes][:1], ['provenance-detailed-ep-1'], acts)
        c = closes[0]
        self.assertGreaterEqual(c['t_ms'] - c['last_change_ms'], 3000)
        self.assertTrue(self.store.ix['provenance-detailed-ep-1']['block'])
        self.assertEqual(self.store.ix['provenance-detailed-ep-1']['segs'], 1)
        self.assertFalse(self.store.ix['provenance-detailed-000001']['block'])   # never written: never closed


if __name__ == '__main__':
    unittest.main()

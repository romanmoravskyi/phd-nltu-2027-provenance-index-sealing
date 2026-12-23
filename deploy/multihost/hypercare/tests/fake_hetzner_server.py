#!/usr/bin/env python3
"""Fake Hetzner API for systemd-sim.sh: serves the 5-machine rig plus two foreign
servers on 127.0.0.1:<port>, token "fake-token-for-tests", and writes all calls so far to <calls file>."""
import http.server, json, sys
sys.path.insert(0, __import__('os').path.dirname(__import__('os').path.abspath(__file__)))
import test_hypercare as t

port, calls_file = int(sys.argv[1]), sys.argv[2]
t.FakeHetzner.servers = t.rig()


class Logged(t.FakeHetzner):
    def _send(self, obj, code=200):
        with open(calls_file, 'w') as f:
            json.dump(t.FakeHetzner.calls, f)
        super()._send(obj, code)


http.server.ThreadingHTTPServer(('127.0.0.1', port), Logged).serve_forever()

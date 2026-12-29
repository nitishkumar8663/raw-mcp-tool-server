"""Shared helpers for the subprocess-based tests."""

import json
import os
import select
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV = dict(os.environ, PYTHONPATH=str(ROOT))


class StdioClient:
    """Tiny scripted JSON-RPC client over a server subprocess."""

    def __init__(self, *extra_args):
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "rawmcp", *extra_args],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, bufsize=1,
            env=ENV, cwd=str(ROOT))
        self._next_id = 0

    def send_raw(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def recv(self, timeout=10):
        ready, _, _ = select.select([self.proc.stdout], [], [], timeout)
        if not ready:
            raise TimeoutError("no response from server")
        line = self.proc.stdout.readline()
        if not line:
            raise EOFError("server closed stdout")
        return json.loads(line)

    def request(self, method, params=None, msg_id=None):
        if msg_id is None:
            self._next_id += 1
            msg_id = self._next_id
        msg = {"jsonrpc": "2.0", "id": msg_id, "method": method}
        if params is not None:
            msg["params"] = params
        self.send_raw(json.dumps(msg))
        return self.recv()

    def notify(self, method, params=None):
        msg = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        self.send_raw(json.dumps(msg))

    def initialize(self, scopes=("read",), protocol="2025-06-18"):
        return self.request("initialize", {
            "protocolVersion": protocol,
            "capabilities": {},
            "clientInfo": {"name": "test-client", "version": "0.1.0"},
            "scopes": list(scopes),
        })

    def call(self, name, arguments=None):
        return self.request("tools/call", {
            "name": name, "arguments": arguments or {}})

    def close(self):
        self.proc.stdin.close()
        code = self.proc.wait(timeout=10)
        self.proc.stderr.read()
        return code


def call_text(resp):
    """Parse the text payload of a successful tools/call response."""
    return json.loads(resp["result"]["content"][0]["text"])

"""Lifecycle demo. Run from the project root::

    python demo/lifecycle_demo.py

Starts the server as a subprocess over stdio and drives a scripted
JSON-RPC client through the full lifecycle, twice:

Phase A: live mode (``python -m rawmcp``): initialize, tools/list,
read-only calls against the real Spark services (memory_recall,
dispatcher_status, dispatcher_route with dry_run=true). Each result
reports which backend answered it ("live" or "stub").

Phase B: stub mode (``python -m rawmcp --stub-only``): the permission
and validation legs, where a live call would mutate state. A read-only
client calling the write tool gets -32001; invalid arguments get
-32602; an unknown tool gets -32602; an admin client may then store;
a malformed frame gets -32700 and the server keeps serving; ping and
clean EOF shutdown close it out.

Writes a transcript of every raw JSON-RPC frame to demo/evidence.txt.
"""

from __future__ import annotations

import json
import os
import select
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = Path(__file__).resolve().parent / "evidence.txt"

ENV = dict(os.environ, PYTHONPATH=str(ROOT))
LINES = []


def log(direction, text):
    LINES.append(f"{direction} {text}")


class Client:
    """Minimal scripted JSON-RPC client over a server subprocess."""

    def __init__(self, argv):
        self.proc = subprocess.Popen(
            argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, bufsize=1, env=ENV,
            cwd=str(ROOT))
        self._next_id = 0

    def send(self, obj):
        line = json.dumps(obj, separators=(",", ":"))
        log(">>>", line)
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def recv(self, timeout=10):
        ready, _, _ = select.select([self.proc.stdout], [], [], timeout)
        if not ready:
            raise TimeoutError("no response from server within "
                               f"{timeout}s")
        line = self.proc.stdout.readline()
        if not line:
            raise EOFError("server closed stdout")
        log("<<<", line.rstrip("\n"))
        return json.loads(line)

    def request(self, method, params=None):
        self._next_id += 1
        msg = {"jsonrpc": "2.0", "id": self._next_id,
               "method": method}
        if params is not None:
            msg["params"] = params
        self.send(msg)
        return self.recv()

    def notify(self, method, params=None):
        msg = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        self.send(msg)

    def send_raw(self, line):
        log(">>>", line)
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def close(self):
        self.proc.stdin.close()
        code = self.proc.wait(timeout=10)
        err = self.proc.stderr.read()
        if err.strip():
            log("!!!", f"server stderr: {err.strip()}")
        return code


def check(name, condition, detail=""):
    status = "PASS" if condition else "FAIL"
    LINES.append(f"[{status}] {name}" + (f": {detail}" if detail else ""))
    if not condition:
        raise AssertionError(f"demo check failed: {name} {detail}")


def result_text(resp):
    """Extract the text payload of a tools/call result."""
    return json.loads(resp["result"]["content"][0]["text"])


def phase_a():
    LINES.append("== Phase A: live mode (python -m rawmcp) ==")
    client = Client([sys.executable, "-m", "rawmcp"])
    resp = client.request("initialize", {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "lifecycle-demo", "version": "0.1.0"},
        "scopes": ["read"],
    })
    check("initialize negotiates 2025-06-18",
          resp["result"]["protocolVersion"] == "2025-06-18",
          resp["result"]["protocolVersion"])
    check("capabilities advertise tools",
          "tools" in resp["result"]["capabilities"])
    client.notify("notifications/initialized")
    # A notification gets no response: the next line must be ping's.
    resp = client.request("ping")
    check("ping after notification returns {}",
          resp.get("result") == {})
    resp = client.request("tools/list")
    tools = resp["result"]["tools"]
    check("tools/list discovers 19 tools", len(tools) == 19,
          ", ".join(t["name"] for t in tools))
    check("every tool carries a JSON Schema",
          all("inputSchema" in t for t in tools))

    resp = client.request("tools/call", {
        "name": "memory_recall",
        "arguments": {"text": "Spark services", "top_k": 2}})
    payload = result_text(resp)
    LINES.append(f"    memory_recall backend: {payload['backend']}")
    check("memory_recall returns results",
          isinstance(payload.get("results"), list))

    resp = client.request("tools/call",
                          {"name": "dispatcher_status", "arguments": {}})
    payload = result_text(resp)
    LINES.append(f"    dispatcher_status backend: {payload['backend']}, "
                 f"dispatcher ok={payload['dispatcher'].get('ok')}, "
                 f"memory ok={payload['memory'].get('ok')}")
    check("dispatcher_status reports both services",
          "dispatcher" in payload and "memory" in payload)

    resp = client.request("tools/call",
                          {"name": "spark_status", "arguments": {}})
    payload = result_text(resp)
    LINES.append(f"    spark_status backend: {payload['backend']}, "
                 f"services up="
                 f"{sum(1 for s in payload['services'].values() if s['ok'])}"
                 f"/{len(payload['services'])}, "
                 f"gpu={payload['gpu'].get('temperature_c')}C, "
                 f"disk free={payload['disk'].get('free_gb')}GB")
    check("spark_status reports all six services",
          set(payload["services"]) == {"dispatcher", "memory", "tts",
                                       "gateway", "three_tier",
                                       "resource_manager"}
          and "gpu" in payload and "disk" in payload
          and "ram" in payload and "load" in payload
          and "uptime_seconds" in payload)

    resp = client.request("tools/call", {
        "name": "dispatcher_route",
        "arguments": {"text": "what time is it"}})
    payload = result_text(resp)
    LINES.append(f"    dispatcher_route backend: {payload['backend']}, "
                 f"route={payload.get('route')}, "
                 f"action={payload.get('action')}")
    check("dispatcher_route classifies the time question",
          payload.get("route") == "fast"
          and payload.get("action") == "time")
    code = client.close()
    check("clean EOF shutdown, exit 0", code == 0, f"exit {code}")


def phase_b():
    LINES.append("== Phase B: stub mode (python -m rawmcp --stub-only) ==")
    client = Client([sys.executable, "-m", "rawmcp", "--stub-only"])
    resp = client.request("initialize", {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "lifecycle-demo", "version": "0.1.0"},
        "scopes": ["read"],
    })
    check("read-only session initialised",
          resp["result"]["protocolVersion"] == "2025-06-18")

    resp = client.request("tools/call", {
        "name": "memory_store",
        "arguments": {"text": "must not store", "author": "demo"}})
    check("read-only client blocked from write tool (-32001)",
          resp.get("error", {}).get("code") == -32001,
          str(resp.get("error")))

    resp = client.request("tools/call", {
        "name": "memory_recall", "arguments": {"top_k": 5}})
    check("missing required arg rejected (-32602)",
          resp.get("error", {}).get("code") == -32602,
          str(resp.get("error")))

    resp = client.request("tools/call", {
        "name": "memory_recall",
        "arguments": {"text": "x", "top_k": 99}})
    check("out-of-range arg rejected (-32602)",
          resp.get("error", {}).get("code") == -32602)

    resp = client.request("tools/call", {
        "name": "does_not_exist", "arguments": {}})
    check("unknown tool rejected (-32602)",
          resp.get("error", {}).get("code") == -32602)

    resp = client.request("tools/call", {
        "name": "memory_recall",
        "arguments": {"text": "MCP scopes", "top_k": 1}})
    payload = result_text(resp)
    check("read tool works for read-only client (stub)",
          payload.get("backend") == "stub"
          and len(payload.get("results", [])) >= 1)

    resp = client.request("initialize", {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "lifecycle-demo", "version": "0.1.0"},
        "scopes": ["admin"],
    })
    resp = client.request("tools/call", {
        "name": "memory_store",
        "arguments": {"text": "stub-only demo note", "author": "demo"}})
    payload = result_text(resp)
    check("admin client may call the write tool (stub)",
          payload.get("backend") == "stub" and "id" in payload,
          str(payload))

    client.send_raw("{not json")
    resp = client.recv()
    check("malformed frame gets -32700 parse error",
          resp.get("error", {}).get("code") == -32700)
    resp = client.request("ping")
    check("server survives the bad frame (ping still answers)",
          resp.get("result") == {})

    code = client.close()
    check("clean EOF shutdown, exit 0", code == 0, f"exit {code}")


def main():
    phase_a()
    phase_b()
    LINES.append("== demo complete: all checks passed ==")
    EVIDENCE.write_text("\n".join(LINES) + "\n", encoding="utf-8")
    print("\n".join(LINES))
    print(f"\nEvidence written to {EVIDENCE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

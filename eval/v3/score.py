"""Score the frozen Raw MCP Tool Server eval set (v3, 115 cases).

Usage, from this directory (or via `evalkit ci <eval_dir>`):
    python3 score.py --split dev|holdout|all

Exit 0 only when every case in the split passes. Each frames case
spawns a fresh server subprocess (``python3 -m rawmcp --stub-only``),
feeds the frozen frames on stdin, and compares every response line
against the frozen expected values: ids, result payloads (tools/call
text payloads are parsed back to JSON and compared as objects),
error codes, exact error messages and exact validation error lists.
A case that produces fewer or more responses than expected fails.
CLI cases run the real ``python -m rawmcp`` command and check its
exit code. No live services are touched: --stub-only for every case.

Results are written to runs/results-<UTC stamp>.json, never edited.

A case input may carry "server_args": the exact argv for the server
process, replacing the default ["--stub-only"]. Used by the
down-service case, which runs the live backend against dead ports.
Expected call payloads may freeze a host-varying leaf as the string
"__ANY__", which matches any actual value (GPU temperature, disk,
RAM, load, uptime); every other value must match exactly.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

EVAL_DIR = Path(__file__).resolve().parent
PROJECT_DIR = EVAL_DIR.parent
ENV = dict(os.environ, PYTHONPATH=str(PROJECT_DIR))
TIMEOUT_S = 15


def load_set():
    with open(EVAL_DIR / "eval_set.json") as fh:
        return json.load(fh)["cases"]


def encode_frame(frame):
    if "raw" in frame:
        return frame["raw"]
    return json.dumps(frame["json"], ensure_ascii=False,
                      separators=(",", ":"))


def _matches(expected, actual):
    """Exact match, except the frozen string "__ANY__" matches any
    actual value. Dicts must have the same keys; lists the same
    length. Used only for tools/call text payloads."""
    if expected == "__ANY__":
        return True
    if isinstance(expected, dict) and isinstance(actual, dict):
        return (set(expected) == set(actual)
                and all(_matches(expected[k], actual[k])
                        for k in expected))
    if isinstance(expected, list) and isinstance(actual, list):
        return (len(expected) == len(actual)
                and all(_matches(e, a)
                        for e, a in zip(expected, actual)))
    return expected == actual


def compare_result(actual, expected, case_id):
    """Compare one success response. Returns a list of problems."""
    problems = []
    if actual.get("jsonrpc") != "2.0":
        problems.append(f"jsonrpc {actual.get('jsonrpc')!r} != '2.0'")
    if actual.get("id") != expected["id"]:
        problems.append(f"id {actual.get('id')!r} != {expected['id']!r}")
    want = expected["result"]
    got = actual.get("result")
    if got is None and "result" not in actual:
        return problems + ["no result in response"]
    # tools/call: the text payload is JSON; compare it parsed.
    if (isinstance(want, dict) and isinstance(got, dict)
            and "content" in want and "content" in got):
        want_text = want["content"][0]["text"]
        got_text = got["content"][0]["text"]
        if isinstance(want_text, dict):
            try:
                got_parsed = json.loads(got_text)
            except ValueError:
                return problems + ["call text is not valid JSON"]
            if not _matches(want_text, got_parsed):
                problems.append(f"call payload {got_parsed} != {want_text}")
            if got["content"][0].get("type") != "text":
                problems.append("call content type is not text")
            return problems
    if got != want:
        problems.append(f"result {got} != {want}")
    return problems


def compare_error(actual, expected, case_id):
    problems = []
    if actual.get("jsonrpc") != "2.0":
        problems.append(f"jsonrpc {actual.get('jsonrpc')!r} != '2.0'")
    if actual.get("id") != expected["id"]:
        problems.append(f"id {actual.get('id')!r} != {expected['id']!r}")
    err = actual.get("error")
    if not isinstance(err, dict):
        return problems + ["no error object in response"]
    want = expected["error"]
    if err.get("code") != want["code"]:
        problems.append(f"code {err.get('code')} != {want['code']}")
    if "message" in want and err.get("message") != want["message"]:
        problems.append(f"message {err.get('message')!r} "
                        f"!= {want['message']!r}")
    if "data_errors" in want:
        got_errors = (err.get("data") or {}).get("errors")
        if got_errors != want["data_errors"]:
            problems.append(f"data.errors {got_errors} "
                            f"!= {want['data_errors']}")
    return problems


def check_frames(case):
    inp, exp = case["input"], case["expected"]
    lines = [encode_frame(f) for f in inp["frames"]]
    payload = "\n".join(lines) + "\n"
    server_args = inp.get("server_args", ["--stub-only"])
    timeout = 30 if "server_args" in inp else TIMEOUT_S
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "rawmcp", *server_args],
            input=payload, capture_output=True, text=True,
            cwd=str(PROJECT_DIR), env=ENV, timeout=timeout)
    except subprocess.TimeoutExpired:
        return [f"server did not exit within {timeout}s"]
    problems = []
    if proc.returncode != 0:
        problems.append(f"server exited {proc.returncode}, want 0")
    out_lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    try:
        responses = [json.loads(ln) for ln in out_lines]
    except ValueError as exc:
        return problems + [f"server output is not JSON lines: {exc}"]
    want = exp["responses"]
    if len(responses) != len(want):
        problems.append(f"{len(responses)} responses, want {len(want)}: "
                        f"{responses}")
        return problems
    for i, (actual, expected) in enumerate(zip(responses, want)):
        if "result" in expected:
            problems += [f"response {i}: {p}" for p in
                         compare_result(actual, expected, case["id"])]
        else:
            problems += [f"response {i}: {p}" for p in
                         compare_error(actual, expected, case["id"])]
    return problems


def check_cli(case):
    inp, exp = case["input"]["cli"], case["expected"]
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "rawmcp", *inp["args"]],
            input=inp.get("stdin", ""), capture_output=True, text=True,
            cwd=str(PROJECT_DIR), env=ENV, timeout=TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return ["server did not exit within 15s"]
    if proc.returncode != exp["exit_code"]:
        return [f"exit {proc.returncode} != {exp['exit_code']}: "
                f"stderr={proc.stderr.strip()[:200]}"]
    return []


def run_split(cases, split):
    selected = [c for c in cases if split == "all" or c["split"] == split]
    results = []
    for case in selected:
        try:
            if case["kind"] == "cli":
                problems = check_cli(case)
            else:
                problems = check_frames(case)
        except Exception as exc:  # noqa: BLE001 - a crashing case fails
            problems = [f"scorer crashed: {type(exc).__name__}: {exc}"]
        ok = not problems
        results.append({"id": case["id"], "kind": case["kind"],
                        "split": case["split"], "ok": ok,
                        "problems": problems})
        print(("PASS " if ok else "FAIL ") + case["id"]
              + ("" if ok else ": " + "; ".join(problems)))
    passed = sum(1 for r in results if r["ok"])
    return results, passed, len(results)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--split", choices=["dev", "holdout", "all"],
                        default="all")
    args = parser.parse_args(argv)
    cases = load_set()
    results, passed, total = run_split(cases, args.split)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
    runs_dir = EVAL_DIR / "runs"
    runs_dir.mkdir(exist_ok=True)
    out_path = runs_dir / f"results-{stamp}.json"
    out_path.write_text(json.dumps(
        {"split": args.split, "passed": passed, "total": total,
         "verdict": "GO" if passed == total else "NO-GO",
         "cases": results}, indent=2) + "\n")
    print(f"{args.split}: {passed}/{total} "
          f"{'GO' if passed == total else 'NO-GO'}  ({out_path.name})")
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())

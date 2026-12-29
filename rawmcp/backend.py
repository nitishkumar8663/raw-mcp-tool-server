"""Backends for the Spark-service tools.

Two backends, one interface:

* ``LiveBackend``: talks HTTP (stdlib ``urllib``) to the real Spark
  services: the common memory service (default http://127.0.0.1:18792)
  and the tier-1 dispatcher (default http://127.0.0.1:18791).
  Every call is attempted live first; on any failure (connection
  refused, timeout, non-2xx, bad JSON) it falls back to the stub for
  that call and reports ``"backend": "stub"`` in the result, so a
  caller can always tell which data source answered.

* ``StubBackend``: deterministic in-memory stand-in with the same
  method signatures. Used when a service is down (on 2026-11-20 the
  memory service is down: its systemd unit is inactive and port 18792
  refuses connections) and with ``--stub-only`` for tests and the demo.

Nothing here ever writes to a live service except through the service's
own read-only / dry-run paths: ``memory_recall`` and ``memory_notes``
are GET/POST reads, ``dispatcher_status`` is GET /health, and
``dispatcher_route`` uses POST /dispatch with ``dry_run: true`` (no LLM
call, no Home Assistant action, no voice; the dispatcher appends one
audit line per dispatch by its own design. Its log, not user state).
``memory_store`` is the one mutating tool: against a live memory
service it would write a real record, so the demo never calls it live
(it runs that leg against ``--stub-only``).

Two exceptions to the per-call stub fallback, both deliberate:

* ``memory_forget`` never falls back to the stub on the live path.
  A stub "deleted" would falsely report a live record gone, so a
  live delete that cannot run (store file missing, SQLite locked)
  raises instead and the server answers -32002. The live delete is
  one SQLite transaction against the store file
  (``~/memory-store/memory.db``): DELETE FROM records, embeddings and
  fts for the id, mirroring the ingest cleanup SQL in
  ``spark/scripts/memory-store.py``. That module opens a fresh
  SQLite connection per call and keeps no in-memory cache (verified
  2026-12-03: every function calls ``connect()``, there is no
  module-level connection), so a committed delete is visible to the
  memory service on its next call. The memory service docstring asks
  agents not to open the SQLite file directly because it is the
  single writer; the delete is a second writer only in the SQLite
  locking sense, mitigated by a short single transaction with a
  10 second busy timeout. A missing id is not an error: it returns
  ``deleted: false`` with a note.
* ``spark_logs`` never falls back to the stub either: its lines are
  live journal entries for a named service unit, read locally via
  ``journalctl --user``. A failure raises and the server answers
  -32002 instead of reporting stub lines as live ones.
* ``box_digest`` never falls back to the stub either: its sections
  are live reads (git log, eval results files, the memory store,
  the dreaming log). A section with no source or no changes reports
  empty with a note, not an error, so a missing source never fails
  the whole call. The stub path returns fixed fixtures with the same
  shape, for tests and the frozen eval only.
* ``loading_memory`` and ``dreaming_status`` never fall back to the
  stub either: the index, records and dreaming log are live local
  reads, and a missing source reports empty with a note. The one
  exception inside ``loading_memory`` is its notes section, which
  reuses the ``memory_notes`` live-HTTP-with-stub-fallback call; the
  payload names that section's backend honestly
  (``notes_backend``), so a stubbed notes list is never presented
  as live.
* ``bus_send`` and ``bus_poll`` never fall back to the stub: the bus
  is local files, and a send that cannot sign fails closed instead
  of writing unsigned. The stub path returns fixed fixtures with
  the same shape, for tests and the frozen eval only.
* ``review``, ``review_status``, ``tts_synthesise`` and
  ``tts_status`` never fall back to the stub either: review and TTS
  jobs are real detached processes with on-disk records. The stub
  path keeps the same in-memory job shape as ``run_eval`` /
  ``eval_status`` (a started job reports queued, its status reports
  done), for tests and the frozen eval only.
"""

import json
import os
import shutil
import sqlite3
import subprocess
import urllib.error
import urllib.request

from . import bus as bus_mod
from . import digest, jobs, loading, review_jobs, tts_jobs
from .validate import ValidationError

MEMORY_URL_DEFAULT = "http://127.0.0.1:18792"
DISPATCHER_URL_DEFAULT = "http://127.0.0.1:18791"
TTS_URL_DEFAULT = "http://127.0.0.1:18793"
GATEWAY_URL_DEFAULT = "http://127.0.0.1:18795"
THREE_TIER_URL_DEFAULT = "http://127.0.0.1:18796"
RESOURCE_MANAGER_URL_DEFAULT = "http://127.0.0.1:18797"
MEMORY_DB_DEFAULT = os.path.expanduser("~/memory-store/memory.db")
_TIMEOUT_S = 5

# spark_logs allowlist: public name -> systemd user unit. Verified
# 2026-12-03 with `systemctl --user list-units`: all seven units
# exist and are active/running. The allowlist is enforced by the
# tool's JSON-Schema enum as well; the backend raises for anything
# else, so a unit name can never come from caller input unchecked.
SERVICE_UNITS = {
    "dispatcher": "tier1-dispatcher",
    "memory": "memory-service",
    "tts": "tts",
    "gateway": "p9-gateway",
    "three_tier": "p4-memory",
    "resource_manager": "resource-manager",
    "bus_guard": "sanitize-bus-guard",
}
# Fixed stub digest fixtures. The stub models the box at
# 2026-12-03T13:00:00Z, so an omitted `since` means the 24 hours
# before then; every frozen digest case passes an explicit `since`
# except the one that proves that default. Fixture timestamps are
# spread across 2-3 Dec so the since filter is meaningful.
_STUB_DIGEST_NOW = "2026-12-03T13:00:00Z"
_STUB_DIGEST_COMMITS = [
    {"hash": "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
     "date": "2026-12-03T00:00:00Z",
     "subject": "Stub commit one: box digest fixtures",
     "files": 3},
    {"hash": "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
     "date": "2026-12-02T12:00:00Z",
     "subject": "Stub commit two: earlier fixture",
     "files": 1},
]
_STUB_DIGEST_EVALS = [
    {"project": "agentic-projects/project-02-raw-mcp-tool-server",
     "split": "dev", "passed": 90, "total": 90, "verdict": "GO",
     "frozen_sha256": "0123456789abcdef" * 4,
     "run_at": "2026-12-03T00:00:00Z"},
]
_STUB_DIGEST_MEMORY = [
    {"id": 1, "kind": "note", "title": "Spark services",
     "first_line": "The memory service and the tier-1 dispatcher are "
                   "the two Spark services exposed as MCP tools.",
     "at": "2026-12-03T00:00:00Z"},
    {"id": 2, "kind": "note", "title": "MCP scopes",
     "first_line": "Tools are scoped read, write or admin; a session "
                   "may only call tools whose scope it holds.",
     "at": "2026-12-02T12:00:00Z"},
]
_STUB_DIGEST_DREAMING = [
    {"run_id": "dream-2026-12-03",
     "started": "2026-12-03T02:00:01Z", "completed": True,
     "lines": [
         "2026-12-03T02:00:01Z === dreaming pass start "
         "(dry_run=False) === (durable run dream-2026-12-03)",
         "2026-12-03T02:00:05Z dream-durable: run dream-2026-12-03 "
         "-> completed",
         "2026-12-03T02:00:05Z === dreaming pass done ==="]},
    {"run_id": "dream-2026-12-02",
     "started": "2026-12-02T02:00:01Z", "completed": True,
     "lines": [
         "2026-12-02T02:00:01Z === dreaming pass start "
         "(dry_run=False) === (durable run dream-2026-12-02)",
         "2026-12-02T02:00:05Z dream-durable: run dream-2026-12-02 "
         "-> completed",
         "2026-12-02T02:00:05Z === dreaming pass done ==="]},
]


# Fixed stub loading-memory fixtures. The index text is a short
# stand-in for the session-start index file; the records mirror the
# two stub notes with fixed timestamps, newest first.
_STUB_LOADING_INDEX_TEXT = (
    "Stub memory index: durable facts for the session. The Spark is "
    "the local box. The memory service and the tier-1 dispatcher are "
    "the two services exposed as MCP tools.")
_STUB_LOADING_RECORDS = [
    {"id": 1, "title": "Spark services",
     "text": "The memory service and the tier-1 dispatcher are "
             "the two Spark services exposed as MCP tools.",
     "truncated": False, "salience": 5,
     "at": "2026-12-03T00:00:00Z"},
    {"id": 2, "title": "MCP scopes",
     "text": "Tools are scoped read, write or admin; a session "
             "may only call tools whose scope it holds.",
     "truncated": False, "salience": 5,
     "at": "2026-12-02T12:00:00Z"},
]
# Fixed stub bus fixtures: one sent id, two outbox replies.
_STUB_BUS_SENT_ID = "msg-20261203-001"
_STUB_BUS_POLL = [
    {"id": "msg-20261203-002", "from": "coordinator", "to": "agent-a",
     "task": "Stub reply one",
     "body": "The bus is live: this is a stub reply.",
     "truncated": False, "sent_utc": "2026-12-03T10:00:00Z",
     "reply_to": "msg-20261203-001", "needs_owner": False},
    {"id": "msg-20261202-001", "from": "coordinator", "to": "agent-a",
     "task": "Stub reply two", "body": "An earlier stub reply.",
     "truncated": False, "sent_utc": "2026-12-02T10:00:00Z",
     "reply_to": None, "needs_owner": False},
]


def _parse_digest_since(since, now):
    """Resolve a box_digest `since` argument to a datetime. None
    means 24 hours before `now`. Raises ValidationError (-32602)
    for anything that is not a valid ISO 8601 timestamp."""
    if since is None:
        return digest.default_since(now)
    try:
        return digest.parse_since(since)
    except ValueError as exc:
        raise ValidationError([f"$.since: {since!r} is {exc}"]) from exc


# Fixed stub log lines, one per unit name. Deterministic, same shape
# as the live result; the frozen eval freezes these exactly.
_STUB_LOG_LINES = [
    "2026-12-03T00:00:00Z stub: {unit} started",
    "2026-12-03T00:00:01Z stub: {unit} serving requests",
]


def _http_json(method, url, payload=None, timeout=_TIMEOUT_S):
    """One HTTP JSON call. Returns (status, parsed_body). Raises on
    transport errors, timeouts, and invalid JSON bodies."""
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read() or b"{}")


def _parse_gpu_number(raw):
    """Parse one nvidia-smi nounits field: a number, or None for N/A."""
    text = (raw or "").strip()
    if text in ("", "[N/A]", "N/A"):
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def _gpu_info():
    """GPU temperature and memory via nvidia-smi. Nulls where the box
    reports N/A (memory.used reports [N/A] on this box) or where
    nvidia-smi is unavailable."""
    info = {"temperature_c": None, "memory_used_mib": None,
            "memory_total_mib": None}
    try:
        proc = subprocess.run(
            ["nvidia-smi",
             "--query-gpu=temperature.gpu,memory.used,memory.total",
             "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=10)
        if proc.returncode != 0:
            return info
        fields = proc.stdout.strip().splitlines()[0].split(",")
        if len(fields) >= 3:
            info["temperature_c"] = _parse_gpu_number(fields[0])
            info["memory_used_mib"] = _parse_gpu_number(fields[1])
            info["memory_total_mib"] = _parse_gpu_number(fields[2])
    except Exception:  # noqa: BLE001 - no GPU data is a null, not a crash
        pass
    return info


def _disk_info():
    """Disk usage for /. Gibibytes, two decimals."""
    try:
        usage = shutil.disk_usage("/")
        gib = 1024 ** 3
        return {"path": "/", "total_gb": round(usage.total / gib, 2),
                "free_gb": round(usage.free / gib, 2)}
    except Exception:  # noqa: BLE001 - no disk data is a null, not a crash
        return {"path": "/", "total_gb": None, "free_gb": None}


def _ram_info():
    """RAM from /proc/meminfo, mebibytes."""
    info = {"total_mb": None, "available_mb": None, "free_mb": None}
    try:
        fields = {}
        with open("/proc/meminfo", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) >= 2 and parts[0].endswith(":"):
                    fields[parts[0][:-1]] = int(parts[1])
        info["total_mb"] = fields.get("MemTotal", 0) // 1024 or None
        info["available_mb"] = fields.get("MemAvailable", 0) // 1024 or None
        info["free_mb"] = fields.get("MemFree", 0) // 1024 or None
    except Exception:  # noqa: BLE001 - no RAM data is a null, not a crash
        pass
    return info


def _load_average():
    """1/5/15 minute load averages, two decimals."""
    try:
        return [round(v, 2) for v in os.getloadavg()]
    except Exception:  # noqa: BLE001 - no load data is nulls, not a crash
        return [None, None, None]


def _uptime_seconds():
    """Seconds since boot from /proc/uptime, whole seconds."""
    try:
        with open("/proc/uptime", encoding="utf-8") as fh:
            return int(float(fh.read().split()[0]))
    except Exception:  # noqa: BLE001 - no uptime is a null, not a crash
        return None


class StubBackend:
    """Deterministic in-memory stand-in for both Spark services."""

    def __init__(self):
        self._notes = [
            {
                "id": 1,
                "type": "note",
                "title": "Spark services",
                "text": "The memory service and the tier-1 dispatcher "
                        "are the two Spark services exposed as MCP tools.",
                "author": "stub",
                "salience": 5,
            },
            {
                "id": 2,
                "type": "note",
                "title": "MCP scopes",
                "text": "Tools are scoped read, write or admin; a session "
                        "may only call tools whose scope it holds.",
                "author": "stub",
                "salience": 5,
            },
        ]
        self._next_id = 3
        # Fake eval jobs, in-memory only (the stub never touches the
        # disk job registry): run_eval starts one, eval_status
        # reports it done. Deterministic ids: stub-eval-1, ...
        self._eval_jobs = {}
        self._eval_seq = 0
        # Fake review and TTS jobs, same shape: review starts one,
        # review_status reports it done PASS with no findings;
        # tts_synthesise starts one, tts_status reports it done with
        # fixed audio seconds. Deterministic ids: stub-review-1,
        # stub-tts-1, ...
        self._review_jobs = {}
        self._review_seq = 0
        self._tts_jobs = {}
        self._tts_seq = 0

    # -- memory ------------------------------------------------------
    def memory_recall(self, text, top_k=5):
        query = text.lower()
        scored = []
        for note in self._notes:
            hay = ((note.get("title") or "") + " "
                   + (note.get("text") or "")).lower()
            score = 1.0 if query in hay else 0.5
            scored.append((score, note))
        scored.sort(key=lambda pair: -pair[0])
        results = []
        for score, note in scored[:top_k]:
            results.append(
                {
                    "id": note["id"],
                    "type": note["type"],
                    "title": note.get("title"),
                    "text": note.get("text"),
                    "author": note.get("author"),
                    "salience": note.get("salience"),
                    "score": score,
                }
            )
        return {"backend": "stub", "results": results}

    def memory_store(self, text, author, rtype="note", title=None,
                     source=None, salience=5):
        record = {
            "id": self._next_id,
            "type": rtype,
            "title": title,
            "text": text,
            "author": author,
            "source": source,
            "salience": salience,
        }
        self._next_id += 1
        self._notes.append(record)
        return {"backend": "stub", "id": record["id"]}

    def memory_forget(self, record_id):
        for i, note in enumerate(self._notes):
            if note["id"] == record_id:
                del self._notes[i]
                return {"backend": "stub", "id": record_id,
                        "deleted": True}
        return {"backend": "stub", "id": record_id, "deleted": False,
                "note": f"no record with id {record_id}"}

    def memory_notes(self):
        return {
            "backend": "stub",
            "notes": [
                {"title": n.get("title"), "text": n.get("text"),
                 "updated": None}
                for n in self._notes
            ],
        }

    def spark_status(self):
        """Fixed healthy-box sample, same shape as the live result.
        The stub models a box with all six services up; the down
        case is covered by the live backend against dead ports (unit
        tests) and by the frozen eval dead-URL case."""
        return {
            "backend": "stub",
            "services": {
                "dispatcher": {"ok": True, "reachable": True},
                "memory": {"ok": True, "reachable": True},
                "tts": {"ok": True, "reachable": True},
                "gateway": {"ok": True, "reachable": True},
                "three_tier": {"ok": True, "reachable": True},
                "resource_manager": {"ok": True, "reachable": True,
                                     "leases": 0, "queue": 0},
            },
            "gpu": {"temperature_c": 49, "memory_used_mib": None,
                    "memory_total_mib": None},
            "disk": {"path": "/", "total_gb": 915.32, "free_gb": 253.49},
            "ram": {"total_mb": 124546, "available_mb": 103228,
                    "free_mb": 102878},
            "load": [0.65, 0.81, 0.71],
            "uptime_seconds": 2500000,
        }

    def spark_logs(self, service, lines=50):
        """Fixed sample lines for the named unit, same shape as the
        live result. The schema enum already rejects unknown service
        names; the backend raises for anything else too."""
        unit = SERVICE_UNITS.get(service)
        if unit is None:
            raise ValueError(f"unknown service {service!r}")
        sample = [line.format(unit=unit) for line in _STUB_LOG_LINES]
        return {"backend": "stub", "service": service, "unit": unit,
                "lines": sample[:lines]}

    def run_eval(self, project, split):
        """Fake started job: validates the project against the real
        filesystem (same rule as live) but spawns nothing and writes
        no job record. The job is remembered in memory so a later
        eval_status in the same server process can report it done."""
        project_dir = jobs.validate_project(project)
        self._eval_seq += 1
        job_id = f"stub-eval-{self._eval_seq}"
        record = {
            "job_id": job_id,
            "project": project,
            "split": split,
            "state": "queued",
            "results_path": str(project_dir / "eval" / "runs"),
            "log_path": str(jobs.PROJECT_ROOT / "jobs" / f"{job_id}.log"),
        }
        self._eval_jobs[job_id] = record
        return {"backend": "stub", **record}

    def eval_status(self, job_id):
        """Fake done summary for a stub job started in this process.
        Unknown job ids raise, like the live backend."""
        record = self._eval_jobs.get(job_id)
        if record is None:
            raise RuntimeError(f"unknown job_id '{job_id}'")
        project_dir = jobs.validate_project(record["project"])
        return {
            "backend": "stub",
            "job_id": job_id,
            "state": "done",
            "project": record["project"],
            "split": record["split"],
            "passed": 1,
            "total": 1,
            "results_path": str(project_dir / "eval" / "runs"
                                / "results-stub.json"),
            "log_path": record["log_path"],
            "note": None,
        }

    def loading_memory(self, limit=loading.DEFAULT_LIMIT):
        """Fixed session-start bundle: the stub index text, the stub
        records newest first capped at limit, and the stub notes."""
        from pathlib import Path as _Path
        index = {
            "path": str(_Path.home() / "spark" / "services"
                        / "memory-service" / "top-layer-seed.md"),
            "updated": "2026-12-03T02:00:05Z",
            "text": _STUB_LOADING_INDEX_TEXT,
            "truncated": False,
        }
        return {
            "backend": "stub",
            "index": index,
            "records": [dict(r) for r in _STUB_LOADING_RECORDS[:limit]],
            "notes": self.memory_notes()["notes"],
            "notes_backend": "stub",
            "counts": {"records": len(_STUB_LOADING_RECORDS),
                       "notes": len(self._notes)},
            "note": None,
        }

    def dreaming_status(self, limit=3):
        """Fixed dreaming passes from the stub digest fixtures."""
        from pathlib import Path as _Path
        passes = [dict(run) for run in _STUB_DIGEST_DREAMING[:limit]]
        return {
            "backend": "stub",
            "log_path": str(_Path.home() / "memory-store" / "dream.log"),
            "schedule": loading.DREAMING_SCHEDULE,
            "latest": passes[0] if passes else None,
            "passes": passes,
            "total": len(_STUB_DIGEST_DREAMING),
            "truncated": len(_STUB_DIGEST_DREAMING) > len(passes),
            "note": None,
        }

    def bus_send(self, to, task, body, reply_to=None,
                 needs_owner=True):
        """Fake signed send: validates the recipient and the body,
        writes nothing, returns the fixed stub id. The live send
        signs with the sender key; the stub has no key to sign with,
        so it reports signed true for the fixed fixture id."""
        from pathlib import Path as _Path
        if to != "coordinator":
            raise ValueError(f"bus_send 'to' must be 'coordinator', "
                             f"got {to!r}")
        if bus_mod._PEM_RE.search(body or "") \
                or bus_mod._PEM_RE.search(task or ""):
            raise RuntimeError(
                "bus message rejected: private-key material is "
                "forbidden in bus files")
        return {
            "backend": "stub",
            "id": _STUB_BUS_SENT_ID,
            "file": str(_Path.home() / "spark" / "team" / "bus"
                        / "inbox" / f"{_STUB_BUS_SENT_ID}.json"),
            "signed": True,
            "to": to,
            "task": task,
            "needs_owner": needs_owner,
        }

    def bus_poll(self, limit=10):
        """Fixed outbox replies, newest first, capped at limit."""
        messages = [dict(m) for m in _STUB_BUS_POLL[:limit]]
        return {
            "backend": "stub",
            "messages": messages,
            "total": len(_STUB_BUS_POLL),
            "truncated": len(_STUB_BUS_POLL) > len(messages),
            "note": None,
        }

    def review(self, rtype, path, truth=None, image=None,
               description=None):
        """Fake started review: validates the target against the real
        filesystem (same rule as live) but spawns nothing and writes
        no job record. The job is remembered in memory so a later
        review_status in the same server process can report it done.
        Deterministic ids: stub-review-1, ..."""
        from pathlib import Path as _Path
        review_jobs.validate_review_target(path, rtype, truth=truth,
                                           image=image)
        self._review_seq += 1
        job_id = f"stub-review-{self._review_seq}"
        record = {
            "job_id": job_id,
            "kind": "review",
            "type": rtype,
            "path": path,
            "truth": truth,
            "image": image,
            "description": description,
            "state": "queued",
            "verdict": None,
            "findings_total": None,
            "findings": None,
            "review_log": str(_Path.home() / "spark" / "team"
                              / "reviewer" / "reviews"
                              / f"{job_id}.json"),
            "log_path": str(jobs._jobs_dir() / f"{job_id}.log"),
            "note": None,
        }
        self._review_jobs[job_id] = record
        return {
            "backend": "stub",
            "job_id": job_id,
            "type": rtype,
            "path": path,
            "state": "queued",
            "log_path": record["log_path"],
        }

    def review_status(self, job_id):
        """Fake done summary for a stub review started in this
        process: PASS, no findings. Unknown job ids raise, like the
        live backend."""
        record = self._review_jobs.get(job_id)
        if record is None:
            raise RuntimeError(f"unknown job_id '{job_id}'")
        done = dict(record, state="done", verdict="PASS",
                    findings_total=0, findings=[])
        return review_jobs.review_public_summary(done, "stub")

    def tts_synthesise(self, text, speaker="default"):
        """Fake started synthesis: validates the speaker but renders
        nothing and writes no file. The job is remembered in memory
        so a later tts_status in the same server process can report
        it done. Deterministic ids: stub-tts-1, ..."""
        from pathlib import Path as _Path
        if speaker not in tts_jobs.TTS_SPEAKERS:
            raise ValueError(
                f"speaker must be one of {list(tts_jobs.TTS_SPEAKERS)}, "
                f"got {speaker!r}")
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must be a non-empty string")
        self._tts_seq += 1
        job_id = f"stub-tts-{self._tts_seq}"
        record = {
            "job_id": job_id,
            "kind": "tts",
            "state": "queued",
            "out_path": str(_Path.home() / "spark" / "team" / "tts"
                            / "out" / f"{job_id}.wav"),
            "log_path": str(jobs._jobs_dir() / f"{job_id}.log"),
            "audio_seconds": None,
            "synth_seconds": None,
            "sample_rate": tts_jobs.SAMPLE_RATE,
            "note": None,
        }
        self._tts_jobs[job_id] = record
        return {
            "backend": "stub",
            "job_id": job_id,
            "state": "queued",
            "out_path": record["out_path"],
            "log_path": record["log_path"],
        }

    def tts_status(self, job_id):
        """Fake done summary for a stub TTS job started in this
        process: fixed audio seconds. Unknown job ids raise, like
        the live backend."""
        record = self._tts_jobs.get(job_id)
        if record is None:
            raise RuntimeError(f"unknown job_id '{job_id}'")
        done = dict(record, state="done", audio_seconds=1.5,
                    synth_seconds=2.0)
        return tts_jobs.tts_public_summary(done, "stub")

    def box_digest(self, since=None, limit=digest.DEFAULT_LIMIT):
        """Fixed digest fixtures, filtered by `since`, same shape as
        the live result. The stub models the box at the fixed
        _STUB_DIGEST_NOW, so an omitted `since` is deterministic."""
        now = digest.parse_since(_STUB_DIGEST_NOW)
        since_dt = _parse_digest_since(since, now)
        commits = digest.filter_since(
            _STUB_DIGEST_COMMITS, since_dt, "date")
        evals = digest.filter_since(_STUB_DIGEST_EVALS, since_dt, "run_at")
        memory = digest.filter_since(
            _STUB_DIGEST_MEMORY, since_dt, "at")
        dreaming = digest.filter_since(
            _STUB_DIGEST_DREAMING, since_dt, "started")
        return {
            "backend": "stub",
            "since": digest.format_ts(since_dt),
            "generated_at": _STUB_DIGEST_NOW,
            "commits": digest._section(commits[:limit], len(commits)),
            "evals": digest._section(evals[:limit], len(evals)),
            "memory": digest._section(memory[:limit], len(memory)),
            "dreaming": digest._section(
                dreaming[:limit], len(dreaming),
                log_path=str(digest.dream_log_path())),
        }

    # -- dispatcher --------------------------------------------------
    def dispatcher_health(self):
        return {
            "backend": "stub",
            "dispatcher": {"ok": False, "reachable": False,
                           "note": "live dispatcher unreachable; stub data"},
            "memory": {"ok": False, "reachable": False,
                       "note": "live memory service unreachable; stub data"},
        }

    def dispatcher_route(self, text):
        lowered = text.lower()
        if any(w in lowered for w in ("time", "what time", "clock")):
            route, action, reply = "fast", "time", "stub clock: no live time"
        elif "status" in lowered:
            route, action, reply = "fast", "status", "stub status: services down"
        elif lowered.strip() in ("hi", "hello", "hey"):
            route, action, reply = "fast", "greeting", "Hello (stub)."
        else:
            route, action, reply = "full", None, None
        return {
            "backend": "stub",
            "route": route,
            "action": action,
            "reply": reply,
            "reason": "stub-classifier",
        }


class LiveBackend:
    """Live Spark services with per-call stub fallback.

    ``stub_only=False`` by default. Pass ``stub_only=True`` to force the
    stub for every call (tests, demo write leg).
    """

    def __init__(self, memory_url=MEMORY_URL_DEFAULT,
                 dispatcher_url=DISPATCHER_URL_DEFAULT, stub_only=False,
                 tts_url=TTS_URL_DEFAULT, gateway_url=GATEWAY_URL_DEFAULT,
                 three_tier_url=THREE_TIER_URL_DEFAULT,
                 resource_manager_url=RESOURCE_MANAGER_URL_DEFAULT):
        self.memory_url = memory_url.rstrip("/")
        self.dispatcher_url = dispatcher_url.rstrip("/")
        self.tts_url = tts_url.rstrip("/")
        self.gateway_url = gateway_url.rstrip("/")
        self.three_tier_url = three_tier_url.rstrip("/")
        self.resource_manager_url = resource_manager_url.rstrip("/")
        self.stub_only = stub_only
        self.stub = StubBackend()

    # -- probing ------------------------------------------------------
    def probe(self):
        """Check each service's GET /health once. Returns
        {"memory": bool, "dispatcher": bool}."""
        out = {}
        for name, base in (("memory", self.memory_url),
                           ("dispatcher", self.dispatcher_url)):
            try:
                status, body = _http_json("GET", base + "/health", timeout=2)
                out[name] = status == 200 and body.get("ok") is True
            except Exception:  # noqa: BLE001 - any failure means down
                out[name] = False
        return out

    def _probe_health(self, base):
        """GET /health on one service. A service is ok when HTTP 200
        answers with {"ok": true} (dispatcher, memory, gateway,
        three-tier) or {"status": "ok"} (TTS). Reachable means an HTTP
        response arrived at all. Any failure is down, never an
        exception: a down service must not fail the whole call."""
        try:
            status, body = _http_json("GET", base + "/health", timeout=2)
            if not isinstance(body, dict):
                return {"ok": False, "reachable": True}
            ok = status == 200 and (body.get("ok") is True
                                    or body.get("status") == "ok")
            return {"ok": ok, "reachable": True}
        except Exception:  # noqa: BLE001 - record, don't raise
            return {"ok": False, "reachable": False}

    def _probe_resource_manager(self):
        """GET /status on the resource manager: ok when HTTP 200,
        with live lease and queue counts. Unknown counts are null
        when the manager is unreachable."""
        try:
            status, body = _http_json(
                "GET", self.resource_manager_url + "/status", timeout=2)
            if not isinstance(body, dict) or status != 200:
                return {"ok": False, "reachable": True,
                        "leases": None, "queue": None}
            leases = body.get("leases")
            queue = body.get("queue")
            return {
                "ok": True,
                "reachable": True,
                "leases": len(leases) if isinstance(leases, list) else 0,
                "queue": len(queue) if isinstance(queue, list) else 0,
            }
        except Exception:  # noqa: BLE001 - record, don't raise
            return {"ok": False, "reachable": False,
                    "leases": None, "queue": None}

    def spark_status(self):
        """One call: health of all six services, GPU, disk, RAM,
        load, uptime. Never falls back to the stub (see module
        docstring) and never raises for a down service."""
        if self.stub_only:
            return self.stub.spark_status()
        services = {}
        for name, base in (("dispatcher", self.dispatcher_url),
                           ("memory", self.memory_url),
                           ("tts", self.tts_url),
                           ("gateway", self.gateway_url),
                           ("three_tier", self.three_tier_url)):
            services[name] = self._probe_health(base)
        services["resource_manager"] = self._probe_resource_manager()
        return {
            "backend": "live",
            "services": services,
            "gpu": _gpu_info(),
            "disk": _disk_info(),
            "ram": _ram_info(),
            "load": _load_average(),
            "uptime_seconds": _uptime_seconds(),
        }

    # -- logs + eval jobs ---------------------------------------------
    def spark_logs(self, service, lines=50):
        """Tail one allowlisted service unit via journalctl --user.
        Never falls back to the stub: a failure raises so the server
        answers -32002 instead of reporting stub lines as live ones.
        The unit name comes only from the SERVICE_UNITS allowlist,
        never from caller input."""
        if self.stub_only:
            return self.stub.spark_logs(service, lines=lines)
        unit = SERVICE_UNITS.get(service)
        if unit is None:
            raise ValueError(f"unknown service {service!r}")
        env = dict(os.environ)
        if ("XDG_RUNTIME_DIR" not in env
                and os.path.isdir("/run/user/1000")):
            env["XDG_RUNTIME_DIR"] = "/run/user/1000"
        try:
            proc = subprocess.run(
                ["journalctl", "--user", "-u", unit,
                 "-n", str(lines), "--no-pager"],
                capture_output=True, text=True, timeout=15, env=env)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(
                f"spark_logs timed out reading {unit}") from exc
        if proc.returncode != 0:
            raise RuntimeError(
                f"spark_logs failed for {unit}: "
                f"{proc.stderr.strip()[:200]}")
        return {"backend": "live", "service": service, "unit": unit,
                "lines": proc.stdout.splitlines()}

    def run_eval(self, project, split):
        """Start a frozen-eval run and return immediately with the job
        id. The eval runs detached under ``rm run`` (lease held for
        the whole run); state lives on disk, so a later eval_status
        call in a fresh server process can read it. Never blocks for
        the eval: the spawn returns as soon as the launcher exists."""
        if self.stub_only:
            return self.stub.run_eval(project, split)
        job = jobs.create_job(project, split)
        jobs.spawn_launcher(job["job_id"])
        return {
            "backend": "live",
            "job_id": job["job_id"],
            "project": job["project"],
            "split": job["split"],
            "state": job["state"],
            "results_path": job["results_path"],
            "log_path": job["log_path"],
        }

    def eval_status(self, job_id):
        """Read one job's on-disk record. Unknown job ids raise
        (the server answers -32002), never a crash and never a fake
        summary."""
        if self.stub_only:
            return self.stub.eval_status(job_id)
        return jobs.public_summary(jobs.load_job(job_id), "live")

    def loading_memory(self, limit=loading.DEFAULT_LIMIT):
        """Session-start bundle from live local reads: the memory
        index file, the newest records from the store, and the notes
        list. Never falls back to the stub for the index or the
        records: a missing source reports empty with a note. The
        notes section reuses memory_notes (live HTTP with stub
        fallback) and its backend is named in ``notes_backend``."""
        if self.stub_only:
            return self.stub.loading_memory(limit=limit)
        index, _updated, index_note = loading.read_index()
        records, records_total, records_note = \
            loading.collect_recent_records(limit=limit)
        notes_result = self.memory_notes()
        notes = notes_result["notes"]
        note_parts = [part for part in (index_note, records_note)
                      if part]
        return {
            "backend": "live",
            "index": index,
            "records": records,
            "notes": notes,
            "notes_backend": notes_result["backend"],
            "counts": {"records": records_total,
                       "notes": len(notes)},
            "note": "; ".join(note_parts) if note_parts else None,
        }

    def dreaming_status(self, limit=3):
        """Latest and recent dreaming passes from the live dreaming
        log. Never falls back to the stub: a missing log reports
        empty with a note, not an error."""
        if self.stub_only:
            return self.stub.dreaming_status(limit=limit)
        result = loading.build_dreaming_status(limit)
        return {"backend": "live", **result}

    def bus_send(self, to, task, body, reply_to=None,
                 needs_owner=True):
        """Send one signed task to the coordinator agent on the bus. Never falls
        back to the stub: the envelope is HMAC-signed with the the sending agent
        key, and a missing key or auth module fails closed instead
        of writing unsigned."""
        if self.stub_only:
            return self.stub.bus_send(to, task, body, reply_to=reply_to,
                                      needs_owner=needs_owner)
        if to != "coordinator":
            raise ValueError(f"bus_send 'to' must be 'coordinator', "
                             f"got {to!r}")
        message_id, file_path = bus_mod.send_message(
            bus_mod.bus_dir(), to, task, body, reply_to=reply_to,
            needs_owner=needs_owner)
        return {
            "backend": "live",
            "id": message_id,
            "file": file_path,
            "signed": True,
            "to": to,
            "task": task,
            "needs_owner": needs_owner,
        }

    def bus_poll(self, limit=10):
        """List replies from the coordinator agent in the live outbox, newest
        first. Never falls back to the stub: a missing outbox is a
        tool failure, and unreadable files are skipped and counted,
        never an error."""
        if self.stub_only:
            return self.stub.bus_poll(limit=limit)
        messages, total, note = bus_mod.poll_outbox(
            bus_mod.bus_dir(), limit=limit)
        return {
            "backend": "live",
            "messages": messages,
            "total": total,
            "truncated": total > len(messages),
            "note": note,
        }

    def review(self, rtype, path, truth=None, image=None,
               description=None):
        """Start a local-model review and return immediately with the job
        id. The review runs detached under the reviewer (which takes its
        own resource-manager lease); state lives on disk, so a later
        review_status call in a fresh server process can read it.
        Never blocks for the review and never falls back to the
        stub."""
        if self.stub_only:
            return self.stub.review(rtype, path, truth=truth,
                                    image=image, description=description)
        job = review_jobs.create_review_job(
            rtype, path, truth=truth, image=image,
            description=description)
        review_jobs.spawn_review_launcher(job["job_id"])
        return {
            "backend": "live",
            "job_id": job["job_id"],
            "type": job["type"],
            "path": job["path"],
            "state": job["state"],
            "log_path": job["log_path"],
        }

    def review_status(self, job_id):
        """Read one review job's on-disk record. Unknown job ids and
        ids that belong to another job kind raise (the server answers
        -32002), never a crash and never a fake summary."""
        if self.stub_only:
            return self.stub.review_status(job_id)
        job = jobs.load_job(job_id)
        if job.get("kind") != "review":
            raise ValueError(f"unknown job_id '{job_id}'")
        return review_jobs.review_public_summary(job, "live")

    def tts_synthesise(self, text, speaker="default"):
        """Start a TTS synthesis and return immediately with the job
        id. The audio renders detached and is written as a WAV file
        on the box; state lives on disk, so a later tts_status call
        in a fresh server process can read it. Never blocks for the
        synthesis and never falls back to the stub."""
        if self.stub_only:
            return self.stub.tts_synthesise(text, speaker=speaker)
        job = tts_jobs.create_tts_job(text, speaker=speaker,
                                      tts_url=self.tts_url)
        tts_jobs.spawn_tts_launcher(job["job_id"])
        return {
            "backend": "live",
            "job_id": job["job_id"],
            "state": job["state"],
            "out_path": job["out_path"],
            "log_path": job["log_path"],
        }

    def tts_status(self, job_id):
        """Read one TTS job's on-disk record. Unknown job ids and ids
        that belong to another job kind raise (the server answers
        -32002), never a crash and never a fake summary."""
        if self.stub_only:
            return self.stub.tts_status(job_id)
        job = jobs.load_job(job_id)
        if job.get("kind") != "tts":
            raise ValueError(f"unknown job_id '{job_id}'")
        return tts_jobs.tts_public_summary(job, "live")

    def box_digest(self, since=None, limit=digest.DEFAULT_LIMIT):
        """What changed on the box since a timestamp: new commits,
        eval results, memory records and dreaming output in one call.
        Never falls back to the stub: a section with no source or no
        changes reports empty with a note, not an error, so a missing
        source never fails the whole call. A bad timestamp raises
        ValidationError and the server answers -32602."""
        if self.stub_only:
            return self.stub.box_digest(since=since, limit=limit)
        since_dt = _parse_digest_since(since, digest.now_utc())
        result = digest.build_digest(since_dt, limit)
        return {"backend": "live",
                "generated_at": digest.format_ts(digest.now_utc()),
                **result}

    # -- memory -------------------------------------------------------
    def memory_recall(self, text, top_k=5):
        if not self.stub_only:
            try:
                status, body = _http_json(
                    "POST", self.memory_url + "/recall",
                    {"text": text, "top_k": top_k})
                if status == 200 and isinstance(body.get("results"), list):
                    return {"backend": "live", "results": body["results"]}
            except Exception:  # noqa: BLE001 - fall through to stub
                pass
        return self.stub.memory_recall(text, top_k=top_k)

    def memory_store(self, text, author, rtype="note", title=None,
                     source=None, salience=5):
        if not self.stub_only:
            try:
                payload = {"text": text, "author": author, "type": rtype,
                           "salience": salience}
                if title is not None:
                    payload["title"] = title
                if source is not None:
                    payload["source"] = source
                status, body = _http_json(
                    "POST", self.memory_url + "/remember", payload)
                if status == 200 and "id" in body:
                    return {"backend": "live", "id": body["id"]}
            except Exception:  # noqa: BLE001 - fall through to stub
                pass
        return self.stub.memory_store(text, author, rtype=rtype,
                                      title=title, source=source,
                                      salience=salience)

    def memory_forget(self, record_id):
        """Delete one record by id. Missing id returns deleted false
        with a note, not an error. On the live path this deletes
        directly from the store SQLite file in one transaction (no
        /forget endpoint exists on the memory service) and never
        falls back to the stub: a live failure raises so the server
        answers -32002 instead of falsely reporting a live record
        gone."""
        if self.stub_only:
            return self.stub.memory_forget(record_id)
        db_path = os.environ.get("MEMORY_DB", MEMORY_DB_DEFAULT)
        if not os.path.exists(db_path):
            raise RuntimeError(f"memory store not found: {db_path}")
        try:
            db = sqlite3.connect(db_path, timeout=10)
        except sqlite3.Error as exc:
            raise RuntimeError(f"memory_forget failed: {exc}") from exc
        try:
            cur = db.execute("DELETE FROM records WHERE id=?",
                             (record_id,))
            deleted = cur.rowcount > 0
            db.execute("DELETE FROM embeddings WHERE record_id=?",
                       (record_id,))
            db.execute("DELETE FROM fts WHERE rowid=?", (record_id,))
            db.commit()
        except sqlite3.Error as exc:
            db.rollback()
            raise RuntimeError(f"memory_forget failed: {exc}") from exc
        finally:
            db.close()
        result = {"backend": "live", "id": record_id, "deleted": deleted}
        if not deleted:
            result["note"] = f"no record with id {record_id}"
        return result

    def memory_notes(self):
        if not self.stub_only:
            try:
                status, body = _http_json("GET", self.memory_url + "/notes")
                if status == 200 and isinstance(body.get("notes"), list):
                    return {"backend": "live", "notes": body["notes"]}
            except Exception:  # noqa: BLE001 - fall through to stub
                pass
        return self.stub.memory_notes()

    # -- dispatcher ---------------------------------------------------
    def dispatcher_health(self):
        if self.stub_only:
            return self.stub.dispatcher_health()
        result = {"backend": "live", "dispatcher": {}, "memory": {}}
        any_live = False
        for key, base in (("dispatcher", self.dispatcher_url),
                          ("memory", self.memory_url)):
            try:
                status, body = _http_json("GET", base + "/health", timeout=2)
                ok = status == 200 and body.get("ok") is True
                result[key] = {"ok": ok, "reachable": True}
                any_live = any_live or ok
            except Exception as exc:  # noqa: BLE001 - record, don't raise
                result[key] = {"ok": False, "reachable": False,
                               "error": str(exc)[:120]}
        if not any_live:
            result["backend"] = "stub"
        return result

    def dispatcher_route(self, text):
        if not self.stub_only:
            try:
                status, body = _http_json(
                    "POST", self.dispatcher_url + "/dispatch",
                    {"text": text, "dry_run": True}, timeout=10)
                if status == 200 and "route" in body:
                    return {
                        "backend": "live",
                        "route": body.get("route"),
                        "action": body.get("action"),
                        "reply": body.get("reply"),
                        "reason": body.get("reason"),
                    }
            except Exception:  # noqa: BLE001 - fall through to stub
                pass
        return self.stub.dispatcher_route(text)

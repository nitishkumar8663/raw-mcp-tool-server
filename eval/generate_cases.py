"""Generate the frozen 188-case eval set for the Raw MCP Tool Server.

Deterministic: every case runs the real server as a subprocess with
``--stub-only`` (no live services, no model calls) and compares the
wire responses against frozen expected values derived from the
protocol as implemented (server.py, jsonrpc.py, tools.py, backend.py,
validate.py) and the demo transcript.

Layout: 188 cases, 123 dev / 65 holdout, 22 kinds. The generator is
frozen with the set: rerunning it must reproduce eval_set.json
byte-for-byte (it is deterministic; no timestamps, no randomness).

Version 6 adds six kinds for the batch-4 extension tools
(``review`` / ``review_status``, ``loading_memory``,
``bus_send`` / ``bus_poll``, ``dreaming_status``,
``tts_synthesise`` / ``tts_status``) and updates tools/list to all
nineteen tools. The review cases run against the stub, which
validates the target against the real Spark tree (same rule as
live) but spawns nothing: the fake started job is ``stub-review-1``,
state queued, and review_status reports it done PASS with no
findings. The live start + poll loop (detached launcher running
the reviewer directly, on-disk job registry) is proven by the unit tests
(``tests/test_review_jobs.py``, ``tests/test_backends.py``) and the
live end-to-end verification, not by this frozen set: a live job id
contains a timestamp and a random suffix, and a live verdict needs
a model call, so neither can be frozen. The same holds for the TTS
jobs (``stub-tts-1``, done with fixed audio seconds). The live
bus send (HMAC-signed envelope), loading bundle (index file plus
SQLite records) and dreaming status (dreaming log) are proven by
the unit tests and the live end-to-end verification, not by this
frozen set: live box state changes, so it cannot be frozen.

Version 5 adds one kind for the batch-3 extension tool
(``box_digest``) and updates tools/list to all eleven tools. The
digest cases run against the stub, which models the box at a fixed
time (2026-12-03T13:00:00Z) so an omitted ``since`` is
deterministic: the stub fixtures are spread across 2-3 Dec, and the
default covers only the 3 Dec ones. The live digest (git log, eval
results files, memory store, dreaming log) is proven by the unit
tests (``tests/test_digest.py``, ``tests/test_backends.py``) and the
live end-to-end verification, not by this frozen set: live box state
changes, so it cannot be frozen.

Version 4 adds three kinds for the batch-2 extension tools
(``spark_logs``, ``run_eval``, ``eval_status``) and updates tools/list
to all ten tools. One status case runs the server live against dead
ports (server_args, no --stub-only) to prove down-service handling; its
host-varying fields are frozen as "__ANY__" wildcards, which score.py
matches against any value.

Self-check: after writing the set, run ``python3 score.py --split dev``
from this directory. All 123 dev cases must pass against the current
code before freezing. A dev failure means either the expectation is
wrong (check it against the source, fix the expectation) or the code
is wrong (fix the code, then re-run).
"""

import json
from pathlib import Path

EVAL_DIR = Path(__file__).resolve().parent

# ---------------------------------------------------------------- constants

NOTE1 = {
    "id": 1, "type": "note", "title": "Spark services",
    "text": "The memory service and the tier-1 dispatcher are the two "
            "Spark services exposed as MCP tools.",
    "author": "stub", "salience": 5,
}
NOTE2 = {
    "id": 2, "type": "note", "title": "MCP scopes",
    "text": "Tools are scoped read, write or admin; a session may only "
            "call tools whose scope it holds.",
    "author": "stub", "salience": 5,
}
NOTE1_R = dict(NOTE1)  # recall entries add a score
NOTE2_R = dict(NOTE2)


def recall_entry(note, score):
    entry = dict(note)
    entry["score"] = score
    return entry


INIT_RESULT = {
    "protocolVersion": "2025-06-18",
    "capabilities": {"tools": {"listChanged": False}},
    "serverInfo": {"name": "spark-raw-mcp", "version": "0.1.0"},
    "instructions": "Spark services as MCP tools. Call tools/list to "
                    "discover tools, tools/call to run one. Each tool "
                    "is scoped read, write or admin.",
}


def init_result(protocol="2025-06-18"):
    result = dict(INIT_RESULT)
    result["protocolVersion"] = protocol
    return result


TOOLS_LIST = [
    {
        "name": "memory_recall",
        "description": "Semantic recall from the Spark common memory "
                       "service: returns the most relevant stored "
                       "records for a query.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "minLength": 1,
                         "maxLength": 2000},
                "top_k": {"type": "integer", "minimum": 1, "maximum": 20},
            },
            "required": ["text"], "additionalProperties": False,
        },
    },
    {
        "name": "memory_store",
        "description": "Store a record in the Spark common memory "
                       "service. Write-scoped: a read-only session "
                       "cannot call it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "minLength": 1,
                         "maxLength": 10000},
                "author": {"type": "string", "minLength": 1,
                           "maxLength": 200},
                "type": {"type": "string", "minLength": 1,
                         "maxLength": 100},
                "title": {"type": "string", "maxLength": 500},
                "source": {"type": "string", "maxLength": 500},
                "salience": {"type": "integer", "minimum": 1,
                             "maximum": 10},
            },
            "required": ["text", "author"],
            "additionalProperties": False,
        },
    },
    {
        "name": "memory_notes",
        "description": "List the Spark common memory service's notes "
                       "(title + text, most recently updated first).",
        "inputSchema": {"type": "object", "properties": {},
                        "required": [], "additionalProperties": False},
    },
    {
        "name": "dispatcher_status",
        "description": "Health of the Spark tier-1 dispatcher and "
                       "memory service (GET /health on each). Read-only.",
        "inputSchema": {"type": "object", "properties": {},
                        "required": [], "additionalProperties": False},
    },
    {
        "name": "dispatcher_route",
        "description": "Classify a message the way the tier-1 "
                       "dispatcher would route it (fast vs full, action, "
                       "canned reply) using a dry run: no LLM call, no "
                       "device action.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "minLength": 1,
                         "maxLength": 2000},
            },
            "required": ["text"], "additionalProperties": False,
        },
    },
    {
        "name": "memory_forget",
        "description": "Delete a stored record from the Spark common "
                       "memory service by id. A missing id returns "
                       "deleted false with a note, not an error. "
                       "Write-scoped: a read-only session cannot call it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "id": {"type": "integer", "minimum": 1},
            },
            "required": ["id"], "additionalProperties": False,
        },
    },
    {
        "name": "spark_status",
        "description": "Health of all six Spark services (dispatcher, "
                       "memory, TTS, semantic gateway, three-tier "
                       "memory, resource manager with lease and queue "
                       "counts) plus GPU temperature, disk, RAM, load "
                       "and uptime. Read-only. A down service reports "
                       "ok false and never fails the whole call.",
        "inputSchema": {"type": "object", "properties": {},
                        "required": [], "additionalProperties": False},
    },
    {
        "name": "spark_logs",
        "description": "Tail the journal of one allowlisted Spark "
                       "service (dispatcher, memory, tts, gateway, "
                       "three_tier, resource_manager, bus_guard), "
                       "newest lines last. Read-only. The service name "
                       "must be one of the allowlisted names; anything "
                       "else is rejected.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "service": {"type": "string", "enum": [
                    "dispatcher", "memory", "tts", "gateway",
                    "three_tier", "resource_manager", "bus_guard"]},
                "lines": {"type": "integer", "minimum": 1,
                          "maximum": 200},
            },
            "required": ["service"], "additionalProperties": False,
        },
    },
    {
        "name": "run_eval",
        "description": "Start a frozen-eval run for one Spark project "
                       "and return immediately with a job id: the eval "
                       "runs detached under the resource manager, never "
                       "inside this call. Poll the job with eval_status. "
                       "The project must be a directory relative to "
                       "the Spark home directory under an allowlisted root "
                       "(agentic-projects, fde-builds, fde-projects, "
                       "inference-projects, autonomous-projects) "
                       "containing eval/run_eval.py. The split is dev "
                       "or holdout; holdout is a separate explicit "
                       "call, never implied. Admin-scoped: it spends "
                       "GPU/CPU and writes results.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project": {"type": "string", "minLength": 1,
                            "maxLength": 500},
                "split": {"type": "string",
                          "enum": ["dev", "holdout"]},
            },
            "required": ["project", "split"],
            "additionalProperties": False,
        },
    },
    {
        "name": "eval_status",
        "description": "Poll one eval job started by run_eval: state "
                       "(queued, running, done, failed) and, when done, "
                       "passed/total plus the results file path. An "
                       "unknown job id is an error, not a crash. "
                       "Read-only.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string", "minLength": 1,
                           "maxLength": 200},
            },
            "required": ["job_id"], "additionalProperties": False,
        },
    },
    {
        "name": "box_digest",
        "description": "What changed on the box since a timestamp: new "
                       "commits, eval results, memory records and "
                       "dreaming output in one call. The timestamp is "
                       "ISO 8601; omit it for the last 24 hours. Each "
                       "section is newest first, capped at limit items "
                       "(default 10) with a total and a truncated flag. "
                       "A section with no source or no changes reports "
                       "empty, not an error. Read-only.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "since": {"type": "string", "minLength": 1,
                          "maxLength": 100},
                "limit": {"type": "integer", "minimum": 1,
                          "maximum": 50},
            },
            "required": [], "additionalProperties": False,
        },
    },
    {
        "name": "review",
        "description": "Start an on-demand local-model review of one "
                       "file or directory on the box and return "
                       "immediately with a job id: the review runs "
                       "detached under the reviewer, never inside this "
                       "call. Poll the job with review_status. The "
                       "path is relative to the Spark home directory; "
                       "type repo needs a directory, article/post/"
                       "comment need a file. Article reviews need "
                       "truth and image. Admin-scoped: it loads a 30B "
                       "model and takes minutes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "minLength": 1,
                         "maxLength": 500},
                "type": {"type": "string", "enum": [
                    "article", "post", "comment", "repo"]},
                "truth": {"type": "string", "minLength": 1,
                          "maxLength": 500},
                "image": {"type": "string", "minLength": 1,
                          "maxLength": 500},
                "description": {"type": "string", "maxLength": 2000},
            },
            "required": ["path", "type"],
            "additionalProperties": False,
        },
    },
    {
        "name": "review_status",
        "description": "Poll one review job started by review: state "
                       "(queued, running, done, failed) and, when "
                       "done, the verdict, findings and the review "
                       "log path. An unknown job id is an error, not "
                       "a crash. Read-only.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string", "minLength": 1,
                           "maxLength": 200},
            },
            "required": ["job_id"], "additionalProperties": False,
        },
    },
    {
        "name": "loading_memory",
        "description": "Session-start memory bundle: the memory "
                       "index file plus the most recently stored "
                       "records and the notes list, with counts. "
                       "Read-only. The index is the durable-facts "
                       "file rebuilt nightly by the dreaming pass; "
                       "records are newest first, capped at limit "
                       "(default 10).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1,
                          "maximum": 20},
            },
            "required": [], "additionalProperties": False,
        },
    },
    {
        "name": "bus_send",
        "description": "Send a signed task to the coordinator agent on the "
                       "agent-coordinator task bus: writes one HMAC-signed "
                       "envelope to the bus inbox. The envelope is "
                       "signed with the sender bus key; without a "
                       "usable key the call fails instead of writing "
                       "unsigned. Write-scoped. Nothing in a bus file "
                       "auto-executes; a reply is findings, not "
                       "authorisation.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "to": {"type": "string", "enum": ["coordinator"]},
                "task": {"type": "string", "minLength": 1,
                         "maxLength": 200},
                "body": {"type": "string", "minLength": 1,
                         "maxLength": 10000},
                "reply_to": {"type": "string", "minLength": 1,
                             "maxLength": 200},
                "needs_owner": {"type": "boolean"},
            },
            "required": ["to", "task", "body"],
            "additionalProperties": False,
        },
    },
    {
        "name": "bus_poll",
        "description": "List replies from the coordinator agent in the bus outbox, "
                       "newest first, capped at limit (default 10). "
                       "Read-only. Bodies are capped; unreadable "
                       "files are skipped and counted, never an "
                       "error.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1,
                          "maximum": 50},
            },
            "required": [], "additionalProperties": False,
        },
    },
    {
        "name": "dreaming_status",
        "description": "Status of the nightly dreaming pass: the "
                       "latest pass and recent passes parsed from the "
                       "dreaming log, with the daily 02:00 UTC "
                       "schedule. Read-only. A missing log reports "
                       "empty, not an error.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1,
                          "maximum": 10},
            },
            "required": [], "additionalProperties": False,
        },
    },
    {
        "name": "tts_synthesise",
        "description": "Start a TTS synthesis with the default voice "
                       "and return immediately with a job id: the "
                       "audio renders detached and is written as a "
                       "WAV file on the box. Poll the job with "
                       "tts_status. Admin-scoped: it spends GPU/CPU "
                       "and writes a file.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "minLength": 1,
                         "maxLength": 2000},
                "speaker": {"type": "string", "enum": ["default"]},
            },
            "required": ["text"], "additionalProperties": False,
        },
    },
    {
        "name": "tts_status",
        "description": "Poll one TTS job started by tts_synthesise: "
                       "state (queued, running, done, failed) and, "
                       "when done, the WAV path on the box plus audio "
                       "and synthesis seconds. An unknown job id is "
                       "an error, not a crash. Read-only.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string", "minLength": 1,
                           "maxLength": 200},
            },
            "required": ["job_id"], "additionalProperties": False,
        },
    },
]

STUB_HEALTH = {
    "backend": "stub",
    "dispatcher": {"ok": False, "reachable": False,
                   "note": "live dispatcher unreachable; stub data"},
    "memory": {"ok": False, "reachable": False,
               "note": "live memory service unreachable; stub data"},
}

SEEDED_NOTES = {
    "backend": "stub",
    "notes": [
        {"title": "Spark services",
         "text": "The memory service and the tier-1 dispatcher are the "
                 "two Spark services exposed as MCP tools.",
         "updated": None},
        {"title": "MCP scopes",
         "text": "Tools are scoped read, write or admin; a session may "
                 "only call tools whose scope it holds.",
         "updated": None},
    ],
}


STUB_STATUS = {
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

# Batch-2 stub payloads. The project is this server's own project;
# the stub validates it against the real Spark tree, so these paths
# are the real Spark-home paths on the box (derived from Path.home(),
# never a hardcoded home directory).
RAWMCP_PROJECT = "agentic-projects/project-02-raw-mcp-tool-server"
RAWMCP_HOME = str(Path.home() / "spark" / RAWMCP_PROJECT)


def stub_logs_payload(service, unit, nlines=2):
    lines = [f"2026-12-03T00:00:00Z stub: {unit} started",
             f"2026-12-03T00:00:01Z stub: {unit} serving requests"]
    return {"backend": "stub", "service": service, "unit": unit,
            "lines": lines[:nlines]}


STUB_RUN_EVAL = {
    "backend": "stub",
    "job_id": "stub-eval-1",
    "project": RAWMCP_PROJECT,
    "split": "dev",
    "state": "queued",
    "results_path": RAWMCP_HOME + "/eval/runs",
    "log_path": RAWMCP_HOME + "/jobs/stub-eval-1.log",
}

STUB_EVAL_DONE = {
    "backend": "stub",
    "job_id": "stub-eval-1",
    "state": "done",
    "project": RAWMCP_PROJECT,
    "split": "dev",
    "passed": 1,
    "total": 1,
    "results_path": RAWMCP_HOME + "/eval/runs/results-stub.json",
    "log_path": RAWMCP_HOME + "/jobs/stub-eval-1.log",
    "note": None,
}

# Batch-3 stub digest fixtures. They mirror rawmcp/backend.py
# exactly: the stub models the box at 2026-12-03T13:00:00Z, so an
# omitted `since` means the 24 hours before then. Fixture timestamps
# are spread across 2-3 Dec so the since filter is meaningful. The
# dreaming log path is derived from Path.home(), never hardcoded.
DREAM_LOG = str(Path.home() / "memory-store" / "dream.log")
DIGEST_COMMITS = [
    {"hash": "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
     "date": "2026-12-03T00:00:00Z",
     "subject": "Stub commit one: box digest fixtures",
     "files": 3},
    {"hash": "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1",
     "date": "2026-12-02T12:00:00Z",
     "subject": "Stub commit two: earlier fixture",
     "files": 1},
]
DIGEST_EVALS = [
    {"project": RAWMCP_PROJECT,
     "split": "dev", "passed": 90, "total": 90, "verdict": "GO",
     "frozen_sha256": "0123456789abcdef" * 4,
     "run_at": "2026-12-03T00:00:00Z"},
]
DIGEST_MEMORY = [
    {"id": 1, "kind": "note", "title": "Spark services",
     "first_line": "The memory service and the tier-1 dispatcher are "
                   "the two Spark services exposed as MCP tools.",
     "at": "2026-12-03T00:00:00Z"},
    {"id": 2, "kind": "note", "title": "MCP scopes",
     "first_line": "Tools are scoped read, write or admin; a session "
                   "may only call tools whose scope it holds.",
     "at": "2026-12-02T12:00:00Z"},
]
DIGEST_DREAMING = [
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


def digest_payload(since, commits, evals, memory, dreaming, limit=None):
    """A stub box_digest payload from the fixture item lists."""
    def section(items):
        shown = items if limit is None else items[:limit]
        return {"total": len(items),
                "truncated": len(items) > len(shown),
                "items": shown, "note": None}
    payload = {"backend": "stub", "since": since,
               "generated_at": "2026-12-03T13:00:00Z",
               "commits": section(commits), "evals": section(evals),
               "memory": section(memory), "dreaming": section(dreaming)}
    payload["dreaming"]["log_path"] = DREAM_LOG
    return payload


# Batch-4 stub fixtures. They mirror rawmcp/backend.py exactly.
# Paths are derived from Path.home(), never hardcoded: the
# generator must run on the Spark, like the v5 re-freeze.
INDEX_PATH = str(Path.home() / "spark" / "services" / "memory-service"
                 / "top-layer-seed.md")
STUB_LOADING_INDEX_TEXT = (
    "Stub memory index: durable facts for the session. The Spark is "
    "the local box. The memory service and the tier-1 dispatcher are "
    "the two services exposed as MCP tools.")
STUB_LOADING_RECORDS = [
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
STUB_BUS_SENT_ID = "msg-20261203-001"
STUB_BUS_FILE = str(Path.home() / "spark" / "team" / "bus" / "inbox"
                    / "msg-20261203-001.json")
STUB_BUS_POLL = [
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
STUB_REVIEW_LOG = str(Path.home() / "spark" / "team" / "reviewer"
                      / "reviews" / "stub-review-1.json")
STUB_TTS_OUT = str(Path.home() / "spark" / "team" / "tts" / "out"
                   / "stub-tts-1.wav")
STUB_REVIEW_START = {
    "backend": "stub",
    "job_id": "stub-review-1",
    "type": "repo",
    "path": RAWMCP_PROJECT,
    "state": "queued",
    "log_path": RAWMCP_HOME + "/jobs/stub-review-1.log",
}
STUB_REVIEW_DONE = {
    "backend": "stub",
    "job_id": "stub-review-1",
    "state": "done",
    "type": "repo",
    "path": RAWMCP_PROJECT,
    "verdict": "PASS",
    "findings_total": 0,
    "findings": [],
    "findings_truncated": False,
    "review_log": STUB_REVIEW_LOG,
    "log_path": RAWMCP_HOME + "/jobs/stub-review-1.log",
    "note": None,
}
STUB_TTS_START = {
    "backend": "stub",
    "job_id": "stub-tts-1",
    "state": "queued",
    "out_path": STUB_TTS_OUT,
    "log_path": RAWMCP_HOME + "/jobs/stub-tts-1.log",
}
STUB_TTS_DONE = {
    "backend": "stub",
    "job_id": "stub-tts-1",
    "state": "done",
    "out_path": STUB_TTS_OUT,
    "audio_seconds": 1.5,
    "synth_seconds": 2.0,
    "sample_rate": 24000,
    "log_path": RAWMCP_HOME + "/jobs/stub-tts-1.log",
    "note": None,
}


def loading_payload(limit=None):
    """A stub loading_memory payload, records capped at limit."""
    records = STUB_LOADING_RECORDS if limit is None \
        else STUB_LOADING_RECORDS[:limit]
    return {
        "backend": "stub",
        "index": {"path": INDEX_PATH,
                  "updated": "2026-12-03T02:00:05Z",
                  "text": STUB_LOADING_INDEX_TEXT,
                  "truncated": False},
        "records": records,
        "notes": SEEDED_NOTES["notes"],
        "notes_backend": "stub",
        "counts": {"records": 2, "notes": 2},
        "note": None,
    }


def dreaming_payload(limit=None):
    """A stub dreaming_status payload, passes capped at limit."""
    passes = DIGEST_DREAMING if limit is None \
        else DIGEST_DREAMING[:limit]
    return {
        "backend": "stub",
        "log_path": DREAM_LOG,
        "schedule": "02:00 UTC daily (cron)",
        "latest": passes[0] if passes else None,
        "passes": passes,
        "total": len(DIGEST_DREAMING),
        "truncated": len(DIGEST_DREAMING) > len(passes),
        "note": None,
    }


def bus_poll_payload(limit=None):
    """A stub bus_poll payload, messages capped at limit."""
    messages = STUB_BUS_POLL if limit is None \
        else STUB_BUS_POLL[:limit]
    return {
        "backend": "stub",
        "messages": messages,
        "total": len(STUB_BUS_POLL),
        "truncated": len(STUB_BUS_POLL) > len(messages),
        "note": None,
    }


def bus_send_payload():
    """A stub bus_send payload for the fixed fixture id."""
    return {
        "backend": "stub",
        "id": STUB_BUS_SENT_ID,
        "file": STUB_BUS_FILE,
        "signed": True,
        "to": "coordinator",
        "task": "Check the bus",
        "needs_owner": True,
    }


# Dead-port server args for the down-service case: every probe is
# refused instantly on this box (verified 2026-12-03), so the case
# runs in well under the scorer timeout.
DEAD_URL = "http://127.0.0.1:9"
DEAD_SERVER_ARGS = [
    "--memory-url", DEAD_URL, "--dispatcher-url", DEAD_URL,
    "--tts-url", DEAD_URL, "--gateway-url", DEAD_URL,
    "--three-tier-url", DEAD_URL, "--resource-manager-url", DEAD_URL,
]

# "__ANY__" freezes a host-varying field (GPU, disk, RAM, load,
# uptime) as "any value": score.py matches it against whatever the
# box reports. The services block is frozen exactly.
DEAD_STATUS = {
    "backend": "live",
    "services": {
        "dispatcher": {"ok": False, "reachable": False},
        "memory": {"ok": False, "reachable": False},
        "tts": {"ok": False, "reachable": False},
        "gateway": {"ok": False, "reachable": False},
        "three_tier": {"ok": False, "reachable": False},
        "resource_manager": {"ok": False, "reachable": False,
                             "leases": None, "queue": None},
    },
    "gpu": {"temperature_c": "__ANY__", "memory_used_mib": "__ANY__",
            "memory_total_mib": "__ANY__"},
    "disk": {"path": "/", "total_gb": "__ANY__", "free_gb": "__ANY__"},
    "ram": {"total_mb": "__ANY__", "available_mb": "__ANY__",
            "free_mb": "__ANY__"},
    "load": "__ANY__",
    "uptime_seconds": "__ANY__",
}


def forget_payload(record_id, deleted, note=None):
    payload = {"backend": "stub", "id": record_id, "deleted": deleted}
    if note is not None:
        payload["note"] = note
    return payload


def route_payload(route, action, reply):
    return {"backend": "stub", "route": route, "action": action,
            "reply": reply, "reason": "stub-classifier"}


def recall_payload(entries):
    return {"backend": "stub", "results": entries}


def call_result(payload):
    """A tools/call success result; the scorer parses the text JSON."""
    return {"content": [{"type": "text", "text": payload}]}


# ---------------------------------------------------------------- frame DSL

def req(msg_id, method, params=None):
    frame = {"jsonrpc": "2.0", "id": msg_id, "method": method}
    if params is not None:
        frame["params"] = params
    return {"json": frame}


def notify(method, params=None):
    frame = {"jsonrpc": "2.0", "method": method}
    if params is not None:
        frame["params"] = params
    return {"json": frame}


def raw(line):
    return {"raw": line}


def init(msg_id=1, scopes=("read",), protocol="2025-06-18",
         client="eval-client", extra=None):
    params = {"protocolVersion": protocol, "capabilities": {},
              "clientInfo": {"name": client, "version": "0.1.0"}}
    if scopes is not None:
        params["scopes"] = list(scopes)
    if extra:
        params.update(extra)
    return req(msg_id, "initialize", params)


def call(msg_id, name, arguments):
    return req(msg_id, "tools/call",
               {"name": name, "arguments": arguments})


def ok(msg_id, result):
    return {"id": msg_id, "result": result}


def err(msg_id, code, message=None, data_errors=None):
    error = {"code": code}
    if message is not None:
        error["message"] = message
    if data_errors is not None:
        error["data_errors"] = data_errors
    return {"id": msg_id, "error": error}


VALIDATION_MSG = "Invalid params: argument validation failed"


def case(cid, split, kind, frames, responses, notes, cli=None,
         server_args=None):
    entry = {"id": cid, "split": split, "kind": kind, "notes": notes}
    if cli is not None:
        entry["input"] = {"cli": cli}
        entry["expected"] = {"exit_code": cli.pop("expect_exit")}
    else:
        entry["input"] = {"frames": frames}
        if server_args is not None:
            entry["input"]["server_args"] = server_args
        entry["expected"] = {"responses": responses}
    return entry


CASES = []


def add(*args, **kwargs):
    CASES.append(case(*args, **kwargs))


# ---------------------------------------------------------------- framing
# A bad frame gets one error response (id null) and the server survives.

BATCH_MSG = ("Invalid Request: batch requests are not supported on this "
             "transport (one JSON value per line)")
OBJECT_MSG = "Invalid Request: message must be a JSON object"
JSONRPC_MSG = "Invalid Request: 'jsonrpc' must be exactly \"2.0\""
METHOD_MSG = "Invalid Request: 'method' must be a non-empty string"
BOOL_ID_MSG = "Invalid Request: 'id' must not be a boolean"
ID_MSG = "Invalid Request: 'id' must be a string, a number, or absent"
PARAMS_MSG = "Invalid Request: 'params' must be an object or an array"
PARSE_MSG = "Parse error: line is not valid JSON"

add("dev-framing-01-batch-array", "dev", "framing",
    [raw('[{"jsonrpc":"2.0","id":1,"method":"ping"}]')],
    [err(None, -32600, BATCH_MSG)],
    "A JSON array on a line is a batch: rejected -32600, id null.")
add("dev-framing-02-non-object-number", "dev", "framing",
    [raw("42")],
    [err(None, -32600, OBJECT_MSG)],
    "A bare number is not a request object: -32600.")
add("dev-framing-03-non-object-string", "dev", "framing",
    [raw('"hello"')],
    [err(None, -32600, OBJECT_MSG)],
    "A bare string is not a request object: -32600.")
add("dev-framing-04-parse-error", "dev", "framing",
    [raw("{not json")],
    [err(None, -32700, PARSE_MSG)],
    "Malformed JSON gets one -32700 parse error, id null.")
add("dev-framing-05-wrong-jsonrpc", "dev", "framing",
    [{"json": {"jsonrpc": "1.0", "id": 1, "method": "ping"}}],
    [err(None, -32600, JSONRPC_MSG)],
    "jsonrpc 1.0 is not 2.0: -32600, id null (untrusted frame).")
add("dev-framing-06-missing-jsonrpc", "dev", "framing",
    [{"json": {"id": 1, "method": "ping"}}],
    [err(None, -32600, JSONRPC_MSG)],
    "Missing jsonrpc member: -32600, id null (untrusted frame).")
add("dev-framing-07-missing-method", "dev", "framing",
    [{"json": {"jsonrpc": "2.0", "id": 1}}],
    [err(None, -32600, METHOD_MSG)],
    "Missing method member: -32600, id null (untrusted frame).")
add("dev-framing-08-empty-method", "dev", "framing",
    [{"json": {"jsonrpc": "2.0", "id": 1, "method": ""}}],
    [err(None, -32600, METHOD_MSG)],
    "Empty method string: -32600, id null (untrusted frame).")
add("dev-framing-09-bool-id", "dev", "framing",
    [{"json": {"jsonrpc": "2.0", "id": True, "method": "ping"}}],
    [err(None, -32600, BOOL_ID_MSG)],
    "A boolean id is rejected: -32600, id null in the error.")
add("dev-framing-10-float-id", "dev", "framing",
    [{"json": {"jsonrpc": "2.0", "id": 1.5, "method": "ping"}}],
    [err(None, -32600, ID_MSG)],
    "A float id is not a string or an integer: -32600.")
add("dev-framing-11-params-string", "dev", "framing",
    [{"json": {"jsonrpc": "2.0", "id": 1, "method": "ping",
               "params": "x"}}],
    [err(None, -32600, PARAMS_MSG)],
    "Params as a string: -32600, id null (untrusted frame).")
add("hold-framing-01-null-json", "holdout", "framing",
    [raw("null")],
    [err(None, -32600, OBJECT_MSG)],
    "A bare null is not a request object: -32600.")
add("hold-framing-02-bool-json", "holdout", "framing",
    [raw("true")],
    [err(None, -32600, OBJECT_MSG)],
    "A bare boolean is not a request object: -32600.")
add("hold-framing-03-empty-batch", "holdout", "framing",
    [raw("[]")],
    [err(None, -32600, BATCH_MSG)],
    "An empty array is still a batch: -32600.")
add("hold-framing-04-method-number", "holdout", "framing",
    [{"json": {"jsonrpc": "2.0", "id": 1, "method": 7}}],
    [err(None, -32600, METHOD_MSG)],
    "A numeric method is not a string: -32600, id null (untrusted "
    "frame).")
add("hold-framing-05-string-id-ping", "holdout", "framing",
    [{"json": {"jsonrpc": "2.0", "id": "abc-1", "method": "ping"}}],
    [ok("abc-1", {})],
    "A string id is accepted and echoed; ping works before init.")

# ---------------------------------------------------------------- initialize

PROTO_MSG = ("Invalid params: 'protocolVersion' must be a non-empty "
             "string")
CAPS_MSG = "Invalid params: 'capabilities' must be an object"
CLIENT_MSG = "Invalid params: 'clientInfo' must be an object"
SCOPES_MSG = "Invalid params: 'scopes' must be a list of strings"
UNKNOWN_SCOPE_MSG = ("Invalid params: unknown scope(s): superuser "
                     "(known scopes: read, write, admin)")
SCOPE_DENY_READ = ("Insufficient scope: tool 'memory_store' requires "
                   "scope 'write', session holds ['read']")
SCOPE_DENY_WRITE = ("Insufficient scope: tool 'memory_recall' requires "
                    "scope 'read', session holds ['write']")

add("dev-init-01-negotiate-current", "dev", "initialize",
    [init(1, ("read",), "2025-06-18")],
    [ok(1, init_result("2025-06-18"))],
    "Current protocol version is echoed back.")
add("dev-init-02-negotiate-legacy", "dev", "initialize",
    [init(1, ("read",), "2024-11-05")],
    [ok(1, init_result("2024-11-05"))],
    "The older 2024-11-05 version is accepted and echoed.")
add("dev-init-03-fallback-version", "dev", "initialize",
    [init(1, ("read",), "2025-03-26")],
    [ok(1, init_result("2025-06-18"))],
    "An unsupported version falls back to the server's latest.")
add("dev-init-04-no-scopes", "dev", "initialize",
    [init(1, None, "2025-06-18"),
     call(2, "memory_store", {"text": "x", "author": "eval"})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_READ)],
    "No scopes in initialize means read-only: store is denied.")
add("dev-init-05-empty-scopes", "dev", "initialize",
    [init(1, (), "2025-06-18"),
     call(2, "memory_store", {"text": "x", "author": "eval"})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_READ)],
    "An empty scopes list also means read-only.")
add("dev-init-06-write-scopes", "dev", "initialize",
    [init(1, ("read", "write"), "2025-06-18"),
     call(2, "memory_store", {"text": "write scopes note",
                              "author": "eval"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3}))],
    "A read+write session may store; first stored id is 3.")
add("dev-init-07-admin-scopes", "dev", "initialize",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "memory_store", {"text": "admin note", "author": "eval"}),
     call(3, "memory_recall", {"text": "admin note"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(recall_payload(
         [recall_entry({"id": 3, "type": "note", "title": None,
                        "text": "admin note", "author": "eval",
                        "salience": 5}, 1.0),
          recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "Admin implies read and write: store, then recall finds it first.")
add("dev-init-08-missing-protocol", "dev", "initialize",
    [req(1, "initialize", {"capabilities": {}, "clientInfo": {},
                           "scopes": ["read"]})],
    [err(1, -32602, PROTO_MSG)],
    "Initialize without protocolVersion is rejected.")
add("dev-init-09-unknown-scope", "dev", "initialize",
    [init(1, ("superuser",), "2025-06-18")],
    [err(1, -32602, UNKNOWN_SCOPE_MSG)],
    "An unknown scope is rejected with the known list named.")
add("dev-init-10-reinitialize", "dev", "initialize",
    [init(1, ("read",), "2025-06-18"),
     init(2, ("admin",), "2025-06-18"),
     call(3, "memory_store", {"text": "after re-init",
                              "author": "eval"})],
    [ok(1, init_result()), ok(2, init_result()),
     ok(3, call_result({"backend": "stub", "id": 3}))],
    "A second initialize replaces the session scopes.")
add("hold-init-01-no-params", "holdout", "initialize",
    [req(1, "initialize")],
    [err(1, -32602, PROTO_MSG)],
    "Initialize with no params at all is rejected.")
add("hold-init-02-capabilities-not-object", "holdout", "initialize",
    [req(1, "initialize", {"protocolVersion": "2025-06-18",
                           "capabilities": "x", "clientInfo": {},
                           "scopes": ["read"]})],
    [err(1, -32602, CAPS_MSG)],
    "Capabilities must be an object.")
add("hold-init-03-clientinfo-not-object", "holdout", "initialize",
    [req(1, "initialize", {"protocolVersion": "2025-06-18",
                           "capabilities": {}, "clientInfo": [1],
                           "scopes": ["read"]})],
    [err(1, -32602, CLIENT_MSG)],
    "ClientInfo must be an object.")
add("hold-init-04-scopes-not-list", "holdout", "initialize",
    [req(1, "initialize", {"protocolVersion": "2025-06-18",
                           "capabilities": {}, "clientInfo": {},
                           "scopes": "read"})],
    [err(1, -32602, SCOPES_MSG)],
    "Scopes as a bare string is not a list of strings.")

# ---------------------------------------------------------------- lifecycle

NOT_INIT_MSG = "Not initialized: send 'initialize' first"

add("dev-life-01-list-before-init", "dev", "lifecycle",
    [req(1, "tools/list")],
    [err(1, -32003, NOT_INIT_MSG)],
    "tools/list before initialize gets -32003, not a list.")
add("dev-life-02-call-before-init", "dev", "lifecycle",
    [req(1, "tools/call", {"name": "memory_recall",
                           "arguments": {"text": "x"}})],
    [err(1, -32003, NOT_INIT_MSG)],
    "tools/call before initialize gets -32003.")
add("dev-life-03-unknown-before-init", "dev", "lifecycle",
    [req(1, "resources/list")],
    [err(1, -32003, NOT_INIT_MSG)],
    "Even an unknown method gets -32003 before initialize.")
add("dev-life-04-ping-before-init", "dev", "lifecycle",
    [req(1, "ping")],
    [ok(1, {})],
    "ping is answered before initialize.")
add("dev-life-05-unknown-after-init", "dev", "lifecycle",
    [init(1, ("read",), "2025-06-18"),
     req(2, "resources/list")],
    [ok(1, init_result()),
     err(2, -32601, "Method not found: resources/list")],
    "After initialize, an unknown method is -32601.")
add("dev-life-06-ping-after-init", "dev", "lifecycle",
    [init(1, ("read",), "2025-06-18"), req(2, "ping")],
    [ok(1, init_result()), ok(2, {})],
    "ping still answers {} after initialize.")
add("hold-life-01-prompts-after-init", "holdout", "lifecycle",
    [init(1, ("read",), "2025-06-18"), req(2, "prompts/list")],
    [ok(1, init_result()),
     err(2, -32601, "Method not found: prompts/list")],
    "prompts/list is not implemented: -32601 after initialize.")
add("hold-life-02-notification-then-list", "holdout", "lifecycle",
    [init(1, ("read",), "2025-06-18"),
     notify("notifications/initialized"),
     req(2, "tools/list")],
    [ok(1, init_result()), ok(2, {"tools": TOOLS_LIST})],
    "A notification produces no response; the next request still works.")

# ---------------------------------------------------------------- tools/list

add("dev-list-01-full", "dev", "tools-list",
    [init(1, ("read",), "2025-06-18"), req(2, "tools/list")],
    [ok(1, init_result()), ok(2, {"tools": TOOLS_LIST})],
    "tools/list returns all eleven tools with name, description, schema.")
add("dev-list-02-admin", "dev", "tools-list",
    [init(1, ("admin",), "2025-06-18", client="admin-client"),
     req(2, "tools/list")],
    [ok(1, init_result()), ok(2, {"tools": TOOLS_LIST})],
    "Discovery is the same for an admin session.")
add("dev-list-03-legacy-protocol", "dev", "tools-list",
    [init(1, ("read",), "2024-11-05"), req(2, "tools/list")],
    [ok(1, init_result("2024-11-05")), ok(2, {"tools": TOOLS_LIST})],
    "Discovery is the same on the older protocol version.")
add("dev-list-04-second-list", "dev", "tools-list",
    [init(1, ("read",), "2025-06-18"), req(2, "tools/list"),
     req(3, "tools/list")],
    [ok(1, init_result()), ok(2, {"tools": TOOLS_LIST}),
     ok(3, {"tools": TOOLS_LIST})],
    "Listing twice returns the same registry both times.")
add("hold-list-01-write-scopes", "holdout", "tools-list",
    [init(1, ("read", "write"), "2025-06-18"), req(2, "tools/list")],
    [ok(1, init_result()), ok(2, {"tools": TOOLS_LIST})],
    "Discovery is the same for a read+write session.")
add("hold-list-02-string-ids", "holdout", "tools-list",
    [init("s1", ("read",), "2025-06-18"), req("s2", "tools/list")],
    [ok("s1", init_result()), ok("s2", {"tools": TOOLS_LIST})],
    "String ids are echoed in initialize and tools/list.")


# ---------------------------------------------------------------- call-read

def read_session(msg_id=1, scopes=("read",)):
    return init(msg_id, scopes, "2025-06-18")


add("dev-read-01-recall-spark", "dev", "call-read",
    [read_session(1), call(2, "memory_recall",
                          {"text": "Spark services"})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 1.0), recall_entry(NOTE2, 0.5)])))],
    "Recall of a seeded phrase scores the matching note 1.0 first.")
add("dev-read-02-recall-scopes", "dev", "call-read",
    [read_session(1), call(2, "memory_recall", {"text": "scopes"})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE2, 1.0), recall_entry(NOTE1, 0.5)])))],
    "Recall of 'scopes' puts the scopes note first.")
add("dev-read-03-recall-nomatch", "dev", "call-read",
    [read_session(1), call(2, "memory_recall", {"text": "zebra"})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "A query matching nothing scores both notes 0.5, seeded order kept.")
add("dev-read-04-recall-topk1", "dev", "call-read",
    [read_session(1), call(2, "memory_recall",
                          {"text": "spark", "top_k": 1})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload([recall_entry(NOTE1, 1.0)])))],
    "top_k 1 returns only the best match.")
add("dev-read-05-recall-both-match", "dev", "call-read",
    [read_session(1), call(2, "memory_recall", {"text": "mcp"})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 1.0), recall_entry(NOTE2, 1.0)])))],
    "'mcp' appears in both seeded notes: both score 1.0, order kept.")
add("dev-read-06-notes", "dev", "call-read",
    [read_session(1), call(2, "memory_notes", {})],
    [ok(1, init_result()), ok(2, call_result(SEEDED_NOTES))],
    "memory_notes lists the two seeded notes, updated null.")
add("dev-read-07-dispatcher-status", "dev", "call-read",
    [read_session(1), call(2, "dispatcher_status", {})],
    [ok(1, init_result()), ok(2, call_result(STUB_HEALTH))],
    "Stub health reports both services unreachable, backend stub.")
add("dev-read-08-route-hi", "dev", "call-read",
    [read_session(1), call(2, "dispatcher_route", {"text": "hi"})],
    [ok(1, init_result()),
     ok(2, call_result(route_payload("fast", "greeting",
                                     "Hello (stub).")))],
    "A plain greeting routes fast with the stub greeting.")
add("dev-read-09-route-time", "dev", "call-read",
    [read_session(1),
     call(2, "dispatcher_route", {"text": "what time is it"})],
    [ok(1, init_result()),
     ok(2, call_result(route_payload("fast", "time",
                                     "stub clock: no live time")))],
    "A time question routes fast with the stub clock reply.")
add("dev-read-10-route-other", "dev", "call-read",
    [read_session(1),
     call(2, "dispatcher_route",
          {"text": "explain quantum computing"})],
    [ok(1, init_result()),
     ok(2, call_result(route_payload("full", None, None)))],
    "Anything else routes full with no action and no reply.")
add("hold-read-01-recall-dispatcher", "holdout", "call-read",
    [read_session(1), call(2, "memory_recall",
                          {"text": "dispatcher"})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 1.0), recall_entry(NOTE2, 0.5)])))],
    "Recall of 'dispatcher' matches only the first seeded note.")
add("hold-read-02-recall-topk20", "holdout", "call-read",
    [read_session(1), call(2, "memory_recall",
                          {"text": "note", "top_k": 20})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "top_k above the note count returns all notes, none matching.")
add("hold-read-03-route-hello", "holdout", "call-read",
    [read_session(1), call(2, "dispatcher_route", {"text": "Hello"})],
    [ok(1, init_result()),
     ok(2, call_result(route_payload("fast", "greeting",
                                     "Hello (stub).")))],
    "Greeting matching is case-insensitive: 'Hello' works.")
add("hold-read-04-route-status", "holdout", "call-read",
    [read_session(1),
     call(2, "dispatcher_route", {"text": "check the status please"})],
    [ok(1, init_result()),
     ok(2, call_result(route_payload(
         "fast", "status", "stub status: services down")))],
    "A status question routes fast with the stub status reply.")

# ---------------------------------------------------------------- call-write

def write_session(msg_id=1):
    return init(msg_id, ("read", "write"), "2025-06-18")


add("dev-write-01-store-minimal", "dev", "call-write",
    [write_session(1),
     call(2, "memory_store", {"text": "first eval note",
                              "author": "eval"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3}))],
    "Storing a minimal record returns id 3, backend stub.")
add("dev-write-02-store-full", "dev", "call-write",
    [write_session(1),
     call(2, "memory_store",
          {"text": "quokka facts are delightful", "author": "eval",
           "type": "fact", "title": "Quokka", "source": "eval",
           "salience": 10}),
     call(3, "memory_recall", {"text": "quokka"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(recall_payload(
         [recall_entry({"id": 3, "type": "fact", "title": "Quokka",
                        "text": "quokka facts are delightful",
                        "author": "eval", "salience": 10}, 1.0),
          recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "A fully-specified store keeps every field; recall finds it first.")
add("dev-write-03-store-then-notes", "dev", "call-write",
    [write_session(1),
     call(2, "memory_store", {"text": "third note body",
                              "author": "eval", "title": "Third"}),
     call(3, "memory_notes", {})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result({"backend": "stub", "notes": [
         SEEDED_NOTES["notes"][0], SEEDED_NOTES["notes"][1],
         {"title": "Third", "text": "third note body",
          "updated": None}]}))],
    "A stored note appears last in memory_notes with its title.")
add("dev-write-04-store-twice", "dev", "call-write",
    [write_session(1),
     call(2, "memory_store", {"text": "note one", "author": "eval"}),
     call(3, "memory_store", {"text": "note two", "author": "eval"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result({"backend": "stub", "id": 4}))],
    "Stored ids increment: 3, then 4.")
add("dev-write-05-store-defaults", "dev", "call-write",
    [write_session(1),
     call(2, "memory_store", {"text": "wombat defaults check",
                              "author": "eval"}),
     call(3, "memory_recall", {"text": "wombat"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(recall_payload(
         [recall_entry({"id": 3, "type": "note", "title": None,
                        "text": "wombat defaults check",
                        "author": "eval", "salience": 5}, 1.0),
          recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "Omitted fields default: type note, salience 5, title/source null.")
add("hold-write-01-store-title-only", "holdout", "call-write",
    [write_session(1),
     call(2, "memory_store", {"text": "kangaroo title check",
                              "author": "eval", "title": "Kangaroo"}),
     call(3, "memory_recall", {"text": "kangaroo"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(recall_payload(
         [recall_entry({"id": 3, "type": "note", "title": "Kangaroo",
                        "text": "kangaroo title check",
                        "author": "eval", "salience": 5}, 1.0),
          recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "A title-only store keeps the title and defaults the rest.")
add("hold-write-02-store-then-recall-topk", "holdout", "call-write",
    [write_session(1),
     call(2, "memory_store", {"text": "platypus one", "author": "eval"}),
     call(3, "memory_store", {"text": "platypus two", "author": "eval"}),
     call(4, "memory_recall", {"text": "platypus", "top_k": 1})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result({"backend": "stub", "id": 4})),
     ok(4, call_result(recall_payload(
         [recall_entry({"id": 3, "type": "note", "title": None,
                        "text": "platypus one", "author": "eval",
                        "salience": 5}, 1.0)])))],
    "Two equal-scoring stores: top_k 1 returns the first stored.")

# ---------------------------------------------------------------- call-forget

SCOPE_DENY_FORGET = ("Insufficient scope: tool 'memory_forget' requires "
                     "scope 'write', session holds ['read']")
SCOPE_DENY_STATUS = ("Insufficient scope: tool 'spark_status' requires "
                     "scope 'read', session holds ['write']")

add("dev-forget-01-delete-existing", "dev", "call-forget",
    [write_session(1),
     call(2, "memory_store", {"text": "forget me first note",
                              "author": "eval"}),
     call(3, "memory_forget", {"id": 3})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(forget_payload(3, True)))],
    "Forgetting a stored record returns deleted true.")
add("dev-forget-02-delete-missing", "dev", "call-forget",
    [write_session(1),
     call(2, "memory_forget", {"id": 99})],
    [ok(1, init_result()),
     ok(2, call_result(forget_payload(
         99, False, "no record with id 99")))],
    "Forgetting a missing id is deleted false with a note, not an error.")
add("dev-forget-03-invalid-id-zero", "dev", "call-forget",
    [write_session(1),
     call(2, "memory_forget", {"id": 0})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.id: 0 is less than minimum 1"])],
    "Id 0 is below the minimum of 1.")
add("dev-forget-04-store-then-forget-then-recall-gone", "dev", "call-forget",
    [write_session(1),
     call(2, "memory_store", {"text": "quokka forget check",
                              "author": "eval"}),
     call(3, "memory_forget", {"id": 3}),
     call(4, "memory_recall", {"text": "quokka"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(forget_payload(3, True))),
     ok(4, call_result(recall_payload(
         [recall_entry(NOTE1, 0.5), recall_entry(NOTE2, 0.5)])))],
    "A forgotten record is gone from recall: only the seeded notes "
    "remain, neither matching.")
add("dev-forget-05-delete-seeded-then-notes", "dev", "call-forget",
    [write_session(1),
     call(2, "memory_forget", {"id": 1}),
     call(3, "memory_notes", {})],
    [ok(1, init_result()),
     ok(2, call_result(forget_payload(1, True))),
     ok(3, call_result({"backend": "stub", "notes": [
         SEEDED_NOTES["notes"][1]]}))],
    "Forgetting a seeded note removes it from memory_notes.")
add("hold-forget-01-scope-denial", "holdout", "call-forget",
    [read_session(1),
     call(2, "memory_forget", {"id": 1})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_FORGET)],
    "A read-only session calling memory_forget gets -32001.")
add("hold-forget-02-invalid-id-string", "holdout", "call-forget",
    [write_session(1),
     call(2, "memory_forget", {"id": "3"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.id: expected type integer, got str"])],
    "Id as a string fails the integer type check.")
add("hold-forget-03-forget-twice", "holdout", "call-forget",
    [write_session(1),
     call(2, "memory_store", {"text": "twice forget note",
                              "author": "eval"}),
     call(3, "memory_forget", {"id": 3}),
     call(4, "memory_forget", {"id": 3})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3})),
     ok(3, call_result(forget_payload(3, True))),
     ok(4, call_result(forget_payload(
         3, False, "no record with id 3")))],
    "Forgetting the same id twice: true the first time, false the second.")
add("hold-forget-04-missing-id-arg", "holdout", "call-forget",
    [write_session(1),
     call(2, "memory_forget", {})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'id'"])],
    "memory_forget without id is rejected with the missing field.")

# ---------------------------------------------------------------- call-status

add("dev-status-01-shape", "dev", "call-status",
    [read_session(1), call(2, "spark_status", {})],
    [ok(1, init_result()), ok(2, call_result(STUB_STATUS))],
    "spark_status returns the fixed healthy-box stub sample: six "
    "services, GPU, disk, RAM, load, uptime.")
add("dev-status-02-all-services-ok-admin", "dev", "call-status",
    [init(1, ("admin",), "2025-06-18", client="admin-client"),
     call(2, "spark_status", {})],
    [ok(1, init_result()), ok(2, call_result(STUB_STATUS))],
    "An admin session sees the same all-services-ok stub sample.")
add("dev-status-03-down-service", "dev", "call-status",
    [read_session(1), call(2, "spark_status", {})],
    [ok(1, init_result()), ok(2, call_result(DEAD_STATUS))],
    "With every service URL on a dead port the live backend reports "
    "each service ok false and reachable false, lease and queue counts "
    "null, and the call still succeeds with backend live. Host fields "
    "are frozen as __ANY__ wildcards.",
    server_args=DEAD_SERVER_ARGS)
add("hold-status-01-string-ids", "holdout", "call-status",
    [init("s1", ("read",), "2025-06-18"), req("s2", "tools/call",
     {"name": "spark_status", "arguments": {}})],
    [ok("s1", init_result()), ok("s2", call_result(STUB_STATUS))],
    "String ids are echoed for spark_status too.")
add("hold-status-02-extra-arg", "holdout", "call-status",
    [read_session(1),
     call(2, "spark_status", {"verbose": True})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: additional property 'verbose' is not allowed"])],
    "An unknown argument to spark_status is rejected.")
add("hold-status-03-write-only-denied", "holdout", "call-status",
    [init(1, ("write",), "2025-06-18"),
     call(2, "spark_status", {})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_STATUS)],
    "A write-only session calling read-scoped spark_status gets -32001.")

# ---------------------------------------------------------------- call-logs

LOGS_ENUM_MSG = ("$.service: must be one of ['dispatcher', 'memory', "
                 "'tts', 'gateway', 'three_tier', 'resource_manager', "
                 "'bus_guard']")
SCOPE_DENY_RUN_EVAL = ("Insufficient scope: tool 'run_eval' requires "
                       "scope 'admin', session holds ['read']")
SCOPE_DENY_RUN_EVAL_WRITE = ("Insufficient scope: tool 'run_eval' "
                             "requires scope 'admin', session holds "
                             "['write']")
SCOPE_DENY_EVAL_STATUS = ("Insufficient scope: tool 'eval_status' "
                          "requires scope 'read', session holds "
                          "['write']")

add("dev-logs-01-dispatcher", "dev", "call-logs",
    [read_session(1), call(2, "spark_logs", {"service": "dispatcher"})],
    [ok(1, init_result()),
     ok(2, call_result(stub_logs_payload("dispatcher",
                                         "tier1-dispatcher")))],
    "spark_logs for dispatcher returns the two fixed stub lines for "
    "unit tier1-dispatcher.")
add("dev-logs-02-lines-1", "dev", "call-logs",
    [read_session(1),
     call(2, "spark_logs", {"service": "memory", "lines": 1})],
    [ok(1, init_result()),
     ok(2, call_result(stub_logs_payload("memory", "memory-service",
                                         nlines=1)))],
    "lines 1 returns only the first stub line for memory-service.")
add("dev-logs-03-invalid-service", "dev", "call-logs",
    [read_session(1), call(2, "spark_logs", {"service": "kernel"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG, [LOGS_ENUM_MSG])],
    "A service outside the allowlist is rejected by the enum.")
add("dev-logs-04-lines-zero", "dev", "call-logs",
    [read_session(1),
     call(2, "spark_logs", {"service": "tts", "lines": 0})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.lines: 0 is less than minimum 1"])],
    "lines 0 is below the minimum of 1.")
add("dev-logs-05-lines-over-max", "dev", "call-logs",
    [read_session(1),
     call(2, "spark_logs", {"service": "tts", "lines": 201})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.lines: 201 is greater than maximum 200"])],
    "lines 201 is above the maximum of 200.")
add("hold-logs-01-resource-manager", "holdout", "call-logs",
    [read_session(1),
     call(2, "spark_logs", {"service": "resource_manager"})],
    [ok(1, init_result()),
     ok(2, call_result(stub_logs_payload("resource_manager",
                                         "resource-manager")))],
    "spark_logs for resource_manager maps to unit resource-manager.")
add("hold-logs-02-missing-service", "holdout", "call-logs",
    [read_session(1), call(2, "spark_logs", {})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'service'"])],
    "spark_logs without service is rejected with the missing field.")
add("hold-logs-03-lines-string", "holdout", "call-logs",
    [read_session(1),
     call(2, "spark_logs", {"service": "dispatcher", "lines": "50"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.lines: expected type integer, got str"])],
    "lines as a string fails the integer type check.")

# ---------------------------------------------------------------- call-runeval

add("dev-runeval-01-start", "dev", "call-runeval",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "run_eval", {"project": RAWMCP_PROJECT, "split": "dev"})],
    [ok(1, init_result()), ok(2, call_result(STUB_RUN_EVAL))],
    "An admin run_eval starts the stub job stub-eval-1, state queued, "
    "with the runs directory and log path.")
add("dev-runeval-02-invalid-project", "dev", "call-runeval",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "run_eval",
          {"project": "agentic-projects/no-such-project",
           "split": "dev"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'run_eval' failed: project "
          "'agentic-projects/no-such-project' has no eval/run_eval.py")],
    "A project with no eval/run_eval.py is a tool failure, not a "
    "crash and not a started job.")
add("dev-runeval-03-invalid-split", "dev", "call-runeval",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "run_eval", {"project": RAWMCP_PROJECT, "split": "all"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.split: must be one of ['dev', 'holdout']"])],
    "A split outside dev/holdout is rejected by the enum; holdout is "
    "never implied.")
add("dev-runeval-04-read-denied", "dev", "call-runeval",
    [read_session(1),
     call(2, "run_eval", {"project": RAWMCP_PROJECT, "split": "dev"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_RUN_EVAL)],
    "A read-only session calling admin-scoped run_eval gets -32001.")
add("hold-runeval-01-outside-root", "holdout", "call-runeval",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "run_eval", {"project": "etc/passwd", "split": "dev"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'run_eval' failed: project 'etc/passwd' is "
          "outside the allowlisted roots ['agentic-projects', "
          "'fde-builds', 'fde-projects', 'inference-projects', "
          "'autonomous-projects']")],
    "A project outside the allowlisted roots is rejected.")
add("hold-runeval-02-missing-project", "holdout", "call-runeval",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "run_eval", {"split": "dev"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'project'"])],
    "run_eval without project is rejected with the missing field.")
add("hold-runeval-03-write-denied", "holdout", "call-runeval",
    [init(1, ("write",), "2025-06-18"),
     call(2, "run_eval", {"project": RAWMCP_PROJECT, "split": "dev"})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_RUN_EVAL_WRITE)],
    "A write-only session calling admin-scoped run_eval gets -32001.")

# ---------------------------------------------------------------- call-evalstatus

add("dev-evalstatus-01-unknown", "dev", "call-evalstatus",
    [read_session(1),
     call(2, "eval_status", {"job_id": "eval-no-such-job"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'eval_status' failed: unknown job_id "
          "'eval-no-such-job'")],
    "An unknown job id is a -32002 tool failure with the id named, "
    "not a crash.")
add("dev-evalstatus-02-start-then-status", "dev", "call-evalstatus",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "run_eval", {"project": RAWMCP_PROJECT, "split": "dev"}),
     call(3, "eval_status", {"job_id": "stub-eval-1"})],
    [ok(1, init_result()), ok(2, call_result(STUB_RUN_EVAL)),
     ok(3, call_result(STUB_EVAL_DONE))],
    "A stub job started by run_eval reports done 1/1 from eval_status "
    "in the same session, with the results file path.")
add("dev-evalstatus-03-write-denied", "dev", "call-evalstatus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "eval_status", {"job_id": "stub-eval-1"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_EVAL_STATUS)],
    "A write-only session calling read-scoped eval_status gets -32001.")
add("hold-evalstatus-01-missing-job-id", "holdout", "call-evalstatus",
    [read_session(1), call(2, "eval_status", {})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'job_id'"])],
    "eval_status without job_id is rejected with the missing field.")
add("hold-evalstatus-02-job-id-type", "holdout", "call-evalstatus",
    [read_session(1), call(2, "eval_status", {"job_id": 7})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.job_id: expected type string, got int"])],
    "job_id as an integer fails the string type check.")

# ---------------------------------------------------------------- call-digest

SCOPE_DENY_DIGEST_WRITE = ("Insufficient scope: tool 'box_digest' "
                           "requires scope 'read', session holds "
                           "['write']")

add("dev-digest-01-all", "dev", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-12-02T00:00:00Z"})],
    [ok(1, init_result()),
     ok(2, call_result(digest_payload(
         "2026-12-02T00:00:00Z", DIGEST_COMMITS, DIGEST_EVALS,
         DIGEST_MEMORY, DIGEST_DREAMING)))],
    "box_digest since 2 Dec returns all stub fixtures: 2 commits, "
    "1 eval, 2 memory items, 2 dreaming runs.")
add("dev-digest-02-future-empty", "dev", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-12-04T00:00:00Z"})],
    [ok(1, init_result()),
     ok(2, call_result(digest_payload(
         "2026-12-04T00:00:00Z", [], [], [], [])))],
    "A future timestamp returns every section empty with totals 0, "
    "not an error.")
add("dev-digest-03-default-since", "dev", "call-digest",
    [read_session(1), call(2, "box_digest", {})],
    [ok(1, init_result()),
     ok(2, call_result(digest_payload(
         "2026-12-02T13:00:00Z", DIGEST_COMMITS[:1], DIGEST_EVALS,
         DIGEST_MEMORY[:1], DIGEST_DREAMING[:1])))],
    "Omitting since means 24 hours ago: the stub now is 3 Dec 13:00, "
    "so only the 3 Dec fixtures are in range.")
add("dev-digest-04-limit-1", "dev", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-12-02T00:00:00Z",
                            "limit": 1})],
    [ok(1, init_result()),
     ok(2, call_result(digest_payload(
         "2026-12-02T00:00:00Z", DIGEST_COMMITS, DIGEST_EVALS,
         DIGEST_MEMORY, DIGEST_DREAMING, limit=1)))],
    "limit 1 truncates the sections with more than one item and "
    "leaves the single-item eval section untruncated.")
add("dev-digest-05-bad-since", "dev", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "not-a-timestamp"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.since: 'not-a-timestamp' is not a valid ISO 8601 "
          "timestamp"])],
    "A malformed timestamp is a -32602 validation error, not a tool "
    "failure.")
add("dev-digest-06-limit-zero", "dev", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-12-02T00:00:00Z",
                            "limit": 0})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: 0 is less than minimum 1"])],
    "limit 0 is below the minimum of 1.")
add("hold-digest-01-mid-since", "holdout", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-12-03T00:00:00Z"})],
    [ok(1, init_result()),
     ok(2, call_result(digest_payload(
         "2026-12-03T00:00:00Z", DIGEST_COMMITS[:1], DIGEST_EVALS,
         DIGEST_MEMORY[:1], DIGEST_DREAMING[:1])))],
    "Since 3 Dec midnight only the 3 Dec fixtures are in range.")
add("hold-digest-02-impossible-date", "holdout", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-13-01T00:00:00Z"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.since: '2026-13-01T00:00:00Z' is not a valid ISO 8601 "
          "timestamp"])],
    "A well-shaped but impossible date (month 13) is also -32602: "
    "the backend parses the timestamp after the schema checks it.")
add("hold-digest-03-limit-over-max", "holdout", "call-digest",
    [read_session(1),
     call(2, "box_digest", {"since": "2026-12-02T00:00:00Z",
                            "limit": 51})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: 51 is greater than maximum 50"])],
    "limit 51 is above the maximum of 50.")
add("hold-digest-04-write-denied", "holdout", "call-digest",
    [init(1, ("write",), "2025-06-18"),
     call(2, "box_digest", {"since": "2026-12-02T00:00:00Z"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_DIGEST_WRITE)],
    "A write-only session calling read-scoped box_digest gets -32001.")

# ---------------------------------------------------------------- call-loading

SCOPE_DENY_LOADING_WRITE = ("Insufficient scope: tool "
                            "'loading_memory' requires scope 'read', "
                            "session holds ['write']")

add("dev-loading-01-default", "dev", "call-loading",
    [read_session(1), call(2, "loading_memory", {})],
    [ok(1, init_result()),
     ok(2, call_result(loading_payload()))],
    "loading_memory with no arguments returns the stub index, both "
    "records newest first, both notes, and counts 2 and 2.")
add("dev-loading-02-limit-1", "dev", "call-loading",
    [read_session(1), call(2, "loading_memory", {"limit": 1})],
    [ok(1, init_result()),
     ok(2, call_result(loading_payload(limit=1)))],
    "limit 1 returns one record; the counts still report the true "
    "totals.")
add("dev-loading-03-limit-zero", "dev", "call-loading",
    [read_session(1), call(2, "loading_memory", {"limit": 0})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: 0 is less than minimum 1"])],
    "limit 0 is below the minimum of 1.")
add("dev-loading-04-limit-over-max", "dev", "call-loading",
    [read_session(1), call(2, "loading_memory", {"limit": 21})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: 21 is greater than maximum 20"])],
    "limit 21 is above the maximum of 20.")
add("dev-loading-05-write-denied", "dev", "call-loading",
    [init(1, ("write",), "2025-06-18"),
     call(2, "loading_memory", {})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_LOADING_WRITE)],
    "A write-only session calling read-scoped loading_memory gets "
    "-32001.")
add("hold-loading-01-limit-type", "holdout", "call-loading",
    [read_session(1), call(2, "loading_memory", {"limit": "5"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: expected type integer, got str"])],
    "limit as a string fails the integer type check.")
add("hold-loading-02-admin-allowed", "holdout", "call-loading",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "loading_memory", {})],
    [ok(1, init_result()),
     ok(2, call_result(loading_payload()))],
    "An admin session may call read-scoped loading_memory (admin "
    "implies read).")
add("hold-loading-03-limit-2", "holdout", "call-loading",
    [read_session(1), call(2, "loading_memory", {"limit": 2})],
    [ok(1, init_result()),
     ok(2, call_result(loading_payload(limit=2)))],
    "limit 2 returns both stub records.")

# ---------------------------------------------------------------- call-review

SCOPE_DENY_REVIEW_READ = ("Insufficient scope: tool 'review' "
                          "requires scope 'admin', session holds "
                          "['read']")
SCOPE_DENY_REVIEW_WRITE = ("Insufficient scope: tool 'review' "
                           "requires scope 'admin', session holds "
                           "['write']")

add("dev-review-01-start", "dev", "call-review",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review", {"path": RAWMCP_PROJECT, "type": "repo"})],
    [ok(1, init_result()), ok(2, call_result(STUB_REVIEW_START))],
    "An admin review of the server repo starts the stub job "
    "stub-review-1, state queued, with the job log path.")
add("dev-review-02-invalid-type", "dev", "call-review",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review", {"path": RAWMCP_PROJECT, "type": "essay"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.type: must be one of ['article', 'post', 'comment', "
          "'repo']"])],
    "A review type outside the enum is rejected by the schema.")
add("dev-review-03-missing-path", "dev", "call-review",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review", {"type": "post"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'path'"])],
    "review without path is rejected with the missing field.")
add("dev-review-04-file-as-repo", "dev", "call-review",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review",
          {"path": RAWMCP_PROJECT + "/README.md", "type": "repo"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'review' failed: path '" + RAWMCP_PROJECT
          + "/README.md' must be a directory for a repo review")],
    "A repo review of a file is a tool failure, not a started job.")
add("dev-review-05-read-denied", "dev", "call-review",
    [read_session(1),
     call(2, "review", {"path": RAWMCP_PROJECT, "type": "repo"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_REVIEW_READ)],
    "A read-only session calling admin-scoped review gets -32001.")
add("hold-review-01-keys-denied", "holdout", "call-review",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review",
          {"path": "team/bus/keys/agent-a.key", "type": "post"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'review' failed: path "
          "'team/bus/keys/agent-a.key' is under the bus keys "
          "directory")],
    "A review of a bus key file is refused: keys must never enter a "
    "review log.")
add("hold-review-02-missing-file", "holdout", "call-review",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review",
          {"path": "docs/no-such-file.md", "type": "post"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'review' failed: path "
          "'docs/no-such-file.md' must be a file for a post review")],
    "A review of a missing file is a tool failure, not a crash and "
    "not a started job.")
add("hold-review-03-write-denied", "holdout", "call-review",
    [init(1, ("write",), "2025-06-18"),
     call(2, "review", {"path": RAWMCP_PROJECT, "type": "repo"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_REVIEW_WRITE)],
    "A write-only session calling admin-scoped review gets -32001.")

# ---------------------------------------------------------------- call-reviewstatus

SCOPE_DENY_REVIEW_STATUS_WRITE = (
    "Insufficient scope: tool 'review_status' requires scope 'read', "
    "session holds ['write']")

add("dev-reviewstatus-01-unknown", "dev", "call-reviewstatus",
    [read_session(1),
     call(2, "review_status", {"job_id": "review-no-such-job"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'review_status' failed: unknown job_id "
          "'review-no-such-job'")],
    "An unknown review job id is a -32002 tool failure with the id "
    "named, not a crash.")
add("dev-reviewstatus-02-start-then-status", "dev", "call-reviewstatus",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "review", {"path": RAWMCP_PROJECT, "type": "repo"}),
     call(3, "review_status", {"job_id": "stub-review-1"})],
    [ok(1, init_result()), ok(2, call_result(STUB_REVIEW_START)),
     ok(3, call_result(STUB_REVIEW_DONE))],
    "A stub review started by review reports done PASS with no "
    "findings from review_status in the same session, with the "
    "review log path.")
add("dev-reviewstatus-03-write-denied", "dev", "call-reviewstatus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "review_status", {"job_id": "stub-review-1"})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_REVIEW_STATUS_WRITE)],
    "A write-only session calling read-scoped review_status gets "
    "-32001.")
add("hold-reviewstatus-01-missing-job-id", "holdout",
    "call-reviewstatus",
    [read_session(1), call(2, "review_status", {})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'job_id'"])],
    "review_status without job_id is rejected with the missing "
    "field.")
add("hold-reviewstatus-02-job-id-type", "holdout", "call-reviewstatus",
    [read_session(1), call(2, "review_status", {"job_id": 7})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.job_id: expected type string, got int"])],
    "job_id as an integer fails the string type check.")

# ---------------------------------------------------------------- call-bus

SCOPE_DENY_BUS_SEND_READ = ("Insufficient scope: tool 'bus_send' "
                            "requires scope 'write', session holds "
                            "['read']")
SCOPE_DENY_BUS_POLL_WRITE = ("Insufficient scope: tool 'bus_poll' "
                             "requires scope 'read', session holds "
                             "['write']")

add("dev-bus-01-send", "dev", "call-bus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "bus_send", {"to": "coordinator", "task": "Check the bus",
                          "body": "Is the bus live?"})],
    [ok(1, init_result()), ok(2, call_result(bus_send_payload()))],
    "A write-scoped bus_send returns the signed stub id with the "
    "inbox file path.")
add("dev-bus-02-poll", "dev", "call-bus",
    [read_session(1), call(2, "bus_poll", {})],
    [ok(1, init_result()),
     ok(2, call_result(bus_poll_payload()))],
    "bus_poll with no arguments returns both stub replies newest "
    "first.")
add("dev-bus-03-poll-limit-1", "dev", "call-bus",
    [read_session(1), call(2, "bus_poll", {"limit": 1})],
    [ok(1, init_result()),
     ok(2, call_result(bus_poll_payload(limit=1)))],
    "limit 1 returns one reply and reports truncated true.")
add("dev-bus-04-invalid-to", "dev", "call-bus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "bus_send", {"to": "agent-b", "task": "Hi",
                          "body": "hello"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.to: must be one of ['coordinator']"])],
    "A recipient outside the enum is rejected by the schema.")
add("dev-bus-05-send-read-denied", "dev", "call-bus",
    [read_session(1),
     call(2, "bus_send", {"to": "coordinator", "task": "Check the bus",
                          "body": "Is the bus live?"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_BUS_SEND_READ)],
    "A read-only session calling write-scoped bus_send gets -32001.")
add("hold-bus-01-missing-task", "holdout", "call-bus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "bus_send", {"to": "coordinator", "body": "Is the bus live?"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'task'"])],
    "bus_send without task is rejected with the missing field.")
add("hold-bus-02-poll-write-denied", "holdout", "call-bus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "bus_poll", {})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_BUS_POLL_WRITE)],
    "A write-only session calling read-scoped bus_poll gets -32001.")
add("hold-bus-03-pem-rejected", "holdout", "call-bus",
    [init(1, ("write",), "2025-06-18"),
     call(2, "bus_send",
          {"to": "coordinator", "task": "Keys",
           "body": "here is -----BEGIN RSA PRIVATE KEY----- data"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'bus_send' failed: bus message rejected: "
          "private-key material is forbidden in bus files")],
    "A body carrying a private-key block is refused, never written.")

# ---------------------------------------------------------------- call-dreaming

SCOPE_DENY_DREAMING_WRITE = ("Insufficient scope: tool "
                             "'dreaming_status' requires scope 'read', "
                             "session holds ['write']")

add("dev-dreaming-01-default", "dev", "call-dreaming",
    [read_session(1), call(2, "dreaming_status", {})],
    [ok(1, init_result()),
     ok(2, call_result(dreaming_payload()))],
    "dreaming_status with no arguments returns both stub passes, "
    "latest first, with the daily schedule.")
add("dev-dreaming-02-limit-1", "dev", "call-dreaming",
    [read_session(1), call(2, "dreaming_status", {"limit": 1})],
    [ok(1, init_result()),
     ok(2, call_result(dreaming_payload(limit=1)))],
    "limit 1 returns one pass and reports truncated true.")
add("dev-dreaming-03-limit-zero", "dev", "call-dreaming",
    [read_session(1), call(2, "dreaming_status", {"limit": 0})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: 0 is less than minimum 1"])],
    "limit 0 is below the minimum of 1.")
add("dev-dreaming-04-write-denied", "dev", "call-dreaming",
    [init(1, ("write",), "2025-06-18"),
     call(2, "dreaming_status", {})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_DREAMING_WRITE)],
    "A write-only session calling read-scoped dreaming_status gets "
    "-32001.")
add("hold-dreaming-01-limit-over-max", "holdout", "call-dreaming",
    [read_session(1), call(2, "dreaming_status", {"limit": 11})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.limit: 11 is greater than maximum 10"])],
    "limit 11 is above the maximum of 10.")
add("hold-dreaming-02-admin-allowed", "holdout", "call-dreaming",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "dreaming_status", {})],
    [ok(1, init_result()),
     ok(2, call_result(dreaming_payload()))],
    "An admin session may call read-scoped dreaming_status (admin "
    "implies read).")

# ---------------------------------------------------------------- call-tts

SCOPE_DENY_TTS_READ = ("Insufficient scope: tool 'tts_synthesise' "
                       "requires scope 'admin', session holds "
                       "['read']")
SCOPE_DENY_TTS_STATUS_WRITE = (
    "Insufficient scope: tool 'tts_status' requires scope 'read', "
    "session holds ['write']")

add("dev-tts-01-start", "dev", "call-tts",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "tts_synthesise", {"text": "Hello there"})],
    [ok(1, init_result()), ok(2, call_result(STUB_TTS_START))],
    "An admin tts_synthesise starts the stub job stub-tts-1, state "
    "queued, with the WAV path on the box.")
add("dev-tts-02-invalid-speaker", "dev", "call-tts",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "tts_synthesise",
          {"text": "Hello there", "speaker": "Kavya"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.speaker: must be one of ['default']"])],
    "A speaker outside the default-only enum is rejected by the "
    "schema.")
add("dev-tts-03-missing-text", "dev", "call-tts",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "tts_synthesise", {})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'text'"])],
    "tts_synthesise without text is rejected with the missing "
    "field.")
add("dev-tts-04-read-denied", "dev", "call-tts",
    [read_session(1),
     call(2, "tts_synthesise", {"text": "Hello there"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_TTS_READ)],
    "A read-only session calling admin-scoped tts_synthesise gets "
    "-32001.")
add("dev-tts-05-start-then-status", "dev", "call-tts",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "tts_synthesise", {"text": "Hello there"}),
     call(3, "tts_status", {"job_id": "stub-tts-1"})],
    [ok(1, init_result()), ok(2, call_result(STUB_TTS_START)),
     ok(3, call_result(STUB_TTS_DONE))],
    "A stub TTS job started by tts_synthesise reports done from "
    "tts_status in the same session, with fixed audio seconds and "
    "the WAV path.")
add("hold-tts-01-unknown-status", "holdout", "call-tts",
    [read_session(1),
     call(2, "tts_status", {"job_id": "tts-no-such-job"})],
    [ok(1, init_result()),
     err(2, -32002, "Tool 'tts_status' failed: unknown job_id "
          "'tts-no-such-job'")],
    "An unknown TTS job id is a -32002 tool failure with the id "
    "named, not a crash.")
add("hold-tts-02-status-write-denied", "holdout", "call-tts",
    [init(1, ("write",), "2025-06-18"),
     call(2, "tts_status", {"job_id": "stub-tts-1"})],
    [ok(1, init_result()),
     err(2, -32001, SCOPE_DENY_TTS_STATUS_WRITE)],
    "A write-only session calling read-scoped tts_status gets "
    "-32001.")
add("hold-tts-03-job-id-type", "holdout", "call-tts",
    [read_session(1), call(2, "tts_status", {"job_id": 7})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.job_id: expected type string, got int"])],
    "job_id as an integer fails the string type check.")

# ---------------------------------------------------------------- scope

add("dev-scope-01-read-denied-store", "dev", "scope",
    [read_session(1),
     call(2, "memory_store", {"text": "must not store",
                              "author": "eval"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_READ)],
    "A read-only session calling memory_store gets -32001.")
add("dev-scope-02-write-allowed", "dev", "scope",
    [write_session(1),
     call(2, "memory_store", {"text": "write allowed",
                              "author": "eval"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3}))],
    "A read+write session may store.")
add("dev-scope-03-admin-allowed", "dev", "scope",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "memory_store", {"text": "admin store", "author": "eval"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3}))],
    "An admin session may store (admin implies write).")
add("dev-scope-04-read-allowed-recall", "dev", "scope",
    [read_session(1),
     call(2, "memory_recall", {"text": "spark"})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 1.0), recall_entry(NOTE2, 0.5)])))],
    "A read-only session may call read tools.")
add("dev-scope-05-scope-before-validation", "dev", "scope",
    [read_session(1),
     call(2, "memory_store", {"text": "no author here"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_READ)],
    "Scope is checked before validation: a denied call with bad args "
    "is -32001, not -32602.")
add("dev-scope-06-admin-read-tools", "dev", "scope",
    [init(1, ("admin",), "2025-06-18"),
     call(2, "memory_recall", {"text": "spark"}),
     call(3, "memory_notes", {}),
     call(4, "dispatcher_status", {})],
    [ok(1, init_result()),
     ok(2, call_result(recall_payload(
         [recall_entry(NOTE1, 1.0), recall_entry(NOTE2, 0.5)]))),
     ok(3, call_result(SEEDED_NOTES)),
     ok(4, call_result(STUB_HEALTH))],
    "An admin session may call every read tool too.")
add("dev-scope-07-write-only-store", "dev", "scope",
    [init(1, ("write",), "2025-06-18"),
     call(2, "memory_store", {"text": "write only store",
                              "author": "eval"})],
    [ok(1, init_result()),
     ok(2, call_result({"backend": "stub", "id": 3}))],
    "A write-only session may store without the read scope.")
add("dev-scope-08-write-only-recall-denied", "dev", "scope",
    [init(1, ("write",), "2025-06-18"),
     call(2, "memory_recall", {"text": "spark"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_WRITE)],
    "A write-only session calling a read tool gets -32001.")
add("hold-scope-01-default-denied", "holdout", "scope",
    [init(1, None, "2025-06-18"),
     call(2, "memory_store", {"text": "default denied note",
                              "author": "eval"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_READ)],
    "A session with no scopes at all is read-only: store denied.")
add("hold-scope-02-empty-scopes-denied", "holdout", "scope",
    [init(1, (), "2025-06-18"),
     call(2, "memory_store", {"text": "empty scopes note",
                              "author": "eval"})],
    [ok(1, init_result()), err(2, -32001, SCOPE_DENY_READ)],
    "A session with an empty scopes list is read-only: store denied.")
add("hold-scope-03-unknown-tool-before-scope", "holdout", "scope",
    [read_session(1),
     call(2, "no_such_tool", {})],
    [ok(1, init_result()),
     err(2, -32602, "Invalid params: unknown tool 'no_such_tool'")],
    "An unknown tool is -32602 even for a read-only session: the "
    "tool lookup happens before the scope check.")

# ---------------------------------------------------------------- validation

ARGS_OBJECT_MSG = "Invalid params: 'arguments' must be an object"
NAME_MSG = "Invalid params: 'name' must be a non-empty string"
UNKNOWN_TOOL_MSG = "Invalid params: unknown tool 'does_not_exist'"

add("dev-valid-01-recall-missing-text", "dev", "validation",
    [read_session(1), call(2, "memory_recall", {"top_k": 5})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'text'"])],
    "memory_recall without text is rejected with the missing field.")
add("dev-valid-02-recall-empty-text", "dev", "validation",
    [read_session(1), call(2, "memory_recall", {"text": ""})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.text: string shorter than minLength 1"])],
    "An empty query string fails minLength 1.")
add("dev-valid-03-recall-topk-zero", "dev", "validation",
    [read_session(1),
     call(2, "memory_recall", {"text": "x", "top_k": 0})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.top_k: 0 is less than minimum 1"])],
    "top_k 0 is below the minimum of 1.")
add("dev-valid-04-recall-topk-21", "dev", "validation",
    [read_session(1),
     call(2, "memory_recall", {"text": "x", "top_k": 21})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.top_k: 21 is greater than maximum 20"])],
    "top_k 21 is above the maximum of 20.")
add("dev-valid-05-recall-topk-string", "dev", "validation",
    [read_session(1),
     call(2, "memory_recall", {"text": "x", "top_k": "5"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.top_k: expected type integer, got str"])],
    "top_k as a string fails the integer type check.")
add("dev-valid-06-recall-extra-prop", "dev", "validation",
    [read_session(1),
     call(2, "memory_recall", {"text": "x", "foo": 1})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: additional property 'foo' is not allowed"])],
    "An unknown argument is rejected: additionalProperties is false.")
add("dev-valid-07-call-args-list", "dev", "validation",
    [read_session(1),
     req(2, "tools/call", {"name": "memory_recall",
                           "arguments": [{"text": "x"}]})],
    [ok(1, init_result()), err(2, -32602, ARGS_OBJECT_MSG)],
    "Arguments as an array is rejected: arguments must be an object.")
add("dev-valid-08-call-name-missing", "dev", "validation",
    [read_session(1), req(2, "tools/call", {"arguments": {}})],
    [ok(1, init_result()), err(2, -32602, NAME_MSG)],
    "tools/call without a name is rejected.")
add("dev-valid-09-unknown-tool", "dev", "validation",
    [read_session(1), call(2, "does_not_exist", {})],
    [ok(1, init_result()), err(2, -32602, UNKNOWN_TOOL_MSG)],
    "Calling a tool that is not registered is -32602.")
add("dev-valid-10-store-missing-author", "dev", "validation",
    [write_session(1),
     call(2, "memory_store", {"text": "no author"})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$: missing required property 'author'"])],
    "memory_store without author is rejected with the missing field.")
add("hold-valid-01-recall-text-too-long", "holdout", "validation",
    [read_session(1),
     call(2, "memory_recall", {"text": "x" * 2001})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.text: string longer than maxLength 2000"])],
    "A 2001-character query fails maxLength 2000.")
add("hold-valid-02-recall-topk-float", "holdout", "validation",
    [read_session(1),
     call(2, "memory_recall", {"text": "x", "top_k": 1.5})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.top_k: expected type integer, got float"])],
    "top_k as a float fails the integer type check.")
add("hold-valid-03-store-salience-11", "holdout", "validation",
    [write_session(1),
     call(2, "memory_store", {"text": "x", "author": "eval",
                              "salience": 11})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.salience: 11 is greater than maximum 10"])],
    "Salience 11 is above the maximum of 10.")
add("hold-valid-04-store-title-too-long", "holdout", "validation",
    [write_session(1),
     call(2, "memory_store", {"text": "x", "author": "eval",
                              "title": "t" * 501})],
    [ok(1, init_result()),
     err(2, -32602, VALIDATION_MSG,
         ["$.title: string longer than maxLength 500"])],
    "A 501-character title fails maxLength 500.")

# ---------------------------------------------------------------- robustness

add("dev-robust-01-garbage-then-ping", "dev", "robustness",
    [raw("{not json"), req(1, "ping")],
    [err(None, -32700, PARSE_MSG), ok(1, {})],
    "After a malformed frame the server still answers ping.")
add("dev-robust-02-blank-line", "dev", "robustness",
    [init(1, ("read",), "2025-06-18"), raw(""), req(2, "ping")],
    [ok(1, init_result()), ok(2, {})],
    "A blank line produces no response and is ignored.")
add("dev-robust-03-notification-no-response", "dev", "robustness",
    [init(1, ("read",), "2025-06-18"),
     notify("notifications/initialized"), req(2, "ping")],
    [ok(1, init_result()), ok(2, {})],
    "notifications/initialized produces no response.")
add("dev-robust-04-id-zero", "dev", "robustness",
    [req(0, "ping")],
    [ok(0, {})],
    "Id 0 is a valid id and is echoed.")
add("hold-robust-01-id-null", "holdout", "robustness",
    [{"json": {"jsonrpc": "2.0", "id": None, "method": "ping"}}],
    [ok(None, {})],
    "An explicit null id is answered with id null.")
add("hold-robust-02-multiple-garbage", "holdout", "robustness",
    [raw("{bad"), raw("[1,2"), raw("nope"), req(1, "ping")],
    [err(None, -32700, PARSE_MSG), err(None, -32700, PARSE_MSG),
     err(None, -32700, PARSE_MSG), ok(1, {})],
    "Three bad frames in a row each get one -32700; ping still works.")
add("hold-robust-03-batch-then-valid", "holdout", "robustness",
    [raw("[]"), req(1, "ping")],
    [err(None, -32600, BATCH_MSG), ok(1, {})],
    "After a rejected batch the server still answers ping.")

# ---------------------------------------------------------------- cli

add("dev-cli-01-help", "dev", "cli", None, None,
    "argparse --help exits 0.",
    cli={"args": ["--help"], "stdin": "", "expect_exit": 0})
add("dev-cli-02-eof-exit", "dev", "cli", None, None,
    "EOF on stdin with no frames exits 0.",
    cli={"args": ["--stub-only"], "stdin": "", "expect_exit": 0})
add("hold-cli-01-bad-flag", "holdout", "cli", None, None,
    "An unknown flag is rejected by argparse with exit 2.",
    cli={"args": ["--bogus"], "stdin": "", "expect_exit": 2})

# ---------------------------------------------------------------- assembly

KINDS = ["framing", "initialize", "lifecycle", "tools-list", "call-read",
         "call-write", "call-forget", "call-status", "call-logs",
         "call-runeval", "call-evalstatus", "call-digest", "call-loading",
         "call-review", "call-reviewstatus", "call-bus",
         "call-dreaming", "call-tts", "scope",
         "validation", "robustness", "cli"]


def main():
    dev = [c for c in CASES if c["split"] == "dev"]
    hold = [c for c in CASES if c["split"] == "holdout"]
    assert len(CASES) == 188, f"{len(CASES)} cases, want 188"
    assert len(dev) == 123, f"{len(dev)} dev cases, want 123"
    assert len(hold) == 65, f"{len(hold)} holdout cases, want 65"
    ids = [c["id"] for c in CASES]
    assert len(set(ids)) == len(ids), "duplicate case ids"
    for kind in KINDS:
        assert any(c["kind"] == kind for c in CASES), f"no {kind} cases"
    # Anti-padding: no two cases with identical normalized inputs.
    seen = {}
    for c in CASES:
        key = json.dumps(c["input"], sort_keys=True)
        assert key not in seen, \
            f"identical inputs: {c['id']} and {seen[key]}"
        seen[key] = c["id"]
    out = {"version": "v6", "cases": CASES}
    (EVAL_DIR / "eval_set.json").write_text(
        json.dumps(out, indent=2, ensure_ascii=False) + "\n")
    print(f"wrote eval_set.json: {len(CASES)} cases "
          f"({len(dev)} dev / {len(hold)} holdout)")
    for kind in KINDS:
        d = sum(1 for c in dev if c["kind"] == kind)
        h = sum(1 for c in hold if c["kind"] == kind)
        print(f"  {kind}: {d + h} ({d} dev / {h} holdout)")


if __name__ == "__main__":
    main()

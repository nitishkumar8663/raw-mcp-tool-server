# Raw MCP Tool Server

Spark services as MCP tools, at the protocol level: a hand-rolled
JSON-RPC 2.0 implementation over stdio, the MCP lifecycle, hand-written
JSON-Schema argument validation, and scoped permissions. **Stdlib-only
Python: no MCP SDK, no Pydantic, no third-party JSON-RPC library.**

## What it is

A server that speaks MCP the way the spec does: one JSON value per
line on stdin/stdout, with the Spark's real services behind the tools:

| Tool | Scope | Backend |
|------|-------|---------|
| `memory_recall` | read | Memory service `POST /recall` |
| `memory_store` | write | Memory service `POST /remember` |
| `memory_notes` | read | Memory service `GET /notes` |
| `dispatcher_status` | read | Dispatcher + memory `GET /health` |
| `dispatcher_route` | read | Dispatcher `POST /dispatch` with `dry_run: true` |
| `memory_forget` | write | Store SQLite: one transaction deleting the id from `records`, `embeddings`, `fts` |
| `spark_status` | read | All six services (`GET /health`, RM `GET /status`) + GPU, disk, RAM, load, uptime |
| `spark_logs` | read | `journalctl --user -u <unit>` for one allowlisted service, newest lines last |
| `run_eval` | admin | Start a frozen-eval run detached under `rm run`; returns a job id immediately |
| `eval_status` | read | Poll one `run_eval` job: state + passed/total when done |
| `box_digest` | read | What changed on the box since a timestamp: commits, eval results, memory records, dreaming output |
| `review` | admin | Start a local-model review of one file or directory detached under the reviewer; returns a job id immediately |
| `review_status` | read | Poll one `review` job: state + verdict, findings and review log path when done |
| `loading_memory` | read | Session-start memory bundle: the memory index file plus the newest records and the notes list |
| `bus_send` | write | Send one HMAC-signed task to the coordinator agent on the task bus (inbox file, signed with the sender key) |
| `bus_poll` | read | List replies from the coordinator agent in the bus outbox, newest first |
| `dreaming_status` | read | Status of the nightly dreaming pass: latest and recent passes from the dreaming log |
| `tts_synthesise` | admin | Start a TTS synthesis with the default voice detached; writes a WAV file on the box |
| `tts_status` | read | Poll one `tts_synthesise` job: state + WAV path and audio seconds when done |

Every tool result carries a `"backend"` field: `"live"` when the real
service answered, `"stub"` when the in-memory stub answered (service
down, or the call failed). The stub has the same interface and seeded
notes, so the server is fully usable with no services running.

Two tools never fall back to the stub on the live path. `memory_forget`
deletes directly from the store SQLite file (no `/forget` endpoint
exists on the memory service), so a live failure raises and the server
answers `-32002` instead of falsely reporting a live record gone; a
missing id is `deleted: false` with a note, not an error. `spark_status`
reports live probe results (a down service is `ok: false` inside a live
result) and reads host data locally, so it never needs the stub either.
The same no-fallback rule holds for the batch-2 tools: `spark_logs`
reads live journal entries (a failure raises instead of reporting stub
lines as live ones), and `run_eval` / `eval_status` start and poll real
detached jobs (a failure raises instead of reporting a fake job). It
holds for the batch-3 tool too: `box_digest` reads live sources (git
log, eval results files, the memory store, the dreaming log); a
section with no source or no changes reports empty with a note, not
an error, so a missing source never fails the whole call. It holds
for the batch-4 tools too: `review` / `review_status` and
`tts_synthesise` / `tts_status` start and poll real detached jobs (a
failure raises instead of reporting a fake job); `loading_memory`
and `dreaming_status` read live local sources (a missing source
reports empty with a note, and the notes section of
`loading_memory` names its own backend honestly); `bus_send` /
`bus_poll` work on the local bus files, and a send that cannot sign
fails closed instead of writing unsigned.

**Live vs stub, observed 2026-11-20 on the Spark:** the dispatcher
(`127.0.0.1:18791`) is up, so `dispatcher_status` and
`dispatcher_route` answer live. The memory service (`127.0.0.1:18792`)
is down (its systemd unit is inactive, port refuses connections), so
`memory_recall`, `memory_store` and `memory_notes` answer from the
stub until the service is running again. The server was not used to
start or touch either service; it only calls them as a client.

## Protocol as implemented

JSON-RPC 2.0, newline-delimited JSON (the MCP stdio transport), with:

- `initialize`: handshake. The client sends `protocolVersion`,
  `capabilities`, `clientInfo`, and (this server's extension) `scopes`:
  a list drawn from `read`, `write`, `admin` (default: `["read"]`).
  The server negotiates the version: it echoes the client's version if
  supported, otherwise answers with its own latest. Target spec:
  **MCP protocol version `2025-06-18`**; `2024-11-05` is also accepted.
  The response advertises `capabilities: {tools: {listChanged: false}}`,
  `serverInfo: {name: "spark-raw-mcp", version: "0.1.0"}` and a short
  `instructions` string.
- `notifications/initialized` (and any `notifications/*`): no response.
- `ping`: `{}`. Allowed before `initialize`.
- `tools/list`: dynamic discovery: whatever is registered in the
  `ToolRegistry` at call time, each with its JSON Schema.
- `tools/call`: scope check first, then argument validation against
  the tool's schema, then dispatch. The result is MCP-shaped:
  `{content: [{type: "text", text: "<json>"}]}`.
- Any other method before `initialize` → `-32003 Not initialized`.
  Unknown methods → `-32601`.

Batching is **not** supported: MCP stdio sends one message per line
and the spec does not use JSON-RPC batches, so a JSON array on a line
gets `-32600 Invalid Request` instead of being half-supported.

### Error codes

Standard JSON-RPC: `-32700` parse error, `-32600` invalid request,
`-32601` method not found, `-32602` invalid params (including argument
validation failures, with the per-field problems in `error.data.errors`,
and unknown tools), `-32603` internal error. Server-defined
(`-32000`…`-32099`): `-32001` insufficient scope, `-32002` tool
execution failed, `-32003` not initialized. A malformed frame produces
one error response and the server keeps serving; a failing tool never
crashes it.

### Scoped permissions

Each tool declares a scope; each session carries the scopes it asked
for at `initialize`. A tool may be called iff its scope is in the
session's set, or the session holds `admin` (admin implies read +
write). A read-only client calling `memory_store` gets `-32001`, not a
crash and not a silent success.

### Argument validation

Hand-written JSON-Schema validation (`rawmcp/validate.py`), because
Pydantic is **not installed** on the Spark (checked 2026-11-20) and
nothing new was pip-installed for this project. Supported: `type`,
`required`, `properties`, `additionalProperties`, `minimum`/`maximum`,
`exclusiveMinimum`/`exclusiveMaximum`, `minLength`/`maxLength`,
`pattern`, `enum`, `const`, `items`, `minItems`/`maxItems`,
`uniqueItems`. All failures are reported together, not just the first.

### Shutdown

There is no MCP shutdown method. The client closes stdin (EOF) and the
server exits 0. SIGINT/SIGTERM are also handled cleanly.

## Run the server

```bash
python -m rawmcp                      # live services, stub fallback
python -m rawmcp --stub-only           # never touch the live services
python -m rawmcp --memory-url http://127.0.0.1:18792 \
                 --dispatcher-url http://127.0.0.1:18791
# spark_status probes all six services; each URL is overridable:
python -m rawmcp --tts-url http://127.0.0.1:18793 \
                 --gateway-url http://127.0.0.1:18795 \
                 --three-tier-url http://127.0.0.1:18796 \
                 --resource-manager-url http://127.0.0.1:18797
```

## How a real MCP client would connect

Stdio command (from the project root):

```json
{
  "mcpServers": {
    "spark": {
      "command": "python",
      "args": ["-m", "rawmcp"],
      "cwd": "/path/to/raw-mcp-tool-server"
    }
  }
}
```

Or with the stub backend: add `"--stub-only"` to `args`. The client
should pass its scopes in the `initialize` params, e.g.
`"scopes": ["read"]` for a read-only client or `["read", "write"]` /
`["admin"]` for one allowed to store memories. A client that sends no
`scopes` gets read-only.

Minimal session, raw frames:

```
→ {"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"my-client","version":"1.0"},"scopes":["read"]}}
← {"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{"listChanged":false}},"serverInfo":{"name":"spark-raw-mcp","version":"0.1.0"},...}}
→ {"jsonrpc":"2.0","method":"notifications/initialized"}
→ {"jsonrpc":"2.0","id":2,"method":"tools/list"}
← {"jsonrpc":"2.0","id":2,"result":{"tools":[...]}}
→ {"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"memory_recall","arguments":{"text":"Spark services"}}}
← {"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"{\"backend\":\"live\",\"results\":[...]}"}]}}
```

## Run the demo

```bash
python demo/lifecycle_demo.py   # writes demo/evidence.txt
```

Two phases: **A (live mode)**: initialize, tools/list, read-only
calls against the real services, recording which backend answered;
**B (stub mode)**: the permission leg (read-only client blocked from
`memory_store` with `-32001`), the validation leg (missing/out-of-range
args → `-32602`), unknown tool, admin client allowed to store, a
malformed frame (`-32700`, server survives), ping, clean EOF shutdown.
The demo never calls the mutating tool against a live service.
The transcript is not committed: phase A records live recall
results, so `demo/evidence.txt` is gitignored. The earlier
committed transcript was removed for exactly that reason.

## Running evals: run_eval + eval_status

`run_eval` starts a project's frozen eval and returns immediately.
It never blocks for the eval. The call is start + poll:

```
run_eval {"project": "agentic-projects/project-02-raw-mcp-tool-server",
          "split": "dev"}
→ {"backend": "live", "job_id": "eval-20261203T125504Z-5d1061",
   "project": "...", "split": "dev", "state": "queued",
   "results_path": "<project>/eval/runs",
   "log_path": "<project>/jobs/eval-20261203T125504Z-5d1061.log"}

eval_status {"job_id": "eval-20261203T125504Z-5d1061"}
→ {"backend": "live", "job_id": "...", "state": "done",
   "project": "...", "split": "dev", "passed": 135, "total": 135,
   "results_path": "<project>/eval/runs/results-20261203T....json",
   "log_path": "...", "note": null}
```

Design decisions (see `rawmcp/jobs.py`):

- **Project allowlist.** The project must be a directory relative to
  the Spark home directory under `agentic-projects`, `fde-builds`,
  `fde-projects`, `inference-projects` or `autonomous-projects`,
  containing `eval/run_eval.py`. Anything else (absolute paths, `..`,
  other roots, a missing runner) is a `-32002` tool failure.
  The split is `dev` or `holdout`, enforced by the schema enum;
  holdout is a separate explicit call, never implied.
- **Resource manager.** The eval runs detached under
  `rm run --job <job_id> --need-mem 1 --kind eval --ttl 14400
  --wait-timeout 14400 -- python3 eval/run_eval.py --split <split>`
  in the target project directory. `rm run` acquires a lease, and if
  the box is busy it enqueues and waits up to 4 h for its turn, then
  runs the command and releases the lease when the command exits,
  even on failure. No separate acquire/release dance is needed, and
  the lease is held for the whole eval. `--need-mem 1`: evals are
  stub-only scorers (no model calls); the manager may still judge
  the job from the command and override the declared need. If the
  queue wait times out, the job is marked `failed` and the log says
  so; the eval never runs without a lease.
- **Job registry on disk.** The server is spawned per call, so no
  in-memory state survives between `run_eval` and `eval_status`.
  Job state lives in `<this project>/jobs/<job_id>.json` (one small
  JSON file per job, written atomically, git-ignored), plus
  `<job_id>.log` with the launcher and eval output. `eval_status`
  only reads the record. An unknown job id is a `-32002` error, not
  a crash. Nothing auto-runs, schedules, or retries: a job starts
  only on an explicit `run_eval` call.
- **Timeout behaviour.** The `run_eval` call itself returns in
  milliseconds (it only writes the record and spawns the launcher).
  The detached launcher has no timeout of its own: the RM lease TTL
  (4 h) bounds the lease, and the eval's own scorer bounds each case
  (15 s per case, 30 s for the dead-port case). A job that is still
  queued after 4 h fails on the veto timeout; a job whose eval
  exits non-zero, or exits 0 without writing a results file, is
  marked `failed` with a note naming the cause.
- **Stub behaviour.** With `--stub-only`, `run_eval` validates the
  project the same way but spawns nothing: it returns a fake started
  job (`stub-eval-1`, state `queued`), and `eval_status` reports it
  done 1/1 with a `results-stub.json` path. Same shape as live, for
  tests and the frozen eval only.

## Box digest: box_digest

`box_digest` answers "what changed on the box since a timestamp" in
one read-only call: new commits, eval results, memory records, and
dreaming output. It is the feed for the morning brief and the
adoption loop.

```
box_digest {"since": "2026-12-02T00:00:00Z", "limit": 10}
→ {"backend": "live", "since": "2026-12-02T00:00:00Z",
   "generated_at": "2026-12-03T13:34:00Z",
   "commits": {"total": 3, "truncated": false,
     "items": [{"hash": "...", "date": "...",
                "subject": "...", "files": 4}], "note": null},
   "evals": {"total": 1, "truncated": false,
     "items": [{"project": "agentic-projects/...", "split": "dev",
                "passed": 90, "total": 90, "verdict": "GO",
                "frozen_sha256": "...", "run_at": "..."}],
     "note": null},
   "memory": {"total": 2, "truncated": false,
     "items": [{"id": 969, "kind": "record", "title": "...",
                "first_line": "...", "at": "..."}], "note": null},
   "dreaming": {"total": 1, "truncated": false,
     "items": [{"run_id": "dream-2026-12-03",
                "started": "2026-12-03T02:00:01Z", "completed": true,
                "lines": [...]}], "note": null,
     "log_path": "<dream log path>"}}
```

Design decisions (see `rawmcp/digest.py`):

- **Timestamp.** `since` is ISO 8601 (date-only, or datetime with a
  `T`, optional seconds and fraction, `Z` or a numeric offset); a
  naive timestamp means UTC. Omit it and the digest covers the last
  24 hours. A malformed timestamp or an impossible date (month 13)
  is a `-32602` validation error: the backend parses the timestamp
  and the server reports that as a validation error, not a tool
  failure.
- **Bounded output.** `limit` (default 10, min 1, max 50) caps each
  section. Every section carries its own total and a truncated flag,
  newest first. The call never returns unbounded text.
- **Sources.** Commits come from `git log` on the private repo in
  the Spark home directory (hash, committer date, subject, files
  touched). Eval results come from `eval/runs/results-*.json` under
  the allowlisted project roots, picked by file mtime, with the
  frozen SHA-256 read from each project's `eval/FROZEN.md` (null
  when the project has no freeze record). Memory records and notes
  come from the memory store SQLite file, opened read-only
  (`mode=ro`), compared on their stored ISO 8601 UTC timestamps.
  Dreaming runs come from the nightly dreaming pass log (02:00
  cron), parsed into one item per pass with its start, whether it
  reached the done marker, and its log lines.
- **Empty, not an error.** A section with no source or nothing
  changed reports empty with a note naming the cause; a missing
  source never fails the whole call.
- **Stub behaviour.** With `--stub-only`, the stub models the box at
  a fixed time (2026-12-03T13:00:00Z) with fixed fixtures spread
  across 2-3 Dec, so an omitted `since` is deterministic. Same
  shape as live, for tests and the frozen eval only.

## Batch 4: review, loading_memory, bus, dreaming_status, TTS

Eight tools, four pairs plus two singles, all following the
patterns above.

- **Review (`review` + `review_status`).** `review` starts an
  on-demand local-model review of one file or directory and returns
  immediately with a job id; `review_status` polls it. The path is
  relative to the Spark home directory; type `repo` needs a
  directory, `article`/`post`/`comment` need a file, and article
  reviews need `--truth` and `--image`. The review runs detached
  under the reviewer directly, with no `rm run` wrapper: the reviewer takes its
  own 20 GB resource-manager lease before the model call, so
  wrapping it would double count the same GPU memory. The reviewer exit 0
  (PASS) and 1 (FAIL) are both a completed review; exit 2 (bad args,
  missing files, model unreachable) fails the job, and a gate that
  cannot run is a closed gate. Paths under `team/bus/keys` and
  `*.key` files are refused: a review sends file contents to the
  model and writes a review log, and bus keys must never enter
  either. See `rawmcp/review_jobs.py`.
- **Session-start bundle (`loading_memory`).** The memory index file
  (the durable-facts file rebuilt nightly by the dreaming pass)
  plus the most recently stored records and the notes list, with
  counts. It is not a duplicate of `memory_notes`: that tool lists
  notes only, with no index and no records. All live records
  currently carry salience 5, so there is no high-salience filter;
  the index file is the high-salience bundle, and records are
  newest first, text capped at 500 chars each. See
  `rawmcp/loading.py`.
- **Bus (`bus_send` + `bus_poll`).** `bus_send` writes one
  HMAC-signed envelope to the bus inbox (`msg-YYYYMMDD-NNN.json`,
  NNN incrementing per day); `bus_poll` lists replies from the coordinator agent
  in the outbox, newest first. The envelope is signed with the sender
  bus key through the shared `guard/bus_auth.py` module, the same
  module the guard imports, so the two sides cannot drift. Without
  a usable key the send fails closed instead of writing unsigned:
  an MCP caller must not get bus traffic in without the
  authentication the bus already requires of the sending agent. Signing is
  authentication, not a bypass: the guard still sanitizes every
  file after it is written, exactly as for files the sending agent writes over
  SSH today. A body carrying a private-key block is refused. See
  `rawmcp/bus.py`.
- **Dreaming status (`dreaming_status`).** The latest and recent
  nightly dreaming passes parsed from the dreaming log, with the
  daily 02:00 UTC schedule. Unlike `box_digest`, which reports
  dreaming as one section among four since a timestamp, this
  answers "what happened in the last pass". See
  `rawmcp/loading.py`.
- **TTS (`tts_synthesise` + `tts_status`).** `tts_synthesise`
  starts a synthesis with the default voice and returns immediately
  with a job id; `tts_status` polls it. The audio renders detached
  and is written as a WAV file in `team/tts/out/`, named after the
  job id: a 30 s clip is about 1.4 MB, far too large for a JSON-RPC
  text result over stdio. Only the default voice is offered. The
  service already holds its own 8 GB lease while the model is
  resident, so the launcher takes no lease of its own. See
  `rawmcp/tts_jobs.py`.

`syncing` was surveyed and not built: no sync code exists on the
box (no notes remote, no agent memory sync job, and Health
Connect sync lives on the phone, not the Spark), so the tool would
have no real function.

## Run the tests

```bash
python -m unittest discover -s tests -v
```

266 tests. On a machine without the Spark tree, set
`MCP_SPARK_HOME` to a directory containing
`agentic-projects/project-02-raw-mcp-tool-server/eval/run_eval.py`
(the stub validates the `run_eval` project path against the real
tree), and the 4 signed-bus tests skip because the shared
`guard/bus_auth.py` module is not in this repo: `bus_send` fails
closed without it, by design. The frozen eval is v6, 188 cases
(123 dev, 65 holdout); see `eval/EVAL.md` and `eval/FROZEN.md`.
This public copy was scrubbed before publication: internal
names and absolute home paths were replaced with generic names
and placeholder paths, including in the eval fixtures, so the
frozen hash in `eval/FROZEN.md` records the original private
freeze and no longer matches this copy. On the original frozen
set, six cases froze absolute Spark-home paths, scoring
182/188 off-box with path-only differences (verified
29 Dec 2026).

Covers: JSON-RPC framing (valid requests, parse errors, batch
rejection, bad ids, notifications, unknown methods, pre-initialize
guards); the validator (types, required, ranges, lengths, patterns,
enums, additional properties, nesting, arrays); the lifecycle
(version negotiation incl. fallback, capabilities, scope handling,
re-initialize); tools/list discovery and tools/call (happy paths,
validation errors, permission errors, unknown tool, store-then-recall);
robustness (garbage frames, a raising tool handler, EOF exit code).

## Layout

```
rawmcp/
    __init__.py     # public API
    __main__.py     # python -m rawmcp
    errors.py       # JsonRpcError + error codes
    jsonrpc.py      # NDJSON framing, request/response builders
    validate.py     # hand-rolled JSON-Schema validation
    tools.py        # Tool, ToolRegistry, scopes, the 19 Spark tools
    backend.py      # LiveBackend (urllib) + StubBackend, per-call fallback
    digest.py       # box_digest collectors (commits, evals, memory, dreaming)
    loading.py      # loading_memory + dreaming_status collectors
    bus.py          # bus_send / bus_poll (signed envelopes, outbox read)
    jobs.py         # eval-job registry + detached launcher (run_eval)
    review_jobs.py  # review-job registry + detached launcher (review)
    tts_jobs.py     # TTS-job registry + detached launcher (tts_synthesise)
    server.py       # MCP lifecycle, dispatch, scope enforcement, stdio loop
demo/
    lifecycle_demo.py   # scripted client, two phases, writes evidence.txt
tests/
    helpers.py          # StdioClient for subprocess tests
    test_jsonrpc.py     # framing + pre-initialize guards
    test_validate.py    # validator
    test_lifecycle.py   # initialize negotiation, scopes, ping, shutdown
    test_tools.py       # discovery, calls, validation, permissions
    test_backends.py    # forget/status/logs/eval backends, dead ports, fake servers
    test_jobs.py        # eval-job registry, project allowlist, detached launcher
    test_digest.py      # box_digest collectors against scratch sources
    test_loading.py     # loading bundle + dreaming status, scratch sources
    test_bus.py         # bus send (signed) + poll, scratch bus directory
    test_review_jobs.py # review validation + launcher outcomes, fake reviewer
    test_tts_jobs.py    # TTS validation + launcher outcomes, fake TTS server
    test_robustness.py  # bad frames, failing tools, EOF
```

## What it is not (v1 limits)

- **No `resources/` or `prompts/`**: tools only. A client asking for
  `resources/list` gets `-32601 Method not found`.
- **No pagination**: `tools/list` returns all tools in one response;
  a `cursor` param is ignored.
- **No `tools/listChanged` notifications**: the registry is fixed at
  startup in practice, so `listChanged` is advertised as `false`.
- **No sampling, no roots, no elicitation**: not implemented.
- **Scopes are a server extension**: `scopes` in `initialize` params
  is not part of the MCP spec. A spec-strict client that omits it
  simply gets the default read-only session.
- **Per-call stub fallback can mask outages**: if a live call fails
  the tool silently answers from the stub. That is by design for this
  project, but callers must read the `"backend"` field. A `"stub"`
  answer is not live data. (A future version could add a strict mode
  that fails instead of falling back.) Exceptions that never fall
  back on the live path: `memory_forget`, `spark_status`,
  `spark_logs`, `run_eval` / `eval_status`, `box_digest`,
  `loading_memory`, `dreaming_status`, `bus_send` / `bus_poll`,
  `review` / `review_status`, `tts_synthesise` / `tts_status`
  (see above).
- **Tool errors are JSON-RPC errors** (`-32002`), not MCP `isError`
  results. That is a deliberate v1 choice; the wire behaviour is
  documented here so a client can rely on it.
- **`dispatcher_route` dry runs append one audit line** to the
  dispatcher's own `audit.jsonl`. That is the dispatcher's designed
  behaviour for every dispatch, including dry runs. It makes no LLM
  call and touches no device.
- **Single client, single session**: one process serves one stdio
  client. Run one server process per client.

## Licence

MIT. See `LICENSE`.

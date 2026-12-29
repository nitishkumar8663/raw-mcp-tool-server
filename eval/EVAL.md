# Frozen eval: Raw MCP Tool Server

## Version 6 (current)

FROZEN by evalkit (see FROZEN.md for the hash and date). 188 cases:
123 dev, 65 holdout. v5 plus six new kinds for the batch-4
extension tools: `call-loading` (5 dev / 3 holdout) for
`loading_memory`, `call-review` (5 dev / 3 holdout) for `review`,
`call-reviewstatus` (3 dev / 2 holdout) for `review_status`,
`call-bus` (5 dev / 3 holdout) for `bus_send` and `bus_poll`,
`call-dreaming` (4 dev / 2 holdout) for `dreaming_status`, and
`call-tts` (5 dev / 3 holdout) for `tts_synthesise` and
`tts_status`. The tools/list cases now expect all nineteen tools.
v5 is archived under eval/v5/.

The review cases run against the stub, which validates the target
against the real Spark tree (same rule as live) but spawns nothing:
the fake started job is `stub-review-1`, state queued, and
review_status reports it done PASS with no findings. The live
start + poll loop (detached launcher running the reviewer directly,
on-disk job registry) is proven by the unit tests
(`tests/test_review_jobs.py`, `tests/test_backends.py`) and the live
end-to-end verification, not by this frozen set: a live job id
contains a timestamp and a random suffix, and a live verdict needs
a model call, so neither can be frozen. The same holds for the TTS
jobs (`stub-tts-1`, done with fixed audio seconds). The live bus
send (HMAC-signed envelope), loading bundle (index file plus SQLite
records) and dreaming status (dreaming log) are proven by the unit
tests and the live end-to-end verification, not by this frozen set:
live box state changes, so it cannot be frozen.

## Version 5

FROZEN by evalkit (see FROZEN.md for the hash and date). 145 cases:
96 dev, 49 holdout. v4 plus one new kind for the batch-3 extension
tool: `call-digest` (6 dev / 4 holdout) for `box_digest`. The
tools/list cases now expect all eleven tools. v4 is archived under
eval/v4/.

The digest cases run against the stub, which models the box at a
fixed time (2026-12-03T13:00:00Z) so an omitted `since` is
deterministic: the stub fixtures are spread across 2-3 Dec, and the
default (24 hours before the stub now) covers only the 3 Dec ones.
A malformed timestamp and an impossible date (month 13) are both
-32602: the first fails the schema, the second fails the backend
parse, which the server reports as a validation error. The live
digest (git log, eval results files, memory store, dreaming log) is
proven by the unit tests (`tests/test_digest.py`,
`tests/test_backends.py`) and the live end-to-end verification, not
by this frozen set: live box state changes, so it cannot be frozen.

## Version 4

FROZEN by evalkit (see FROZEN.md for the hash and date). 135 cases:
90 dev, 45 holdout. v3 plus three new kinds for the batch-2
extension tools: `call-logs` (5 dev / 3 holdout) for `spark_logs`,
`call-runeval` (4 dev / 3 holdout) for `run_eval` and
`call-evalstatus` (3 dev / 2 holdout) for `eval_status`. The
tools/list cases now expect all ten tools. v3 is archived under
eval/v3/.

The run_eval cases run against the stub, which validates the project
against the real Spark tree (same rule as live) but spawns nothing:
the fake started job is `stub-eval-1`, state queued, and eval_status
reports it done 1/1 with a `results-stub.json` path. The live
start + poll loop (detached launcher under `rm run`, on-disk job
registry) is proven by the unit tests (`tests/test_jobs.py`,
`tests/test_backends.py`) and the live end-to-end verification, not
by this frozen set: a live job id contains a timestamp and a random
suffix, so it cannot be frozen.

One status case (`dev-status-03-down-service`) runs the server live
against dead ports instead of `--stub-only`: every service URL points
at http://127.0.0.1:9, which refuses connections instantly on this
box, so the case proves down-service handling (each service ok false
and reachable false, lease and queue counts null, the call still
succeeds with backend live). Its host-varying fields (GPU, disk, RAM,
load, uptime) are frozen as `"__ANY__"` wildcards, which score.py
matches against any value; the services block is frozen exactly.
Each case runs the server with `--stub-only` (deterministic
in-memory stub, no live services, no model calls) and compares
the wire responses against frozen expected values: ids, result payloads (tools/call text payloads parsed back to
JSON and compared as objects), error codes, exact error messages and
exact validation error lists. A case that produces fewer or more
responses than expected fails.

Do not edit after freezing: any change to the cases, the scorer, or
the pass thresholds invalidates the result. If a case is found broken
(ambiguous frame, wrong expected value), record a dated freeze
amendment in FROZEN.md BEFORE the holdout run, with the reason.
The holdout runs once, and a holdout failure is reported, not tuned
away. Dev is for tuning.

## Version 3

FROZEN 2026-12-03T12:44:15Z, SHA-256
bebffa079f286f2683af16c55bd413444dda0a92b98a2126c92be21987d9ccdf.
Dev 78/78 GO; holdout 37/37 GO. Archived under eval/v3/.

FROZEN 2026-12-03T07:25:43Z, SHA-256
f04a1c03bf086f03c4faa7c2334bd268868eb1bf24df9920016c976d64a25feb.
Dev 70/70 GO; holdout 30/30 GO. Archived under eval/v2/.

## Version 1

FROZEN 2026-12-03T07:24:03Z, SHA-256
e52d9dc6fc88a02fb38292a001acfbea5a9b11cf8e70321f36f355d0137c8552.
Dev 70/70 GO; holdout 29/30, the one failure being the broken
`hold-framing-04-method-number` case: it expected id 1, but a numeric
method fails in `parse_frame`, and the server answers every
parse-frame failure with id null (the id cannot be trusted before the
frame parses; `server.py` `handle_line`). The v1 holdout recorded
29/30 with this one broken case; the code was right, the expectation
was wrong. The fix is the same id-null rule already applied to the
five dev framing cases before v1 was frozen. No case added, removed,
or rescoped; no behavior changed. Archived under eval/v1/.

## What this proves

The server speaks MCP at the protocol level: JSON-RPC 2.0 framing
over newline-delimited stdio, the initialize handshake with version
negotiation and scoped sessions, dynamic tools/list discovery, and
tools/call with scope-before-validation ordering, hand-written
JSON-Schema argument validation, and the nineteen Spark-service tools
against the deterministic stub. The live-backend path (real memory
service and dispatcher behind the tools, with per-call stub fallback)
is exercised by the demo (`demo/lifecycle_demo.py`, phase A) and the
unit tests, not by this frozen set: live service state changes, so it
cannot be frozen. The one exception is the dead-URL status case
above, which freezes the live backend's down-service behavior against
ports that refuse connections.

## Cases

188 cases in `eval_set.json`: 123 dev, 65 holdout. Each case: a script
of input frames (or a CLI invocation) and the exact responses the
server must produce. `kind` names the behavior the case proves.

| kind | dev | holdout | what it proves |
|---|---|---|---|
| framing | 11 | 5 | bad frames: batches, non-objects, bad jsonrpc/method/id/params, parse errors |
| initialize | 10 | 4 | version negotiation, scope defaults, unknown scopes, re-initialize |
| lifecycle | 6 | 2 | pre-initialize guards, ping, unknown methods, notifications |
| tools-list | 4 | 2 | discovery of all nineteen tools with name, description, schema |
| call-read | 10 | 4 | recall, notes, dispatcher status and route against the stub |
| call-write | 5 | 2 | store, ids, defaults, store-then-recall, store-then-notes |
| call-forget | 5 | 4 | forget existing, forget missing (deleted false, not an error), invalid id, scope denial, store-then-forget-then-recall-gone |
| call-status | 3 | 3 | spark_status shape, all-services-ok stub sample, down-service handling (dead ports), scope denial |
| call-logs | 5 | 3 | spark_logs allowlisted service, line limit, invalid service, line bounds, missing service |
| call-runeval | 4 | 3 | run_eval start returns job id, invalid project/split rejected, holdout explicit, scope denial |
| call-evalstatus | 3 | 2 | eval_status unknown job, start-then-status done summary, scope denial, missing/wrong-type job id |
| call-digest | 6 | 4 | box_digest since filter, default 24h, limit truncation, bad/impossible timestamp -32602, scope denial |
| call-loading | 5 | 3 | loading_memory default and limit, limit bounds, scope denial, admin allowed |
| call-review | 5 | 3 | review start returns job id, invalid type, missing path, file-as-repo, keys refused, scope denial |
| call-reviewstatus | 3 | 2 | review_status unknown job, start-then-status done PASS summary, scope denial, missing/wrong-type job id |
| call-bus | 5 | 3 | bus_send signed stub id, bus_poll newest first and limit, invalid recipient, private-key body rejected, scope denial |
| call-dreaming | 4 | 2 | dreaming_status default and limit, limit bounds, scope denial, admin allowed |
| call-tts | 5 | 3 | tts_synthesise start returns job id, invalid speaker, missing text, start-then-status done summary, scope denial, unknown job |
| scope | 8 | 3 | read/write/admin enforcement, scope checked before validation |
| validation | 10 | 4 | missing/empty/out-of-range/wrong-type/extra args, unknown tool |
| robustness | 4 | 3 | server survives bad frames, blank lines, notifications, odd ids |
| cli | 2 | 1 | --help exits 0, EOF exits 0, unknown flag exits 2 |

## Scorer (fixed, in `score.py`)

- Frames cases: one fresh `python3 -m rawmcp --stub-only` process per
  case; all frames written to stdin at once, stdout read to EOF.
  The server must exit 0. Response count must match exactly. A case
  input may carry `server_args` to replace `--stub-only` (the
  down-service case uses dead-port URLs); those cases get a 30 s
  timeout instead of 15 s.
- Success responses: `jsonrpc` is `"2.0"`, the id matches, the result
  matches exactly (tools/call text payloads compared parsed). A
  frozen `"__ANY__"` leaf matches any actual value; everything else
  must match exactly, including dict keys and list lengths.
- Error responses: the id matches, the code matches, the message
  matches exactly where frozen, and `error.data.errors` matches
  exactly where frozen.
- CLI cases: the real `python -m rawmcp` command; the exit code must
  match.

## Pass threshold

100% dev, 100% holdout. No lower threshold was agreed.

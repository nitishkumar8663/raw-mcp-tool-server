# Frozen eval: Raw MCP Tool Server

## Version 3 (current)

FROZEN by evalkit (see FROZEN.md for the hash and date). 115 cases:
78 dev, 37 holdout. v2 plus two new kinds for the batch-1 extension
tools: `call-forget` (5 dev / 4 holdout) for `memory_forget` and
`call-status` (3 dev / 3 holdout) for `spark_status`. The tools/list
cases now expect all seven tools. v2 is archived under eval/v2/.

One status case (`dev-status-03-down-service`) runs the server live
against dead ports instead of `--stub-only`: every service URL points
at http://127.0.0.1:9, which refuses connections instantly on this
box, so the case proves down-service handling (each service ok false
and reachable false, lease and queue counts null, the call still
succeeds with backend live). Its host-varying fields (GPU, disk, RAM,
load, uptime) are frozen as `"__ANY__"` wildcards, which score.py
matches against any value; the services block is frozen exactly.
`--stub-only` (deterministic in-memory stub, no live services, no
model calls) and compares the wire responses against frozen expected
values: ids, result payloads (tools/call text payloads parsed back to
JSON and compared as objects), error codes, exact error messages and
exact validation error lists. A case that produces fewer or more
responses than expected fails.

Do not edit after freezing: any change to the cases, the scorer, or
the pass thresholds invalidates the result. If a case is found broken
(ambiguous frame, wrong expected value), record a dated freeze
amendment in FROZEN.md BEFORE the holdout run, with the reason.
The holdout runs once, and a holdout failure is reported, not tuned
away. Dev is for tuning.

## Version 2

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
JSON-Schema argument validation, and the seven Spark-service tools
against the deterministic stub. The live-backend path (real memory
service and dispatcher behind the tools, with per-call stub fallback)
is exercised by the demo (`demo/lifecycle_demo.py`, phase A) and the
unit tests, not by this frozen set: live service state changes, so it
cannot be frozen. The one exception is the dead-URL status case
above, which freezes the live backend's down-service behavior against
ports that refuse connections.

## Cases

115 cases in `eval_set.json`: 78 dev, 37 holdout. Each case: a script
of input frames (or a CLI invocation) and the exact responses the
server must produce. `kind` names the behavior the case proves.

| kind | dev | holdout | what it proves |
|---|---|---|---|
| framing | 11 | 5 | bad frames: batches, non-objects, bad jsonrpc/method/id/params, parse errors |
| initialize | 10 | 4 | version negotiation, scope defaults, unknown scopes, re-initialize |
| lifecycle | 6 | 2 | pre-initialize guards, ping, unknown methods, notifications |
| tools-list | 4 | 2 | discovery of all seven tools with name, description, schema |
| call-read | 10 | 4 | recall, notes, dispatcher status and route against the stub |
| call-write | 5 | 2 | store, ids, defaults, store-then-recall, store-then-notes |
| call-forget | 5 | 4 | forget existing, forget missing (deleted false, not an error), invalid id, scope denial, store-then-forget-then-recall-gone |
| call-status | 3 | 3 | spark_status shape, all-services-ok stub sample, down-service handling (dead ports), scope denial |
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

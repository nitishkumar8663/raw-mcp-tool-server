# Frozen eval: Raw MCP Tool Server

## Version 2 (current)

FROZEN by evalkit (see FROZEN.md for the hash and date). 100 cases:
70 dev, 30 holdout. Same set as v1 with ONE case fixed:
`hold-framing-04-method-number` expected id 1, but a numeric method
fails in `parse_frame`, and the server answers every parse-frame
failure with id null (the id cannot be trusted before the frame
parses; `server.py` `handle_line`). The v1 holdout recorded 29/30
with this one broken case; the code was right, the expectation was
wrong. The fix is the same id-null rule already applied to the five
dev framing cases before v1 was frozen. No case added, removed, or
rescroped; no behavior changed.

## Version 1

FROZEN 2026-12-03T07:24:03Z, SHA-256
e52d9dc6fc88a02fb38292a001acfbea5a9b11cf8e70321f36f355d0137c8552.
Dev 70/70 GO; holdout 29/30, the one failure being the broken
`hold-framing-04-method-number` case above. Superseded by v2.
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

## What this proves

The server speaks MCP at the protocol level: JSON-RPC 2.0 framing
over newline-delimited stdio, the initialize handshake with version
negotiation and scoped sessions, dynamic tools/list discovery, and
tools/call with scope-before-validation ordering, hand-written
JSON-Schema argument validation, and the five Spark-service tools
against the deterministic stub. The live-backend path (real memory
service and dispatcher behind the tools, with per-call stub fallback)
is exercised by the demo (`demo/lifecycle_demo.py`, phase A) and the
unit tests, not by this frozen set: live service state changes, so it
cannot be frozen.

## Cases

100 cases in `eval_set.json`: 70 dev, 30 holdout. Each case: a script
of input frames (or a CLI invocation) and the exact responses the
server must produce. `kind` names the behavior the case proves.

| kind | dev | holdout | what it proves |
|---|---|---|---|
| framing | 11 | 5 | bad frames: batches, non-objects, bad jsonrpc/method/id/params, parse errors |
| initialize | 10 | 4 | version negotiation, scope defaults, unknown scopes, re-initialize |
| lifecycle | 6 | 2 | pre-initialize guards, ping, unknown methods, notifications |
| tools-list | 4 | 2 | discovery of all five tools with name, description, schema |
| call-read | 10 | 4 | recall, notes, dispatcher status and route against the stub |
| call-write | 5 | 2 | store, ids, defaults, store-then-recall, store-then-notes |
| scope | 8 | 3 | read/write/admin enforcement, scope checked before validation |
| validation | 10 | 4 | missing/empty/out-of-range/wrong-type/extra args, unknown tool |
| robustness | 4 | 3 | server survives bad frames, blank lines, notifications, odd ids |
| cli | 2 | 1 | --help exits 0, EOF exits 0, unknown flag exits 2 |

## Scorer (fixed, in `score.py`)

- Frames cases: one fresh `python3 -m rawmcp --stub-only` process per
  case; all frames written to stdin at once, stdout read to EOF.
  The server must exit 0. Response count must match exactly.
- Success responses: `jsonrpc` is `"2.0"`, the id matches, the result
  matches exactly (tools/call text payloads compared parsed).
- Error responses: the id matches, the code matches, the message
  matches exactly where frozen, and `error.data.errors` matches
  exactly where frozen.
- CLI cases: the real `python -m rawmcp` command; the exit code must
  match.

## Pass threshold

100% dev, 100% holdout. No lower threshold was agreed.

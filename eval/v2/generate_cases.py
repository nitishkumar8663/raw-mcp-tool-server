"""Generate the frozen 100-case eval set for the Raw MCP Tool Server.

Deterministic: every case runs the real server as a subprocess with
``--stub-only`` (no live services, no model calls) and compares the
wire responses against frozen expected values derived from the
protocol as implemented (server.py, jsonrpc.py, tools.py, backend.py,
validate.py) and the demo transcript (demo/evidence.txt).

Layout: 100 cases, 70 dev / 30 holdout, 10 kinds. The generator is
frozen with the set: rerunning it must reproduce eval_set.json
byte-for-byte (it is deterministic; no timestamps, no randomness).

Self-check: after writing the set, run ``python3 score.py --split dev``
from this directory. All 70 dev cases must pass against the current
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


def case(cid, split, kind, frames, responses, notes, cli=None):
    entry = {"id": cid, "split": split, "kind": kind, "notes": notes}
    if cli is not None:
        entry["input"] = {"cli": cli}
        entry["expected"] = {"exit_code": cli.pop("expect_exit")}
    else:
        entry["input"] = {"frames": frames}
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
    "tools/list returns all five tools with name, description, schema.")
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
         "call-write", "scope", "validation", "robustness", "cli"]


def main():
    dev = [c for c in CASES if c["split"] == "dev"]
    hold = [c for c in CASES if c["split"] == "holdout"]
    assert len(CASES) == 100, f"{len(CASES)} cases, want 100"
    assert len(dev) == 70, f"{len(dev)} dev cases, want 70"
    assert len(hold) == 30, f"{len(hold)} holdout cases, want 30"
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
    out = {"version": "v2", "cases": CASES}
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

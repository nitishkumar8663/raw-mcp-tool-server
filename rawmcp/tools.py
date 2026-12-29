"""Tool registry: dynamic discovery + scoped permissions.

Each tool declares:
  * a name, description and JSON-Schema input schema (what tools/list
    advertises, and what tools/call validates arguments against), and
  * a scope: "read", "write" or "admin".

Scope rule (checked by the server before validation and execution):
a session may call a tool iff the tool's scope is in the session's scope
set, or the session holds "admin" (admin implies read + write).

Tools are registered at runtime. tools/list reflects whatever is in
the registry at call time, which is the dynamic-discovery half of MCP.
"""

from dataclasses import dataclass, field

READ = "read"
WRITE = "write"
ADMIN = "admin"
SCOPES = (READ, WRITE, ADMIN)


@dataclass
class Tool:
    name: str
    description: str
    scope: str
    input_schema: dict
    handler: object  # callable(arguments: dict, backend) -> dict

    def to_mcp_dict(self):
        return {
            "name": self.name,
            "description": self.description,
            "inputSchema": self.input_schema,
        }


@dataclass
class ToolRegistry:
    tools: dict = field(default_factory=dict)

    def register(self, tool):
        if tool.scope not in SCOPES:
            raise ValueError(f"unknown scope {tool.scope!r} for tool "
                             f"{tool.name!r}")
        if tool.name in self.tools:
            raise ValueError(f"tool {tool.name!r} already registered")
        self.tools[tool.name] = tool
        return tool

    def get(self, name):
        return self.tools.get(name)

    def list_tools(self):
        return [tool.to_mcp_dict() for tool in self.tools.values()]


def _schema(properties, required=()):
    return {
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
    }


def build_registry(backend):
    """Register the Spark-service tools against a backend instance."""
    registry = ToolRegistry()

    registry.register(Tool(
        name="memory_recall",
        description="Semantic recall from the Spark common memory service: "
                    "returns the most relevant stored records for a query.",
        scope=READ,
        input_schema=_schema({
            "text": {"type": "string", "minLength": 1, "maxLength": 2000},
            "top_k": {"type": "integer", "minimum": 1, "maximum": 20},
        }, required=("text",)),
        handler=lambda args, b: b.memory_recall(
            args["text"], top_k=args.get("top_k", 5)),
    ))

    registry.register(Tool(
        name="memory_store",
        description="Store a record in the Spark common memory service. "
                    "Write-scoped: a read-only session cannot call it.",
        scope=WRITE,
        input_schema=_schema({
            "text": {"type": "string", "minLength": 1, "maxLength": 10000},
            "author": {"type": "string", "minLength": 1, "maxLength": 200},
            "type": {"type": "string", "minLength": 1, "maxLength": 100},
            "title": {"type": "string", "maxLength": 500},
            "source": {"type": "string", "maxLength": 500},
            "salience": {"type": "integer", "minimum": 1, "maximum": 10},
        }, required=("text", "author")),
        handler=lambda args, b: b.memory_store(
            args["text"], args["author"], rtype=args.get("type", "note"),
            title=args.get("title"), source=args.get("source"),
            salience=args.get("salience", 5)),
    ))

    registry.register(Tool(
        name="memory_notes",
        description="List the Spark common memory service's notes "
                    "(title + text, most recently updated first).",
        scope=READ,
        input_schema=_schema({}),
        handler=lambda args, b: b.memory_notes(),
    ))

    registry.register(Tool(
        name="dispatcher_status",
        description="Health of the Spark tier-1 dispatcher and memory "
                    "service (GET /health on each). Read-only.",
        scope=READ,
        input_schema=_schema({}),
        handler=lambda args, b: b.dispatcher_health(),
    ))

    registry.register(Tool(
        name="dispatcher_route",
        description="Classify a message the way the tier-1 dispatcher "
                    "would route it (fast vs full, action, canned reply) "
                    "using a dry run: no LLM call, no device action.",
        scope=READ,
        input_schema=_schema({
            "text": {"type": "string", "minLength": 1, "maxLength": 2000},
        }, required=("text",)),
        handler=lambda args, b: b.dispatcher_route(args["text"]),
    ))

    registry.register(Tool(
        name="memory_forget",
        description="Delete a stored record from the Spark common memory "
                    "service by id. A missing id returns deleted false "
                    "with a note, not an error. Write-scoped: a read-only "
                    "session cannot call it.",
        scope=WRITE,
        input_schema=_schema({
            "id": {"type": "integer", "minimum": 1},
        }, required=("id",)),
        handler=lambda args, b: b.memory_forget(args["id"]),
    ))

    registry.register(Tool(
        name="spark_status",
        description="Health of all six Spark services (dispatcher, "
                    "memory, TTS, semantic gateway, three-tier memory, "
                    "resource manager with lease and queue counts) plus "
                    "GPU temperature, disk, RAM, load and uptime. "
                    "Read-only. A down service reports ok false and "
                    "never fails the whole call.",
        scope=READ,
        input_schema=_schema({}),
        handler=lambda args, b: b.spark_status(),
    ))

    registry.register(Tool(
        name="spark_logs",
        description="Tail the journal of one allowlisted Spark service "
                    "(dispatcher, memory, tts, gateway, three_tier, "
                    "resource_manager, bus_guard), newest lines last. "
                    "Read-only. The service name must be one of the "
                    "allowlisted names; anything else is rejected.",
        scope=READ,
        input_schema=_schema({
            "service": {"type": "string", "enum": [
                "dispatcher", "memory", "tts", "gateway", "three_tier",
                "resource_manager", "bus_guard"]},
            "lines": {"type": "integer", "minimum": 1, "maximum": 200},
        }, required=("service",)),
        handler=lambda args, b: b.spark_logs(
            args["service"], lines=args.get("lines", 50)),
    ))

    registry.register(Tool(
        name="run_eval",
        description="Start a frozen-eval run for one Spark project and "
                    "return immediately with a job id: the eval runs "
                    "detached under the resource manager, never inside "
                    "this call. Poll the job with eval_status. The "
                    "project must be a directory relative to "
                    "the Spark home directory under an allowlisted root "
                    "(agentic-projects, fde-builds, fde-projects, "
                    "inference-projects, autonomous-projects) containing "
                    "eval/run_eval.py. The split is dev or holdout; "
                    "holdout is a separate explicit call, never implied. "
                    "Admin-scoped: it spends GPU/CPU and writes results.",
        scope=ADMIN,
        input_schema=_schema({
            "project": {"type": "string", "minLength": 1,
                        "maxLength": 500},
            "split": {"type": "string", "enum": ["dev", "holdout"]},
        }, required=("project", "split")),
        handler=lambda args, b: b.run_eval(args["project"],
                                           args["split"]),
    ))

    registry.register(Tool(
        name="eval_status",
        description="Poll one eval job started by run_eval: state "
                    "(queued, running, done, failed) and, when done, "
                    "passed/total plus the results file path. An "
                    "unknown job id is an error, not a crash. Read-only.",
        scope=READ,
        input_schema=_schema({
            "job_id": {"type": "string", "minLength": 1,
                       "maxLength": 200},
        }, required=("job_id",)),
        handler=lambda args, b: b.eval_status(args["job_id"]),
    ))

    registry.register(Tool(
        name="box_digest",
        description="What changed on the box since a timestamp: new "
                    "commits, eval results, memory records and dreaming "
                    "output in one call. The timestamp is ISO 8601; "
                    "omit it for the last 24 hours. Each section is "
                    "newest first, capped at limit items (default 10) "
                    "with a total and a truncated flag. A section with "
                    "no source or no changes reports empty, not an "
                    "error. Read-only.",
        scope=READ,
        input_schema=_schema({
            "since": {"type": "string", "minLength": 1,
                      "maxLength": 100},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
        }),
        handler=lambda args, b: b.box_digest(
            since=args.get("since"), limit=args.get("limit", 10)),
    ))

    registry.register(Tool(
        name="review",
        description="Start an on-demand local-model review of one file or "
                    "directory on the box and return immediately with "
                    "a job id: the review runs detached under the reviewer, "
                    "never inside this call. Poll the job with "
                    "review_status. The path is relative to the Spark "
                    "home directory; type repo needs a directory, "
                    "article/post/comment need a file. Article reviews "
                    "need truth and image. Admin-scoped: it loads a "
                    "30B model and takes minutes.",
        scope=ADMIN,
        input_schema=_schema({
            "path": {"type": "string", "minLength": 1,
                     "maxLength": 500},
            "type": {"type": "string", "enum": [
                "article", "post", "comment", "repo"]},
            "truth": {"type": "string", "minLength": 1,
                      "maxLength": 500},
            "image": {"type": "string", "minLength": 1,
                      "maxLength": 500},
            "description": {"type": "string", "maxLength": 2000},
        }, required=("path", "type")),
        handler=lambda args, b: b.review(
            args["type"], args["path"], truth=args.get("truth"),
            image=args.get("image"),
            description=args.get("description")),
    ))

    registry.register(Tool(
        name="review_status",
        description="Poll one review job started by review: state "
                    "(queued, running, done, failed) and, when done, "
                    "the verdict, findings and the review log path. "
                    "An unknown job id is an error, not a crash. "
                    "Read-only.",
        scope=READ,
        input_schema=_schema({
            "job_id": {"type": "string", "minLength": 1,
                       "maxLength": 200},
        }, required=("job_id",)),
        handler=lambda args, b: b.review_status(args["job_id"]),
    ))

    registry.register(Tool(
        name="loading_memory",
        description="Session-start memory bundle: the memory index "
                    "file plus the most recently stored records and "
                    "the notes list, with counts. Read-only. The "
                    "index is the durable-facts file rebuilt nightly "
                    "by the dreaming pass; records are newest first, "
                    "capped at limit (default 10).",
        scope=READ,
        input_schema=_schema({
            "limit": {"type": "integer", "minimum": 1, "maximum": 20},
        }),
        handler=lambda args, b: b.loading_memory(
            limit=args.get("limit", 10)),
    ))

    registry.register(Tool(
        name="bus_send",
        description="Send a signed task to the coordinator agent on the agent-coordinator "
                    "task bus: writes one HMAC-signed envelope to "
                    "the bus inbox. The envelope is signed with the "
                    "sender bus key; without a usable key the call "
                    "fails instead of writing unsigned. Write-scoped. "
                    "Nothing in a bus file auto-executes; a reply is "
                    "findings, not authorisation.",
        scope=WRITE,
        input_schema=_schema({
            "to": {"type": "string", "enum": ["coordinator"]},
            "task": {"type": "string", "minLength": 1,
                     "maxLength": 200},
            "body": {"type": "string", "minLength": 1,
                     "maxLength": 10000},
            "reply_to": {"type": "string", "minLength": 1,
                         "maxLength": 200},
            "needs_owner": {"type": "boolean"},
        }, required=("to", "task", "body")),
        handler=lambda args, b: b.bus_send(
            args["to"], args["task"], args["body"],
            reply_to=args.get("reply_to"),
            needs_owner=args.get("needs_owner", True)),
    ))

    registry.register(Tool(
        name="bus_poll",
        description="List replies from the coordinator agent in the bus outbox, "
                    "newest first, capped at limit (default 10). "
                    "Read-only. Bodies are capped; unreadable files "
                    "are skipped and counted, never an error.",
        scope=READ,
        input_schema=_schema({
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
        }),
        handler=lambda args, b: b.bus_poll(
            limit=args.get("limit", 10)),
    ))

    registry.register(Tool(
        name="dreaming_status",
        description="Status of the nightly dreaming pass: the latest "
                    "pass and recent passes parsed from the dreaming "
                    "log, with the daily 02:00 UTC schedule. "
                    "Read-only. A missing log reports empty, not an "
                    "error.",
        scope=READ,
        input_schema=_schema({
            "limit": {"type": "integer", "minimum": 1, "maximum": 10},
        }),
        handler=lambda args, b: b.dreaming_status(
            limit=args.get("limit", 3)),
    ))

    registry.register(Tool(
        name="tts_synthesise",
        description="Start a TTS synthesis with the default voice and "
                    "return immediately with a job id: the audio "
                    "renders detached and is written as a WAV file "
                    "on the box. Poll the job with tts_status. "
                    "Admin-scoped: it spends GPU/CPU and writes a "
                    "file.",
        scope=ADMIN,
        input_schema=_schema({
            "text": {"type": "string", "minLength": 1,
                     "maxLength": 2000},
            "speaker": {"type": "string", "enum": ["default"]},
        }, required=("text",)),
        handler=lambda args, b: b.tts_synthesise(
            args["text"], speaker=args.get("speaker", "default")),
    ))

    registry.register(Tool(
        name="tts_status",
        description="Poll one TTS job started by tts_synthesise: "
                    "state (queued, running, done, failed) and, when "
                    "done, the WAV path on the box plus audio and "
                    "synthesis seconds. An unknown job id is an "
                    "error, not a crash. Read-only.",
        scope=READ,
        input_schema=_schema({
            "job_id": {"type": "string", "minLength": 1,
                       "maxLength": 200},
        }, required=("job_id",)),
        handler=lambda args, b: b.tts_status(args["job_id"]),
    ))

    return registry

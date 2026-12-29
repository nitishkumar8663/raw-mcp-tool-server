"""The MCP server: lifecycle, dispatch, scoped permissions, stdio loop.

Protocol implemented (hand-rolled, no SDK):
  JSON-RPC 2.0 over newline-delimited JSON on stdio, one message per
  line. MCP handshake targeting protocol version 2025-06-18 (with
  2024-11-05 accepted for negotiation).

Methods:
  initialize                handshake; negotiates protocolVersion,
                            records the client's scopes, advertises
                            capabilities {tools: {listChanged: false}}
  notifications/initialized notification; no response
  ping                      -> {} (allowed before initialize)
  tools/list                dynamic discovery from the live registry
  tools/call                scope check, then argument validation
                            against the tool's JSON Schema, then dispatch
  notifications/*           any other notification; no response
  anything else             -32601 Method not found

Ordering: only initialize, ping and notifications are answered before
the handshake; any other method first gets -32003 Not initialized.

Errors are always JSON-RPC error objects (never a crash, never a bare
traceback): permission denials are -32001, validation failures -32602,
unknown tools -32602, backend failures -32002. A malformed frame
produces one error response and the server keeps serving.

Shutdown is clean: EOF on stdin (or SIGTERM/SIGINT) ends the loop and
the process exits 0. There is no MCP "shutdown" method; a real client
closes stdin when it is done.
"""

import sys

from . import jsonrpc
from .backend import LiveBackend
from .errors import (
    INSUFFICIENT_SCOPE,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
    NOT_INITIALIZED,
    TOOL_FAILED,
    JsonRpcError,
)
from .tools import SCOPES, build_registry
from .validate import ValidationError, validate_or_raise

SERVER_NAME = "spark-raw-mcp"
SERVER_VERSION = "0.1.0"
PROTOCOL_VERSION = "2025-06-18"
SUPPORTED_PROTOCOL_VERSIONS = ("2025-06-18", "2024-11-05")


class Session:
    """Per-connection client state, set by initialize."""

    def __init__(self):
        self.initialized = False
        self.protocol_version = None
        self.client_info = {}
        self.scopes = frozenset(["read"])


class McpServer:
    def __init__(self, backend=None, registry=None):
        self.backend = backend if backend is not None else LiveBackend()
        self.registry = (
            registry if registry is not None
            else build_registry(self.backend)
        )
        self.session = Session()

    # -- framing ------------------------------------------------------
    def handle_line(self, line):
        """Handle one input line. Returns the response line (str) or
        None when no response is due (blank line / notification)."""
        try:
            msg = jsonrpc.parse_frame(line)
        except JsonRpcError as exc:
            return jsonrpc.encode(jsonrpc.error_response(None, exc))
        if msg is None:
            return None
        if jsonrpc.is_notification(msg):
            self._handle_notification(msg)
            return None
        try:
            result = self._dispatch(msg)
        except JsonRpcError as exc:
            return jsonrpc.encode(
                jsonrpc.error_response(msg.get("id"), exc))
        except Exception as exc:  # noqa: BLE001 - never crash on a frame
            return jsonrpc.encode(jsonrpc.error_response(
                msg.get("id"),
                JsonRpcError(INTERNAL_ERROR, f"Internal error: {exc}")))
        return jsonrpc.encode(
            jsonrpc.success_response(msg.get("id"), result))

    # -- dispatch -----------------------------------------------------
    def _dispatch(self, msg):
        method = msg["method"]
        if method == "initialize":
            return self._initialize(msg)
        if method == "ping":
            return {}
        if not self.session.initialized:
            raise JsonRpcError(
                NOT_INITIALIZED,
                "Not initialized: send 'initialize' first")
        if method == "tools/list":
            return {"tools": self.registry.list_tools()}
        if method == "tools/call":
            return self._tools_call(msg)
        raise JsonRpcError(METHOD_NOT_FOUND, f"Method not found: {method}")

    def _handle_notification(self, msg):
        # notifications/initialized and any other notification: the
        # server takes no action and sends no response.
        return None

    # -- initialize ---------------------------------------------------
    def _initialize(self, msg):
        params = jsonrpc.require_params_object(msg)
        client_version = params.get("protocolVersion")
        if not isinstance(client_version, str) or not client_version:
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: 'protocolVersion' must be a non-empty "
                "string")
        capabilities = params.get("capabilities", {})
        if not isinstance(capabilities, dict):
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: 'capabilities' must be an object")
        client_info = params.get("clientInfo", {})
        if not isinstance(client_info, dict):
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: 'clientInfo' must be an object")
        scopes = params.get("scopes", ["read"])
        if not isinstance(scopes, list) or not all(
                isinstance(s, str) for s in scopes):
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: 'scopes' must be a list of strings")
        unknown = [s for s in scopes if s not in SCOPES]
        if unknown:
            raise JsonRpcError(
                INVALID_PARAMS,
                f"Invalid params: unknown scope(s): {', '.join(unknown)} "
                f"(known scopes: {', '.join(SCOPES)})")
        negotiated = (client_version if client_version
                      in SUPPORTED_PROTOCOL_VERSIONS else PROTOCOL_VERSION)
        self.session.initialized = True
        self.session.protocol_version = negotiated
        self.session.client_info = client_info
        self.session.scopes = frozenset(scopes) if scopes else frozenset(
            ["read"])
        return {
            "protocolVersion": negotiated,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": "Spark services as MCP tools. Call tools/list "
                            "to discover tools, tools/call to run one. "
                            "Each tool is scoped read, write or admin.",
        }

    # -- tools/call ---------------------------------------------------
    def _tools_call(self, msg):
        params = jsonrpc.require_params_object(msg)
        name = jsonrpc.require_string(params, "name")
        tool = self.registry.get(name)
        if tool is None:
            raise JsonRpcError(
                INVALID_PARAMS, f"Invalid params: unknown tool '{name}'")
        # Scope check first: authorisation before validation.
        if tool.scope not in self.session.scopes \
                and "admin" not in self.session.scopes:
            raise JsonRpcError(
                INSUFFICIENT_SCOPE,
                f"Insufficient scope: tool '{name}' requires scope "
                f"'{tool.scope}', session holds "
                f"{sorted(self.session.scopes)}")
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: 'arguments' must be an object")
        try:
            validate_or_raise(arguments, tool.input_schema)
        except ValidationError as exc:
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: argument validation failed",
                data={"errors": exc.errors})
        try:
            payload = tool.handler(arguments, self.backend)
        except ValidationError as exc:
            # A handler that validates its own arguments (box_digest
            # parses its timestamp here, where the schema cannot check
            # that a date is real) reports -32602 like schema
            # validation, not a -32002 tool failure.
            raise JsonRpcError(
                INVALID_PARAMS,
                "Invalid params: argument validation failed",
                data={"errors": exc.errors})
        except Exception as exc:  # noqa: BLE001 - tool failure, not crash
            raise JsonRpcError(
                TOOL_FAILED,
                f"Tool '{name}' failed: {exc}")
        return {
            "content": [{
                "type": "text",
                "text": jsonrpc.encode(payload) if not isinstance(
                    payload, str) else payload,
            }],
        }

    # -- stdio loop ---------------------------------------------------
    def serve_forever(self, instream=None, outstream=None):
        instream = instream if instream is not None else sys.stdin
        outstream = outstream if outstream is not None else sys.stdout
        try:
            for line in instream:
                response = self.handle_line(line)
                if response is not None:
                    outstream.write(response + "\n")
                    outstream.flush()
        except KeyboardInterrupt:
            pass
        except BrokenPipeError:
            pass
        return 0


def main(argv=None):
    import argparse

    parser = argparse.ArgumentParser(
        description="Raw MCP tool server (stdio, JSON-RPC 2.0, no SDK).")
    parser.add_argument(
        "--memory-url", default="http://127.0.0.1:18792",
        help="Common memory service base URL")
    parser.add_argument(
        "--dispatcher-url", default="http://127.0.0.1:18791",
        help="Tier-1 dispatcher base URL")
    parser.add_argument(
        "--tts-url", default="http://127.0.0.1:18793",
        help="TTS service base URL")
    parser.add_argument(
        "--gateway-url", default="http://127.0.0.1:18795",
        help="Semantic gateway base URL")
    parser.add_argument(
        "--three-tier-url", default="http://127.0.0.1:18796",
        help="Three-tier memory service base URL")
    parser.add_argument(
        "--resource-manager-url", default="http://127.0.0.1:18797",
        help="Resource manager base URL")
    parser.add_argument(
        "--stub-only", action="store_true",
        help="Never call the live services; use the in-memory stub")
    args = parser.parse_args(argv)
    backend = LiveBackend(memory_url=args.memory_url,
                          dispatcher_url=args.dispatcher_url,
                          stub_only=args.stub_only,
                          tts_url=args.tts_url,
                          gateway_url=args.gateway_url,
                          three_tier_url=args.three_tier_url,
                          resource_manager_url=args.resource_manager_url)
    server = McpServer(backend=backend)
    return server.serve_forever()

"""JSON-RPC 2.0 framing over newline-delimited JSON (the MCP stdio
transport: one JSON value per line on stdin/stdout).

This module only frames messages. Method dispatch lives in server.py.

Batching: the MCP stdio transport sends one message per line and the MCP
spec does not use JSON-RPC batches, so a JSON array on a line is rejected
with Invalid Request (-32600) instead of being half-supported.
"""

import json

from .errors import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    PARSE_ERROR,
    JsonRpcError,
)

JSONRPC_VERSION = "2.0"


def parse_frame(line):
    """Parse one input line into a request/notification dict.

    Returns None for a blank line (ignored, no response).
    Raises JsonRpcError(PARSE_ERROR) for malformed JSON. The caller
    turns it into an error response with id null.
    Raises JsonRpcError(INVALID_REQUEST) for well-formed JSON that is
    not a valid JSON-RPC request object (including batch arrays).
    """
    if not line.strip():
        return None
    try:
        msg = json.loads(line)
    except ValueError:
        raise JsonRpcError(PARSE_ERROR, "Parse error: line is not valid JSON")
    if isinstance(msg, list):
        raise JsonRpcError(
            INVALID_REQUEST,
            "Invalid Request: batch requests are not supported "
            "on this transport (one JSON value per line)",
        )
    if not isinstance(msg, dict):
        raise JsonRpcError(
            INVALID_REQUEST, "Invalid Request: message must be a JSON object"
        )
    if msg.get("jsonrpc") != JSONRPC_VERSION:
        raise JsonRpcError(
            INVALID_REQUEST,
            "Invalid Request: 'jsonrpc' must be exactly \"2.0\"",
        )
    method = msg.get("method")
    if not isinstance(method, str) or not method:
        raise JsonRpcError(
            INVALID_REQUEST,
            "Invalid Request: 'method' must be a non-empty string",
        )
    msg_id = msg.get("id", None)
    if msg_id is not None and not isinstance(msg_id, (str, int)):
        raise JsonRpcError(
            INVALID_REQUEST,
            "Invalid Request: 'id' must be a string, a number, or absent",
        )
    if isinstance(msg_id, bool):
        raise JsonRpcError(
            INVALID_REQUEST, "Invalid Request: 'id' must not be a boolean"
        )
    params = msg.get("params", None)
    if params is not None and not isinstance(params, (dict, list)):
        raise JsonRpcError(
            INVALID_REQUEST,
            "Invalid Request: 'params' must be an object or an array",
        )
    return msg


def is_notification(msg):
    """A message with no 'id' member is a notification: never answered."""
    return "id" not in msg


def success_response(msg_id, result):
    return {"jsonrpc": JSONRPC_VERSION, "id": msg_id, "result": result}


def error_response(msg_id, error):
    """Build an error response from a JsonRpcError (or a plain code/message)."""
    if isinstance(error, JsonRpcError):
        err = error.to_dict()
    else:
        err = {"code": INTERNAL_ERROR, "message": str(error)}
    return {"jsonrpc": JSONRPC_VERSION, "id": msg_id, "error": err}


def encode(msg):
    """Serialise one response message to a single line (no newline)."""
    return json.dumps(msg, ensure_ascii=False, separators=(",", ":"))


def require_params_object(msg):
    """tools/call-style methods take an object params; anything else is
    Invalid params. Missing params counts as an empty object."""
    params = msg.get("params", None)
    if params is None:
        return {}
    if not isinstance(params, dict):
        raise JsonRpcError(
            INVALID_PARAMS, "Invalid params: 'params' must be an object"
        )
    return params


def require_string(params, key):
    value = params.get(key)
    if not isinstance(value, str) or not value:
        raise JsonRpcError(
            INVALID_PARAMS,
            f"Invalid params: '{key}' must be a non-empty string",
        )
    return value

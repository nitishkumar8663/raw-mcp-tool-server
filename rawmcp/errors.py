"""JSON-RPC 2.0 error type and the standard + server-defined error codes.

Standard codes (JSON-RPC 2.0 spec):
  -32700  Parse error
  -32600  Invalid Request
  -32601  Method not found
  -32602  Invalid params
  -32603  Internal error

Server-defined codes (the -32000..-32099 range is reserved for
implementation-defined server errors):
  -32001  Insufficient scope (scoped-permissions denial)
  -32002  Tool execution failed (the tool's backend raised)
  -32003  Not initialized (a method other than initialize/ping was
          called before the initialize handshake completed)
"""


class JsonRpcError(Exception):
    """An error that maps directly onto a JSON-RPC error object."""

    def __init__(self, code, message, data=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data

    def to_dict(self):
        err = {"code": self.code, "message": self.message}
        if self.data is not None:
            err["data"] = self.data
        return err


PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
INSUFFICIENT_SCOPE = -32001
TOOL_FAILED = -32002
NOT_INITIALIZED = -32003

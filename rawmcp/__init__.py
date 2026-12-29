"""Raw MCP tool server: hand-rolled JSON-RPC 2.0 + MCP over stdio.

Stdlib only. No MCP SDK, no Pydantic, no third-party JSON-RPC library.
"""

__version__ = "0.1.0"

from .errors import JsonRpcError  # noqa: F401
from .server import McpServer, PROTOCOL_VERSION  # noqa: F401
from .tools import Tool, ToolRegistry, SCOPES  # noqa: F401

__all__ = ["__version__", "JsonRpcError", "McpServer", "PROTOCOL_VERSION",
           "Tool", "ToolRegistry", "SCOPES"]

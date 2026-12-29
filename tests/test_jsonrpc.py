"""JSON-RPC framing: valid requests, error cases, malformed JSON,
unknown methods, invalid params. In-process, via McpServer.handle_line
against the stub backend. No subprocess needed here."""

import json
import unittest

from rawmcp.backend import StubBackend
from rawmcp.server import McpServer
from rawmcp.tools import build_registry


def make_server():
    backend = StubBackend()
    return McpServer(backend=backend, registry=build_registry(backend))


def send(server, obj):
    line = server.handle_line(
        obj if isinstance(obj, str) else json.dumps(obj))
    return json.loads(line) if line is not None else None


class TestFraming(unittest.TestCase):
    def setUp(self):
        self.server = make_server()

    def test_ping_before_initialize(self):
        resp = send(self.server, {"jsonrpc": "2.0", "id": 1,
                                  "method": "ping"})
        self.assertEqual(resp, {"jsonrpc": "2.0", "id": 1, "result": {}})

    def test_initialize_then_ping(self):
        send(self.server, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                           "params": {"protocolVersion": "2025-06-18",
                                      "capabilities": {},
                                      "clientInfo": {"name": "t"}}})
        resp = send(self.server, {"jsonrpc": "2.0", "id": "abc",
                                  "method": "ping"})
        self.assertEqual(resp["result"], {})
        self.assertEqual(resp["id"], "abc")

    def test_malformed_json_parse_error(self):
        resp = send(self.server, "{not json")
        self.assertEqual(resp["error"]["code"], -32700)
        self.assertIsNone(resp["id"])
        self.assertEqual(resp["jsonrpc"], "2.0")

    def test_batch_array_rejected(self):
        resp = send(self.server, "[]")
        self.assertEqual(resp["error"]["code"], -32600)
        self.assertIn("batch", resp["error"]["message"].lower())

    def test_non_object_rejected(self):
        resp = send(self.server, "42")
        self.assertEqual(resp["error"]["code"], -32600)

    def test_missing_jsonrpc_field(self):
        resp = send(self.server, {"id": 1, "method": "ping"})
        self.assertEqual(resp["error"]["code"], -32600)

    def test_wrong_jsonrpc_version(self):
        resp = send(self.server, {"jsonrpc": "1.0", "id": 1,
                                  "method": "ping"})
        self.assertEqual(resp["error"]["code"], -32600)

    def test_missing_method(self):
        resp = send(self.server, {"jsonrpc": "2.0", "id": 1})
        self.assertEqual(resp["error"]["code"], -32600)

    def test_boolean_id_rejected(self):
        resp = send(self.server, {"jsonrpc": "2.0", "id": True,
                                  "method": "ping"})
        self.assertEqual(resp["error"]["code"], -32600)

    def test_blank_line_no_response(self):
        self.assertIsNone(self.server.handle_line(""))
        self.assertIsNone(self.server.handle_line("   \n"))

    def test_notification_no_response(self):
        resp = send(self.server, {"jsonrpc": "2.0",
                                  "method": "notifications/initialized"})
        self.assertIsNone(resp)

    def test_unknown_notification_no_response(self):
        resp = send(self.server, {"jsonrpc": "2.0",
                                  "method": "notifications/cancelled",
                                  "params": {"requestId": 1}})
        self.assertIsNone(resp)

    def test_unknown_method(self):
        send(self.server, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                           "params": {"protocolVersion": "2025-06-18",
                                      "capabilities": {}}})
        resp = send(self.server, {"jsonrpc": "2.0", "id": 2,
                                  "method": "resources/list"})
        self.assertEqual(resp["error"]["code"], -32601)

    def test_tools_list_before_initialize(self):
        resp = send(self.server, {"jsonrpc": "2.0", "id": 1,
                                  "method": "tools/list"})
        self.assertEqual(resp["error"]["code"], -32003)

    def test_tools_call_before_initialize(self):
        resp = send(self.server, {"jsonrpc": "2.0", "id": 1,
                                  "method": "tools/call",
                                  "params": {"name": "memory_recall",
                                             "arguments": {"text": "x"}}})
        self.assertEqual(resp["error"]["code"], -32003)

    def test_null_id_request_answered_with_null_id(self):
        resp = send(self.server, {"jsonrpc": "2.0", "id": None,
                                  "method": "ping"})
        self.assertEqual(resp["id"], None)
        self.assertEqual(resp["result"], {})

    def test_error_response_shape(self):
        resp = send(self.server, "{broken")
        self.assertEqual(set(resp.keys()), {"jsonrpc", "id", "error"})
        self.assertEqual(set(resp["error"].keys()), {"code", "message"})


if __name__ == "__main__":
    unittest.main()

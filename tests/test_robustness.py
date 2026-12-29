"""Server robustness: a bad frame never kills the server, a failing
tool returns -32002 instead of crashing, EOF shuts down cleanly."""

import json
import unittest

from helpers import StdioClient
from rawmcp.backend import StubBackend
from rawmcp.server import McpServer
from rawmcp.tools import Tool, ToolRegistry


class TestRobustnessSubprocess(unittest.TestCase):
    def setUp(self):
        self.client = StdioClient("--stub-only")
        self.client.initialize()

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    def test_garbage_line_then_ping(self):
        self.client.send_raw("{garbage")
        resp = self.client.recv()
        self.assertEqual(resp["error"]["code"], -32700)
        resp = self.client.request("ping")
        self.assertEqual(resp["result"], {})

    def test_batch_then_ping(self):
        self.client.send_raw('[{"jsonrpc": "2.0", "id": 1, '
                             '"method": "ping"}]')
        resp = self.client.recv()
        self.assertEqual(resp["error"]["code"], -32600)
        resp = self.client.request("ping")
        self.assertEqual(resp["result"], {})

    def test_bool_id_then_ping(self):
        self.client.send_raw(
            '{"jsonrpc": "2.0", "id": true, "method": "ping"}')
        resp = self.client.recv()
        self.assertEqual(resp["error"]["code"], -32600)
        resp = self.client.request("ping")
        self.assertEqual(resp["result"], {})

    def test_many_bad_frames_in_a_row(self):
        for _ in range(5):
            self.client.send_raw("not json at all")
            resp = self.client.recv()
            self.assertEqual(resp["error"]["code"], -32700)
        resp = self.client.request("tools/list")
        self.assertEqual(len(resp["result"]["tools"]), 19)

    def test_unknown_method_then_tools_still_work(self):
        resp = self.client.request("resources/list")
        self.assertEqual(resp["error"]["code"], -32601)
        resp = self.client.call("memory_notes", {})
        self.assertNotIn("error", resp)

    def test_eof_exit_zero(self):
        self.assertEqual(self.client.close(), 0)


class TestFailingToolUnit(unittest.TestCase):
    """A handler that raises must produce -32002, not kill the server."""

    def test_handler_exception_becomes_tool_failed(self):
        def boom(args, backend):
            raise RuntimeError("kaboom")

        registry = ToolRegistry()
        registry.register(Tool(
            name="boom", description="always fails", scope="read",
            input_schema={"type": "object", "properties": {}},
            handler=boom))
        server = McpServer(backend=StubBackend(), registry=registry)
        server.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18",
                       "capabilities": {}}}))
        resp = json.loads(server.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "boom", "arguments": {}}})))
        self.assertEqual(resp["error"]["code"], -32002)
        self.assertIn("kaboom", resp["error"]["message"])
        # Server still answers afterwards.
        resp = json.loads(server.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 3, "method": "ping"})))
        self.assertEqual(resp["result"], {})


if __name__ == "__main__":
    unittest.main()

"""MCP lifecycle over a real subprocess (stub backend):
initialize negotiation, capabilities, scope handling, ping, EOF exit."""

import unittest

from helpers import StdioClient


class TestLifecycle(unittest.TestCase):
    def setUp(self):
        self.client = StdioClient("--stub-only")

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    def test_initialize_echoes_supported_version(self):
        resp = self.client.initialize(protocol="2025-06-18")
        self.assertEqual(resp["result"]["protocolVersion"], "2025-06-18")

    def test_initialize_accepts_older_supported_version(self):
        resp = self.client.initialize(protocol="2024-11-05")
        self.assertEqual(resp["result"]["protocolVersion"], "2024-11-05")

    def test_initialize_unknown_version_falls_back_to_latest(self):
        resp = self.client.initialize(protocol="1999-01-01")
        self.assertEqual(resp["result"]["protocolVersion"], "2025-06-18")

    def test_initialize_advertises_server_info_and_tools(self):
        resp = self.client.initialize()
        result = resp["result"]
        self.assertEqual(result["serverInfo"]["name"], "spark-raw-mcp")
        self.assertIn("tools", result["capabilities"])
        self.assertIn("instructions", result)

    def test_initialize_missing_protocol_version(self):
        resp = self.client.request("initialize", {
            "capabilities": {}, "clientInfo": {}})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_initialize_unknown_scope_rejected(self):
        resp = self.client.request("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "scopes": ["superuser"]})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_initialize_non_list_scopes_rejected(self):
        resp = self.client.request("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "scopes": "read"})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_initialize_bad_capabilities_rejected(self):
        resp = self.client.request("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": "yes"})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_default_scopes_are_read_only(self):
        resp = self.client.request("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "t"}})
        self.assertNotIn("error", resp)
        denied = self.client.call(
            "memory_store", {"text": "x", "author": "t"})
        self.assertEqual(denied["error"]["code"], -32001)

    def test_ping(self):
        self.client.initialize()
        resp = self.client.request("ping")
        self.assertEqual(resp["result"], {})

    def test_notification_gets_no_response(self):
        self.client.initialize()
        self.client.notify("notifications/initialized")
        # The next line on stdout must be the ping response, proving the
        # notification produced nothing.
        resp = self.client.request("ping")
        self.assertEqual(resp["result"], {})

    def test_reinitialize_replaces_session_scopes(self):
        self.client.initialize(scopes=("read",))
        denied = self.client.call(
            "memory_store", {"text": "x", "author": "t"})
        self.assertEqual(denied["error"]["code"], -32001)
        self.client.initialize(scopes=("write",))
        ok = self.client.call(
            "memory_store", {"text": "x", "author": "t"})
        self.assertNotIn("error", ok)

    def test_clean_shutdown_exit_zero(self):
        self.client.initialize()
        self.assertEqual(self.client.close(), 0)


if __name__ == "__main__":
    unittest.main()

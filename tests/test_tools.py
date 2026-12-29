"""tools/list discovery and tools/call: happy paths, validation
errors, permission errors, unknown tools. Subprocess, stub backend."""

import unittest

from helpers import StdioClient, call_text

EXPECTED_TOOLS = {
    "memory_recall": "read",
    "memory_store": "write",
    "memory_notes": "read",
    "dispatcher_status": "read",
    "dispatcher_route": "read",
    "memory_forget": "write",
    "spark_status": "read",
    "spark_logs": "read",
    "run_eval": "admin",
    "eval_status": "read",
    "box_digest": "read",
    "review": "admin",
    "review_status": "read",
    "loading_memory": "read",
    "bus_send": "write",
    "bus_poll": "read",
    "dreaming_status": "read",
    "tts_synthesise": "admin",
    "tts_status": "read",
}


class TestTools(unittest.TestCase):
    def setUp(self):
        self.client = StdioClient("--stub-only")

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    # -- discovery ----------------------------------------------------
    def test_list_discovers_all_tools_with_schemas(self):
        self.client.initialize()
        resp = self.client.request("tools/list")
        tools = {t["name"]: t for t in resp["result"]["tools"]}
        self.assertEqual(set(tools), set(EXPECTED_TOOLS))
        for name, tool in tools.items():
            self.assertIn("description", tool)
            schema = tool["inputSchema"]
            self.assertEqual(schema["type"], "object")
            self.assertIn("properties", schema)

    def test_list_schema_matches_call_contract(self):
        self.client.initialize()
        resp = self.client.request("tools/list")
        recall = [t for t in resp["result"]["tools"]
                  if t["name"] == "memory_recall"][0]
        self.assertIn("text", recall["inputSchema"]["required"])
        self.assertIn("top_k", recall["inputSchema"]["properties"])

    # -- happy paths (stub) -------------------------------------------
    def test_recall_happy_path(self):
        self.client.initialize()
        resp = self.client.call(
            "memory_recall", {"text": "Spark services", "top_k": 1})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(len(payload["results"]), 1)

    def test_recall_defaults_top_k(self):
        self.client.initialize()
        resp = self.client.call("memory_recall", {"text": "MCP"})
        self.assertNotIn("error", resp)
        self.assertTrue(len(call_text(resp)["results"]) >= 1)

    def test_notes_happy_path(self):
        self.client.initialize()
        resp = self.client.call("memory_notes", {})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertTrue(len(payload["notes"]) >= 2)

    def test_dispatcher_status_happy_path(self):
        self.client.initialize()
        resp = self.client.call("dispatcher_status", {})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertIn("dispatcher", payload)
        self.assertIn("memory", payload)

    def test_dispatcher_route_time_question(self):
        self.client.initialize()
        resp = self.client.call(
            "dispatcher_route", {"text": "what time is it"})
        payload = call_text(resp)
        self.assertEqual(payload["route"], "fast")
        self.assertEqual(payload["action"], "time")

    def test_dispatcher_route_unknown_text_goes_full(self):
        self.client.initialize()
        resp = self.client.call(
            "dispatcher_route", {"text": "write me a novel about robots"})
        payload = call_text(resp)
        self.assertEqual(payload["route"], "full")

    # -- validation errors --------------------------------------------
    def test_missing_required_argument(self):
        self.client.initialize()
        resp = self.client.call("memory_recall", {"top_k": 5})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("text", str(resp["error"].get("data")))

    def test_wrong_argument_type(self):
        self.client.initialize()
        resp = self.client.call(
            "memory_recall", {"text": 42})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_out_of_range_argument(self):
        self.client.initialize()
        resp = self.client.call(
            "memory_recall", {"text": "x", "top_k": 99})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_empty_string_argument(self):
        self.client.initialize()
        resp = self.client.call("memory_recall", {"text": ""})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_additional_argument_rejected(self):
        self.client.initialize()
        resp = self.client.call(
            "memory_recall", {"text": "x", "surprise": True})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_arguments_must_be_object(self):
        self.client.initialize()
        resp = self.client.request("tools/call", {
            "name": "memory_recall", "arguments": ["text"]})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_missing_tool_name(self):
        self.client.initialize()
        resp = self.client.request("tools/call", {"arguments": {}})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_unknown_tool(self):
        self.client.initialize()
        resp = self.client.call("definitely_not_a_tool", {})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("definitely_not_a_tool",
                      resp["error"]["message"])

    # -- scoped permissions -------------------------------------------
    def test_read_client_blocked_from_write_tool(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "memory_store", {"text": "x", "author": "t"})
        self.assertEqual(resp["error"]["code"], -32001)
        self.assertIn("write", resp["error"]["message"])

    def test_read_client_may_call_read_tools(self):
        self.client.initialize(scopes=("read",))
        for name in ("memory_recall", "memory_notes",
                     "dispatcher_status", "dispatcher_route",
                     "spark_status", "spark_logs"):
            if name in ("memory_recall", "dispatcher_route"):
                args = {"text": "what time is it"}
            elif name == "spark_logs":
                args = {"service": "memory"}
            else:
                args = {}
            resp = self.client.call(name, args)
            self.assertNotIn("error", resp, name)

    def test_write_client_may_store(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call(
            "memory_store", {"text": "hello", "author": "tester"})
        self.assertNotIn("error", resp)
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertIn("id", payload)

    def test_admin_client_may_store(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call(
            "memory_store", {"text": "hello", "author": "tester"})
        self.assertNotIn("error", resp)

    def test_write_client_may_store(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call(
            "memory_store", {"text": "hello", "author": "tester"})
        self.assertNotIn("error", resp)

    def test_store_then_recall_finds_it(self):
        self.client.initialize(scopes=("read", "write"))
        self.client.call("memory_store", {
            "text": "quokka facts for recall", "author": "tester"})
        resp = self.client.call(
            "memory_recall", {"text": "quokka facts", "top_k": 5})
        texts = [r["text"] for r in call_text(resp)["results"]]
        self.assertIn("quokka facts for recall", texts)


class TestForgetAndStatus(unittest.TestCase):
    """memory_forget (write) and spark_status (read) against the stub."""

    def setUp(self):
        self.client = StdioClient("--stub-only")

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    def test_forget_existing_seeded_note(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call("memory_forget", {"id": 1})
        payload = call_text(resp)
        self.assertEqual(payload, {"backend": "stub", "id": 1,
                                   "deleted": True})
        notes = call_text(self.client.call("memory_notes", {}))
        self.assertEqual(len(notes["notes"]), 1)
        self.assertEqual(notes["notes"][0]["title"], "MCP scopes")

    def test_forget_missing_id_is_not_an_error(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call("memory_forget", {"id": 99})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["id"], 99)
        self.assertFalse(payload["deleted"])
        self.assertIn("99", payload["note"])

    def test_forget_twice_second_is_false(self):
        self.client.initialize(scopes=("read", "write"))
        stored = call_text(self.client.call(
            "memory_store", {"text": "twice forget me",
                             "author": "tester"}))
        first = call_text(self.client.call(
            "memory_forget", {"id": stored["id"]}))
        self.assertTrue(first["deleted"])
        second = call_text(self.client.call(
            "memory_forget", {"id": stored["id"]}))
        self.assertFalse(second["deleted"])
        self.assertIn(str(stored["id"]), second["note"])

    def test_store_then_forget_then_recall_gone(self):
        self.client.initialize(scopes=("read", "write"))
        stored = call_text(self.client.call(
            "memory_store", {"text": "quokka forget check",
                             "author": "tester"}))
        self.client.call("memory_forget", {"id": stored["id"]})
        resp = self.client.call(
            "memory_recall", {"text": "quokka", "top_k": 5})
        texts = [r["text"] for r in call_text(resp)["results"]]
        self.assertNotIn("quokka forget check", texts)

    def test_forget_invalid_id_zero(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call("memory_forget", {"id": 0})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("0 is less than minimum 1",
                      str(resp["error"].get("data")))

    def test_forget_invalid_id_string(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call("memory_forget", {"id": "3"})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_forget_missing_id_argument(self):
        self.client.initialize(scopes=("read", "write"))
        resp = self.client.call("memory_forget", {})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("id", str(resp["error"].get("data")))

    def test_read_client_blocked_from_forget(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("memory_forget", {"id": 1})
        self.assertEqual(resp["error"]["code"], -32001)
        self.assertIn("write", resp["error"]["message"])

    def test_write_only_client_blocked_from_status(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("spark_status", {})
        self.assertEqual(resp["error"]["code"], -32001)
        self.assertIn("read", resp["error"]["message"])

    def test_scope_checked_before_validation_for_forget(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("memory_forget", {"id": 0})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_admin_client_may_forget(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call("memory_forget", {"id": 2})
        self.assertNotIn("error", resp)
        self.assertTrue(call_text(resp)["deleted"])

    def test_spark_status_shape_all_services_ok(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_status", {})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(set(payload["services"]),
                         {"dispatcher", "memory", "tts", "gateway",
                          "three_tier", "resource_manager"})
        for name, svc in payload["services"].items():
            self.assertTrue(svc["ok"], name)
            self.assertTrue(svc["reachable"], name)
        rm = payload["services"]["resource_manager"]
        self.assertEqual(rm["leases"], 0)
        self.assertEqual(rm["queue"], 0)
        self.assertEqual(set(payload["gpu"]),
                         {"temperature_c", "memory_used_mib",
                          "memory_total_mib"})
        self.assertIsNone(payload["gpu"]["memory_used_mib"])
        self.assertEqual(set(payload["disk"]),
                         {"path", "total_gb", "free_gb"})
        self.assertEqual(set(payload["ram"]),
                         {"total_mb", "available_mb", "free_mb"})
        self.assertEqual(len(payload["load"]), 3)
        self.assertIsInstance(payload["uptime_seconds"], int)

    def test_spark_status_rejects_extra_argument(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_status", {"verbose": True})
        self.assertEqual(resp["error"]["code"], -32602)


class TestLogsAndEval(unittest.TestCase):
    """spark_logs (read), run_eval (admin) and eval_status (read)
    against the stub. run_eval validates the project against the
    real Spark tree, so these tests need the Raw MCP project's own
    eval/run_eval.py to exist (it does, on the box)."""

    PROJECT = "agentic-projects/project-02-raw-mcp-tool-server"

    def setUp(self):
        self.client = StdioClient("--stub-only")

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    # -- spark_logs ---------------------------------------------------
    def test_logs_dispatcher_stub_lines(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_logs", {"service": "dispatcher"})
        payload = call_text(resp)
        self.assertEqual(payload, {
            "backend": "stub", "service": "dispatcher",
            "unit": "tier1-dispatcher",
            "lines": ["2026-12-03T00:00:00Z stub: tier1-dispatcher "
                      "started",
                      "2026-12-03T00:00:01Z stub: tier1-dispatcher "
                      "serving requests"]})

    def test_logs_lines_limit_one(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_logs",
                                {"service": "memory", "lines": 1})
        payload = call_text(resp)
        self.assertEqual(payload["unit"], "memory-service")
        self.assertEqual(len(payload["lines"]), 1)

    def test_logs_invalid_service(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_logs", {"service": "kernel"})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("must be one of",
                      str(resp["error"].get("data")))

    def test_logs_lines_zero(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_logs",
                                {"service": "tts", "lines": 0})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("0 is less than minimum 1",
                      str(resp["error"].get("data")))

    def test_logs_lines_over_max(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_logs",
                                {"service": "tts", "lines": 201})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("201 is greater than maximum 200",
                      str(resp["error"].get("data")))

    def test_logs_missing_service(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("spark_logs", {})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("service", str(resp["error"].get("data")))

    # -- run_eval + eval_status ---------------------------------------
    def test_run_eval_starts_stub_job(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call("run_eval", {"project": self.PROJECT,
                                             "split": "dev"})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["job_id"], "stub-eval-1")
        self.assertEqual(payload["state"], "queued")
        self.assertEqual(payload["project"], self.PROJECT)
        self.assertEqual(payload["split"], "dev")
        self.assertTrue(payload["results_path"].endswith("eval/runs"))
        self.assertTrue(payload["log_path"].endswith("stub-eval-1.log"))

    def test_run_eval_then_status_done(self):
        self.client.initialize(scopes=("admin",))
        started = call_text(self.client.call(
            "run_eval", {"project": self.PROJECT, "split": "holdout"}))
        summary = call_text(self.client.call(
            "eval_status", {"job_id": started["job_id"]}))
        self.assertEqual(summary["backend"], "stub")
        self.assertEqual(summary["state"], "done")
        self.assertEqual((summary["passed"], summary["total"]), (1, 1))
        self.assertEqual(summary["split"], "holdout")
        self.assertTrue(summary["results_path"].endswith(
            "results-stub.json"))
        self.assertIsNone(summary["note"])

    def test_eval_status_unknown_job_is_error(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("eval_status",
                                {"job_id": "eval-no-such-job"})
        self.assertEqual(resp["error"]["code"], -32002)
        self.assertIn("unknown job_id",
                      resp["error"]["message"])

    def test_run_eval_invalid_project(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call(
            "run_eval", {"project": "agentic-projects/nope",
                         "split": "dev"})
        self.assertEqual(resp["error"]["code"], -32002)
        self.assertIn("has no eval/run_eval.py",
                      resp["error"]["message"])

    def test_run_eval_invalid_split(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call(
            "run_eval", {"project": self.PROJECT, "split": "all"})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("must be one of",
                      str(resp["error"].get("data")))

    def test_run_eval_read_session_denied(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "run_eval", {"project": self.PROJECT, "split": "dev"})
        self.assertEqual(resp["error"]["code"], -32001)
        self.assertIn("admin", resp["error"]["message"])

    def test_eval_status_write_only_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("eval_status", {"job_id": "stub-eval-1"})
        self.assertEqual(resp["error"]["code"], -32001)
        self.assertIn("read", resp["error"]["message"])

    def test_scope_checked_before_validation_for_run_eval(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "run_eval", {"project": self.PROJECT, "split": "bogus"})
        self.assertEqual(resp["error"]["code"], -32001)


class TestBoxDigest(unittest.TestCase):
    """box_digest (read) against the stub fixtures."""

    def setUp(self):
        self.client = StdioClient("--stub-only")

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    def test_digest_since_includes_all(self):
        self.client.initialize(scopes=("read",))
        payload = call_text(self.client.call(
            "box_digest", {"since": "2026-12-02T00:00:00Z"}))
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["since"], "2026-12-02T00:00:00Z")
        self.assertEqual(payload["commits"]["total"], 2)
        self.assertEqual(payload["evals"]["total"], 1)
        self.assertEqual(payload["memory"]["total"], 2)
        self.assertEqual(payload["dreaming"]["total"], 2)
        for section in ("commits", "evals", "memory", "dreaming"):
            self.assertFalse(payload[section]["truncated"])

    def test_digest_default_since_is_24h(self):
        self.client.initialize(scopes=("read",))
        payload = call_text(self.client.call("box_digest", {}))
        # Stub now is 2026-12-03T13:00:00Z, so the default covers
        # only the 3 Dec fixtures, not the 2 Dec 12:00 ones.
        self.assertEqual(payload["since"], "2026-12-02T13:00:00Z")
        self.assertEqual(payload["commits"]["total"], 1)
        self.assertEqual(payload["memory"]["total"], 1)
        self.assertEqual(payload["dreaming"]["total"], 1)

    def test_digest_future_since_is_empty(self):
        self.client.initialize(scopes=("read",))
        payload = call_text(self.client.call(
            "box_digest", {"since": "2026-12-04T00:00:00Z"}))
        for section in ("commits", "evals", "memory", "dreaming"):
            self.assertEqual(payload[section]["total"], 0)
            self.assertEqual(payload[section]["items"], [])
            self.assertFalse(payload[section]["truncated"])

    def test_digest_limit_one_truncates(self):
        self.client.initialize(scopes=("read",))
        payload = call_text(self.client.call(
            "box_digest", {"since": "2026-12-02T00:00:00Z",
                           "limit": 1}))
        self.assertTrue(payload["commits"]["truncated"])
        self.assertEqual(len(payload["commits"]["items"]), 1)
        self.assertFalse(payload["evals"]["truncated"])
        self.assertTrue(payload["memory"]["truncated"])
        self.assertTrue(payload["dreaming"]["truncated"])

    def test_digest_bad_timestamp_is_32602(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "box_digest", {"since": "not-a-timestamp"})
        self.assertEqual(resp["error"]["code"], -32602)
        self.assertIn("not a valid ISO 8601 timestamp",
                      str(resp["error"].get("data")))

    def test_digest_impossible_date_is_32602(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "box_digest", {"since": "2026-13-01T00:00:00Z"})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_digest_limit_zero_is_32602(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "box_digest", {"since": "2026-12-02T00:00:00Z", "limit": 0})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_digest_limit_over_max_is_32602(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "box_digest", {"since": "2026-12-02T00:00:00Z", "limit": 51})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_digest_write_only_session_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call(
            "box_digest", {"since": "2026-12-02T00:00:00Z"})
        self.assertEqual(resp["error"]["code"], -32001)
        self.assertIn("read", resp["error"]["message"])

    def test_digest_scope_checked_before_validation(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call(
            "box_digest", {"since": "not-a-timestamp"})
        self.assertEqual(resp["error"]["code"], -32001)


class TestBatch4Tools(unittest.TestCase):
    """Batch-4 tools over the wire, stub backend. The review happy
    path needs a real Spark-home path, so it is covered by the
    frozen eval (which runs on the Spark) and by test_backends; here
    the wire tests prove the missing-path failure and the scope
    denials, which are host-independent."""

    def setUp(self):
        self.client = StdioClient("--stub-only")

    def tearDown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001 - server may already be gone
            pass

    def test_loading_memory_happy_path(self):
        self.client.initialize()
        resp = self.client.call("loading_memory", {})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["counts"], {"records": 2, "notes": 2})
        self.assertEqual(len(payload["records"]), 2)

    def test_loading_memory_limit_zero_is_32602(self):
        self.client.initialize()
        resp = self.client.call("loading_memory", {"limit": 0})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_loading_memory_write_only_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("loading_memory", {})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_dreaming_status_happy_path(self):
        self.client.initialize()
        resp = self.client.call("dreaming_status", {})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["latest"]["run_id"], "dream-2026-12-03")
        self.assertEqual(payload["total"], 2)

    def test_dreaming_status_write_only_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("dreaming_status", {})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_bus_poll_happy_path(self):
        self.client.initialize()
        resp = self.client.call("bus_poll", {})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["total"], 2)
        self.assertEqual(payload["messages"][0]["id"],
                         "msg-20261203-002")

    def test_bus_poll_write_only_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("bus_poll", {})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_bus_send_happy_path(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("bus_send", {
            "to": "coordinator", "task": "Check the bus",
            "body": "Is the bus live?"})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["id"], "msg-20261203-001")
        self.assertTrue(payload["signed"])

    def test_bus_send_read_only_denied(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("bus_send", {
            "to": "coordinator", "task": "Check the bus",
            "body": "Is the bus live?"})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_bus_send_invalid_recipient_is_32602(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call("bus_send", {
            "to": "agent-b", "task": "Hi", "body": "hello"})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_review_missing_path_is_tool_failure(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call("review", {
            "path": "docs/no-such-file.md", "type": "post"})
        self.assertEqual(resp["error"]["code"], -32002)
        self.assertIn("must be a file", resp["error"]["message"])

    def test_review_read_session_denied(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call("review", {
            "path": "docs/note.md", "type": "post"})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_review_status_unknown_job_is_error(self):
        self.client.initialize()
        resp = self.client.call(
            "review_status", {"job_id": "review-no-such-job"})
        self.assertEqual(resp["error"]["code"], -32002)

    def test_review_status_write_only_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call(
            "review_status", {"job_id": "stub-review-1"})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_tts_start_then_status_done(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call(
            "tts_synthesise", {"text": "Hello there"})
        payload = call_text(resp)
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["job_id"], "stub-tts-1")
        self.assertEqual(payload["state"], "queued")
        resp = self.client.call(
            "tts_status", {"job_id": "stub-tts-1"})
        done = call_text(resp)
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["audio_seconds"], 1.5)
        self.assertEqual(done["sample_rate"], 24000)

    def test_tts_invalid_speaker_is_32602(self):
        self.client.initialize(scopes=("admin",))
        resp = self.client.call(
            "tts_synthesise", {"text": "Hello", "speaker": "Kavya"})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_tts_read_session_denied(self):
        self.client.initialize(scopes=("read",))
        resp = self.client.call(
            "tts_synthesise", {"text": "Hello there"})
        self.assertEqual(resp["error"]["code"], -32001)

    def test_tts_status_unknown_job_is_error(self):
        self.client.initialize()
        resp = self.client.call(
            "tts_status", {"job_id": "tts-no-such-job"})
        self.assertEqual(resp["error"]["code"], -32002)

    def test_tts_status_write_only_denied(self):
        self.client.initialize(scopes=("write",))
        resp = self.client.call(
            "tts_status", {"job_id": "stub-tts-1"})
        self.assertEqual(resp["error"]["code"], -32001)


class TestScopeRuleUnit(unittest.TestCase):
    """Server level: an admin session may call a write-scoped tool
    (admin implies read + write); unknown scopes rejected at
    registration."""

    def test_admin_session_may_call_write_tool(self):
        import json

        from rawmcp.backend import StubBackend
        from rawmcp.server import McpServer
        from rawmcp.tools import Tool, ToolRegistry, build_registry

        backend = StubBackend()
        server = McpServer(backend=backend,
                           registry=build_registry(backend))
        server.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18",
                       "capabilities": {}, "scopes": ["admin"]}}))
        resp = json.loads(server.handle_line(json.dumps({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "memory_store",
                       "arguments": {"text": "x", "author": "t"}}})))
        self.assertNotIn("error", resp)

    def test_register_rejects_unknown_scope(self):
        from rawmcp.tools import Tool, ToolRegistry

        with self.assertRaises(ValueError):
            ToolRegistry().register(Tool(
                name="t", description="d", scope="superuser",
                input_schema={"type": "object", "properties": {}},
                handler=lambda args, b: {}))

    def test_register_rejects_duplicate_name(self):
        from rawmcp.tools import Tool, ToolRegistry

        registry = ToolRegistry()
        tool = Tool(name="t", description="d", scope="read",
                    input_schema={"type": "object", "properties": {}},
                    handler=lambda args, b: {})
        registry.register(tool)
        with self.assertRaises(ValueError):
            registry.register(tool)


if __name__ == "__main__":
    unittest.main()

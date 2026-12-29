"""Backend-level tests for memory_forget and spark_status.

Covers what the wire tests cannot: the live delete against a scratch
SQLite store (never the real memory.db), the live status probe against
dead ports (down-service handling) and against a fake HTTP server
(health shapes per service, including the TTS {"status": "ok"} form
and the resource-manager /status lease and queue counts).
"""

import json
import os
import sqlite3
import subprocess
import tempfile
import threading
import unittest
import unittest.mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from rawmcp.backend import (
    LiveBackend,
    StubBackend,
    _parse_gpu_number,
)

DEAD = "http://127.0.0.1:9"


def _dead_backend(**overrides):
    kwargs = {
        "memory_url": DEAD,
        "dispatcher_url": DEAD,
        "tts_url": DEAD,
        "gateway_url": DEAD,
        "three_tier_url": DEAD,
        "resource_manager_url": DEAD,
    }
    kwargs.update(overrides)
    return LiveBackend(**kwargs)


class TestStubForget(unittest.TestCase):
    def test_forget_seeded_note(self):
        stub = StubBackend()
        self.assertEqual(stub.memory_forget(1),
                         {"backend": "stub", "id": 1, "deleted": True})
        self.assertEqual(len(stub._notes), 1)

    def test_forget_missing(self):
        stub = StubBackend()
        result = stub.memory_forget(99)
        self.assertEqual(result["deleted"], False)
        self.assertEqual(result["note"], "no record with id 99")
        self.assertEqual(len(stub._notes), 2)

    def test_forget_stored_then_recall_gone(self):
        stub = StubBackend()
        rid = stub.memory_store("quokka forget check", "tester")["id"]
        self.assertTrue(stub.memory_forget(rid)["deleted"])
        texts = [r["text"] for r in
                 stub.memory_recall("quokka", top_k=5)["results"]]
        self.assertNotIn("quokka forget check", texts)


class TestStubStatus(unittest.TestCase):
    def test_stub_status_shape(self):
        payload = StubBackend().spark_status()
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(set(payload["services"]),
                         {"dispatcher", "memory", "tts", "gateway",
                          "three_tier", "resource_manager"})
        for svc in payload["services"].values():
            self.assertTrue(svc["ok"])
            self.assertTrue(svc["reachable"])
        self.assertEqual(payload["services"]["resource_manager"]["leases"], 0)
        self.assertEqual(payload["services"]["resource_manager"]["queue"], 0)
        self.assertEqual(payload["gpu"]["temperature_c"], 49)
        self.assertIsNone(payload["gpu"]["memory_used_mib"])
        self.assertEqual(payload["disk"]["path"], "/")
        self.assertEqual(len(payload["load"]), 3)
        self.assertIsInstance(payload["uptime_seconds"], int)


class TestLiveStatusDeadPorts(unittest.TestCase):
    """Down-service handling: every probe fails, the call still
    succeeds with live host data and backend live."""

    def test_all_services_down(self):
        payload = _dead_backend().spark_status()
        self.assertEqual(payload["backend"], "live")
        self.assertEqual(set(payload["services"]),
                         {"dispatcher", "memory", "tts", "gateway",
                          "three_tier", "resource_manager"})
        for name, svc in payload["services"].items():
            self.assertFalse(svc["ok"], name)
            self.assertFalse(svc["reachable"], name)
        rm = payload["services"]["resource_manager"]
        self.assertIsNone(rm["leases"])
        self.assertIsNone(rm["queue"])
        # Host readings are still live local data, not stub data.
        self.assertIsNotNone(payload["disk"]["total_gb"])
        self.assertIsNotNone(payload["ram"]["total_mb"])
        self.assertEqual(len(payload["load"]), 3)
        self.assertIsInstance(payload["uptime_seconds"], int)

    def test_stub_only_ignores_dead_ports(self):
        payload = _dead_backend(stub_only=True).spark_status()
        self.assertEqual(payload["backend"], "stub")
        self.assertTrue(payload["services"]["dispatcher"]["ok"])


class _FakeServicesHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/tts/health":
            self._send({"status": "ok", "model": "indic-speak"})
        elif self.path == "/rm/status":
            self._send({"service": "spark-resource-manager",
                        "leases": [{"id": "a"}, {"id": "b"}],
                        "queue": [{"id": "q1"}]})
        elif self.path.endswith("/health"):
            self._send({"ok": True})
        else:
            self.send_response(404)
            self.end_headers()


class TestLiveStatusFakeServer(unittest.TestCase):
    """Health shapes per service: {"ok": true} and the TTS
    {"status": "ok"} form both count as ok; /status yields counts."""

    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0),
                                         _FakeServicesHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever,
                                      daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def test_all_services_ok_with_counts(self):
        base = f"http://127.0.0.1:{self.port}"
        backend = LiveBackend(
            memory_url=base, dispatcher_url=base,
            tts_url=base + "/tts", gateway_url=base,
            three_tier_url=base, resource_manager_url=base + "/rm")
        payload = backend.spark_status()
        self.assertEqual(payload["backend"], "live")
        for name, svc in payload["services"].items():
            self.assertTrue(svc["ok"], name)
            self.assertTrue(svc["reachable"], name)
        rm = payload["services"]["resource_manager"]
        self.assertEqual(rm["leases"], 2)
        self.assertEqual(rm["queue"], 1)

    def test_mixed_up_and_down(self):
        base = f"http://127.0.0.1:{self.port}"
        backend = LiveBackend(
            memory_url=base, dispatcher_url=DEAD,
            tts_url=base + "/tts", gateway_url=DEAD,
            three_tier_url=base, resource_manager_url=base + "/rm")
        payload = backend.spark_status()
        self.assertTrue(payload["services"]["memory"]["ok"])
        self.assertTrue(payload["services"]["tts"]["ok"])
        self.assertFalse(payload["services"]["dispatcher"]["ok"])
        self.assertFalse(payload["services"]["dispatcher"]["reachable"])
        self.assertFalse(payload["services"]["gateway"]["ok"])
        self.assertEqual(payload["services"]["resource_manager"]["leases"], 2)


class TestLiveForgetScratchDb(unittest.TestCase):
    """memory_forget against a scratch SQLite store, never the real
    memory.db. Verifies the three-table delete and the no-fallback
    rule (a live failure raises instead of reporting stub data)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "memory.db")
        db = sqlite3.connect(self.db_path)
        db.execute("CREATE TABLE records(id INTEGER PRIMARY KEY, "
                   "type TEXT, title TEXT, text TEXT, path TEXT, "
                   "date TEXT)")
        db.execute("CREATE TABLE embeddings"
                   "(record_id INTEGER PRIMARY KEY, vector TEXT)")
        db.execute("CREATE VIRTUAL TABLE fts USING fts5"
                   "(title, text, content='records', content_rowid='id')")
        db.execute("INSERT INTO records VALUES (7, 'note', 't', 'x', "
                   "NULL, '2026-12-03')")
        db.execute("INSERT INTO embeddings VALUES (7, '[0.1]')")
        db.execute("INSERT INTO fts (rowid, title, text) "
                   "VALUES (7, 't', 'x')")
        db.commit()
        db.close()
        self._old_env = os.environ.get("MEMORY_DB")
        os.environ["MEMORY_DB"] = self.db_path

    def tearDown(self):
        if self._old_env is None:
            os.environ.pop("MEMORY_DB", None)
        else:
            os.environ["MEMORY_DB"] = self._old_env
        self.tmp.cleanup()

    def _counts(self, record_id):
        db = sqlite3.connect(self.db_path)
        try:
            return (
                db.execute("SELECT COUNT(*) FROM records WHERE id=?",
                           (record_id,)).fetchone()[0],
                db.execute("SELECT COUNT(*) FROM embeddings "
                           "WHERE record_id=?", (record_id,)).fetchone()[0],
                db.execute("SELECT COUNT(*) FROM fts WHERE rowid=?",
                           (record_id,)).fetchone()[0],
            )
        finally:
            db.close()

    def test_forget_existing_deletes_all_three_tables(self):
        self.assertEqual(self._counts(7), (1, 1, 1))
        result = LiveBackend().memory_forget(7)
        self.assertEqual(result, {"backend": "live", "id": 7,
                                  "deleted": True})
        self.assertEqual(self._counts(7), (0, 0, 0))

    def test_forget_missing_is_false_not_error(self):
        result = LiveBackend().memory_forget(12345)
        self.assertEqual(result["deleted"], False)
        self.assertEqual(result["note"], "no record with id 12345")

    def test_forget_missing_store_raises_not_stub(self):
        os.environ["MEMORY_DB"] = str(Path(self.tmp.name) / "nope.db")
        with self.assertRaises(RuntimeError):
            LiveBackend().memory_forget(7)

    def test_forget_stub_only_uses_stub(self):
        result = LiveBackend(stub_only=True).memory_forget(1)
        self.assertEqual(result, {"backend": "stub", "id": 1,
                                  "deleted": True})


class TestGpuParsing(unittest.TestCase):
    def test_parse_gpu_number(self):
        self.assertEqual(_parse_gpu_number("47"), 47)
        self.assertEqual(_parse_gpu_number("47.0"), 47)
        self.assertIsNone(_parse_gpu_number("[N/A]"))
        self.assertIsNone(_parse_gpu_number("N/A"))
        self.assertIsNone(_parse_gpu_number(""))
        self.assertIsNone(_parse_gpu_number("hot"))


class TestStubLogs(unittest.TestCase):
    def test_stub_logs_shape_for_every_service(self):
        stub = StubBackend()
        for service, unit in (("dispatcher", "tier1-dispatcher"),
                              ("memory", "memory-service"),
                              ("tts", "tts"),
                              ("gateway", "p9-gateway"),
                              ("three_tier", "p4-memory"),
                              ("resource_manager", "resource-manager"),
                              ("bus_guard", "sanitize-bus-guard")):
            payload = stub.spark_logs(service)
            self.assertEqual(payload["backend"], "stub")
            self.assertEqual(payload["service"], service)
            self.assertEqual(payload["unit"], unit)
            self.assertEqual(len(payload["lines"]), 2)
            self.assertIn(unit, payload["lines"][0])

    def test_stub_logs_lines_limit(self):
        stub = StubBackend()
        self.assertEqual(len(stub.spark_logs("memory", lines=1)["lines"]),
                         1)
        self.assertEqual(len(stub.spark_logs("memory", lines=200)["lines"]),
                         2)

    def test_stub_logs_unknown_service_raises(self):
        with self.assertRaises(ValueError):
            StubBackend().spark_logs("kernel")


class TestStubEvalJobs(unittest.TestCase):
    """Stub run_eval validates the project against a scratch Spark
    home (the real Spark home on the box, a temp dir here)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        spark_home = Path(self.tmp.name) / "spark"
        proj = (spark_home / "agentic-projects"
                / "project-02-raw-mcp-tool-server" / "eval")
        proj.mkdir(parents=True)
        (proj / "run_eval.py").write_text("x")
        self._old_env = dict(os.environ)
        os.environ["MCP_SPARK_HOME"] = str(spark_home)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._old_env)
        self.tmp.cleanup()

    def test_run_eval_returns_fake_started_job(self):
        stub = StubBackend()
        payload = stub.run_eval(
            "agentic-projects/project-02-raw-mcp-tool-server", "dev")
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["job_id"], "stub-eval-1")
        self.assertEqual(payload["state"], "queued")
        self.assertEqual(payload["project"],
                         "agentic-projects/project-02-raw-mcp-tool-server")
        self.assertEqual(payload["split"], "dev")
        self.assertTrue(payload["results_path"].endswith("eval/runs"))
        self.assertTrue(payload["log_path"].endswith("stub-eval-1.log"))

    def test_run_eval_then_status_is_done(self):
        stub = StubBackend()
        started = stub.run_eval(
            "agentic-projects/project-02-raw-mcp-tool-server", "holdout")
        summary = stub.eval_status(started["job_id"])
        self.assertEqual(summary["backend"], "stub")
        self.assertEqual(summary["state"], "done")
        self.assertEqual((summary["passed"], summary["total"]), (1, 1))
        self.assertEqual(summary["split"], "holdout")
        self.assertTrue(summary["results_path"].endswith(
            "results-stub.json"))
        self.assertIsNone(summary["note"])

    def test_run_eval_job_ids_increment(self):
        stub = StubBackend()
        first = stub.run_eval(
            "agentic-projects/project-02-raw-mcp-tool-server", "dev")
        second = stub.run_eval(
            "agentic-projects/project-02-raw-mcp-tool-server", "dev")
        self.assertEqual((first["job_id"], second["job_id"]),
                         ("stub-eval-1", "stub-eval-2"))

    def test_run_eval_invalid_project_raises(self):
        with self.assertRaises(ValueError):
            StubBackend().run_eval("agentic-projects/nope", "dev")
        with self.assertRaises(ValueError):
            StubBackend().run_eval("etc/passwd", "dev")

    def test_eval_status_unknown_raises(self):
        with self.assertRaises(RuntimeError):
            StubBackend().eval_status("stub-eval-99")


class _FakeJournalctl:
    """Stand-in for subprocess.run capturing the journalctl argv."""

    def __init__(self, stdout="", returncode=0, stderr=""):
        self.stdout = stdout
        self.returncode = returncode
        self.stderr = stderr
        self.seen_argv = None
        self.seen_timeout = None

    def __call__(self, argv, **kwargs):
        self.seen_argv = list(argv)
        self.seen_timeout = kwargs.get("timeout")
        return subprocess.CompletedProcess(argv, self.returncode,
                                           self.stdout, self.stderr)


class TestLiveEvalJobs(unittest.TestCase):
    """LiveBackend run_eval/eval_status against a scratch Spark home
    and jobs dir, with a fake `rm` that execs the command. The eval
    under test is a tiny script that writes a 3/3 results file."""

    FAKE_RM = ("#!/bin/sh\n"
               "while [ \"$1\" != \"--\" ]; do shift; done\n"
               "shift\nexec \"$@\"\n")
    FAKE_RUN_EVAL = (
        "import json\n"
        "from datetime import datetime, timezone\n"
        "from pathlib import Path\n"
        "stamp = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H%M%SZ')\n"
        "(Path(__file__).parent / 'runs' / ('results-%s.json' % stamp))"
        ".write_text(json.dumps({'passed': 3, 'total': 3}))\n")

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        spark_home = root / "spark"
        proj = spark_home / "agentic-projects" / "proj-x" / "eval"
        (proj / "runs").mkdir(parents=True)
        (proj / "run_eval.py").write_text(self.FAKE_RUN_EVAL)
        fake_rm = root / "fake-rm"
        fake_rm.write_text(self.FAKE_RM)
        fake_rm.chmod(0o755)
        self._old_env = dict(os.environ)
        os.environ["MCP_SPARK_HOME"] = str(spark_home)
        os.environ["MCP_JOBS_DIR"] = str(root / "jobs")
        os.environ["MCP_RM_CLI"] = str(fake_rm)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._old_env)
        self.tmp.cleanup()

    def test_run_eval_then_status_done(self):
        import time
        backend = LiveBackend()
        started = backend.run_eval("agentic-projects/proj-x", "dev")
        self.assertEqual(started["backend"], "live")
        self.assertEqual(started["state"], "queued")
        self.assertTrue(started["job_id"].startswith("eval-"))
        deadline = time.time() + 15
        summary = None
        while time.time() < deadline:
            summary = backend.eval_status(started["job_id"])
            if summary["state"] in ("done", "failed"):
                break
            time.sleep(0.2)
        self.assertEqual(summary["state"], "done")
        self.assertEqual((summary["passed"], summary["total"]), (3, 3))
        self.assertTrue(summary["results_path"].endswith(".json"))
        self.assertIsNone(summary["note"])

    def test_eval_status_unknown_raises(self):
        with self.assertRaises(ValueError):
            LiveBackend().eval_status("eval-no-such-job")

    def test_run_eval_invalid_project_raises(self):
        with self.assertRaises(ValueError):
            LiveBackend().run_eval("agentic-projects/nope", "dev")

    def test_run_eval_stub_only_uses_stub(self):
        backend = LiveBackend(stub_only=True)
        started = backend.run_eval("agentic-projects/proj-x", "dev")
        self.assertEqual(started["backend"], "stub")
        self.assertEqual(started["job_id"], "stub-eval-1")


class TestLiveLogsFakeJournalctl(unittest.TestCase):
    def test_live_logs_calls_journalctl_with_unit_and_lines(self):
        fake = _FakeJournalctl("line one\nline two\n")
        backend = LiveBackend()
        with unittest.mock.patch("subprocess.run", fake):
            payload = backend.spark_logs("dispatcher", lines=2)
        self.assertEqual(payload["backend"], "live")
        self.assertEqual(payload["service"], "dispatcher")
        self.assertEqual(payload["unit"], "tier1-dispatcher")
        self.assertEqual(payload["lines"], ["line one", "line two"])
        self.assertEqual(fake.seen_argv,
                         ["journalctl", "--user", "-u", "tier1-dispatcher",
                          "-n", "2", "--no-pager"])
        self.assertEqual(fake.seen_timeout, 15)

    def test_live_logs_default_lines_50(self):
        fake = _FakeJournalctl("")
        backend = LiveBackend()
        with unittest.mock.patch("subprocess.run", fake):
            payload = backend.spark_logs("bus_guard")
        self.assertEqual(payload["unit"], "sanitize-bus-guard")
        self.assertEqual(payload["lines"], [])
        self.assertIn("-n", fake.seen_argv)
        self.assertEqual(fake.seen_argv[fake.seen_argv.index("-n") + 1],
                         "50")

    def test_live_logs_journalctl_failure_raises_not_stub(self):
        fake = _FakeJournalctl("", returncode=1, stderr="no journal")
        backend = LiveBackend()
        with unittest.mock.patch("subprocess.run", fake):
            with self.assertRaises(RuntimeError):
                backend.spark_logs("memory")

    def test_live_logs_timeout_raises(self):
        def _raise(argv, **kwargs):
            raise subprocess.TimeoutExpired(argv, timeout=15)
        backend = LiveBackend()
        with unittest.mock.patch("subprocess.run", _raise):
            with self.assertRaises(RuntimeError):
                backend.spark_logs("tts")

    def test_live_logs_stub_only_uses_stub(self):
        payload = LiveBackend(stub_only=True).spark_logs("memory")
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["unit"], "memory-service")


class TestStubDigest(unittest.TestCase):
    def test_all_fixtures(self):
        payload = StubBackend().box_digest(
            since="2026-12-02T00:00:00Z")
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["since"], "2026-12-02T00:00:00Z")
        self.assertEqual(payload["generated_at"],
                         "2026-12-03T13:00:00Z")
        self.assertEqual(payload["commits"]["total"], 2)
        self.assertEqual(payload["evals"]["total"], 1)
        self.assertEqual(payload["memory"]["total"], 2)
        self.assertEqual(payload["dreaming"]["total"], 2)
        self.assertEqual(payload["evals"]["items"][0]["passed"], 90)
        self.assertTrue(payload["dreaming"]["items"][0]["completed"])

    def test_default_since_is_stub_24h(self):
        payload = StubBackend().box_digest()
        self.assertEqual(payload["since"], "2026-12-02T13:00:00Z")
        self.assertEqual(payload["commits"]["total"], 1)

    def test_bad_since_raises_validation_error(self):
        from rawmcp.validate import ValidationError
        with self.assertRaises(ValidationError):
            StubBackend().box_digest(since="yesterday")

    def test_live_bad_since_raises_validation_error(self):
        from rawmcp.validate import ValidationError
        backend = LiveBackend(stub_only=True)
        with self.assertRaises(ValidationError):
            backend.box_digest(since="2026-13-01T00:00:00Z")


class TestLiveDigestScratchHome(unittest.TestCase):
    """Live digest against a scratch Spark home: a scratch git repo,
    a scratch eval results file, a scratch memory store, and a
    scratch dreaming log. Never the real sources."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "spark"
        self.home.mkdir()
        env = dict(os.environ)
        subprocess.run(["git", "-C", str(self.home), "init", "-q"],
                       check=True, env=env)
        subprocess.run(["git", "-C", str(self.home), "config",
                        "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(self.home), "config",
                        "user.name", "Test"], check=True)
        (self.home / "note.txt").write_text("hello\n")
        subprocess.run(["git", "-C", str(self.home), "add", "note.txt"],
                       check=True)
        commit_env = dict(env, GIT_AUTHOR_DATE="2026-12-03T09:00:00Z",
                          GIT_COMMITTER_DATE="2026-12-03T09:00:00Z")
        subprocess.run(["git", "-C", str(self.home), "commit", "-q",
                        "-m", "scratch commit"], check=True,
                       env=commit_env)
        runs = (self.home / "agentic-projects" / "proj-a"
                / "eval" / "runs")
        runs.mkdir(parents=True)
        results = runs / "results-2026-12-03T090000Z.json"
        results.write_text(json.dumps(
            {"split": "dev", "passed": 3, "total": 3, "verdict": "GO"}))
        os.utime(results, (1796288400, 1796288400))
        self.db_path = self.home / "memory.db"
        db = sqlite3.connect(str(self.db_path))
        db.execute("CREATE TABLE records(id INTEGER PRIMARY KEY, "
                   "type TEXT, title TEXT, text TEXT, path TEXT, "
                   "date TEXT, author TEXT, source TEXT, "
                   "salience INTEGER, supersedes INTEGER, "
                   "valid_from TEXT, valid_to TEXT)")
        db.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, "
                   "title TEXT UNIQUE, text TEXT, updated TEXT)")
        db.execute(
            "INSERT INTO records VALUES (7, 'note', 'Scratch record', "
            "'Scratch first line', NULL, '2026-12-03', 'agent-a', NULL, "
            "5, NULL, '2026-12-03T10:00:00.000000Z', NULL)")
        db.commit()
        db.close()
        self.log_path = self.home / "dream.log"
        self.log_path.write_text(
            "2026-12-03T02:00:01Z === dreaming pass start "
            "(dry_run=False) === (durable run dream-2026-12-03)\n"
            "2026-12-03T02:00:05Z === dreaming pass done ===\n")

    def tearDown(self):
        self.tmp.cleanup()

    def _backend(self):
        env = {"MCP_SPARK_HOME": str(self.home),
               "MCP_MEMORY_DB": str(self.db_path),
               "MCP_DREAM_LOG": str(self.log_path)}
        patcher = unittest.mock.patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)
        return LiveBackend()

    def test_live_digest_reads_scratch_sources(self):
        payload = self._backend().box_digest(
            since="2026-12-02T00:00:00Z")
        self.assertEqual(payload["backend"], "live")
        self.assertEqual(payload["commits"]["total"], 1)
        self.assertEqual(payload["commits"]["items"][0]["subject"],
                         "scratch commit")
        self.assertEqual(payload["commits"]["items"][0]["files"], 1)
        self.assertEqual(payload["evals"]["total"], 1)
        self.assertEqual(payload["evals"]["items"][0]["project"],
                         "agentic-projects/proj-a")
        self.assertIsNone(
            payload["evals"]["items"][0]["frozen_sha256"])
        self.assertEqual(payload["memory"]["total"], 1)
        self.assertEqual(payload["memory"]["items"][0]["id"], 7)
        self.assertEqual(payload["dreaming"]["total"], 1)
        self.assertEqual(payload["dreaming"]["items"][0]["run_id"],
                         "dream-2026-12-03")

    def test_live_digest_future_since_is_empty(self):
        payload = self._backend().box_digest(
            since="2026-12-04T00:00:00Z")
        for section in ("commits", "evals", "memory", "dreaming"):
            self.assertEqual(payload[section]["total"], 0)
            self.assertEqual(payload[section]["items"], [])


class TestStubReviewJobs(unittest.TestCase):
    def test_review_start_then_status_done(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "spark-home"
            (home / "docs").mkdir(parents=True)
            (home / "docs" / "note.md").write_text("A note.\n",
                                                   encoding="utf-8")
            env = {"MCP_SPARK_HOME": str(home)}
            with unittest.mock.patch.dict(os.environ, env):
                stub = StubBackend()
                started = stub.review("post", "docs/note.md")
                self.assertEqual(started["backend"], "stub")
                self.assertEqual(started["job_id"], "stub-review-1")
                self.assertEqual(started["state"], "queued")
                done = stub.review_status("stub-review-1")
                self.assertEqual(done["state"], "done")
                self.assertEqual(done["verdict"], "PASS")
                self.assertEqual(done["findings_total"], 0)
                self.assertEqual(done["findings"], [])
                self.assertTrue(done["review_log"].endswith(
                    "stub-review-1.json"))

    def test_review_repo_needs_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "spark-home"
            (home / "docs").mkdir(parents=True)
            (home / "docs" / "note.md").write_text("A note.\n",
                                                   encoding="utf-8")
            env = {"MCP_SPARK_HOME": str(home)}
            with unittest.mock.patch.dict(os.environ, env):
                with self.assertRaises(ValueError):
                    StubBackend().review("repo", "docs/note.md")

    def test_review_status_unknown_raises(self):
        with self.assertRaises(RuntimeError):
            StubBackend().review_status("review-no-such")


class TestStubTtsJobs(unittest.TestCase):
    def test_tts_start_then_status_done(self):
        stub = StubBackend()
        started = stub.tts_synthesise("Hello there")
        self.assertEqual(started["backend"], "stub")
        self.assertEqual(started["job_id"], "stub-tts-1")
        self.assertEqual(started["state"], "queued")
        self.assertTrue(started["out_path"].endswith("stub-tts-1.wav"))
        done = stub.tts_status("stub-tts-1")
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["audio_seconds"], 1.5)
        self.assertEqual(done["synth_seconds"], 2.0)
        self.assertEqual(done["sample_rate"], 24000)

    def test_tts_bad_speaker_raises(self):
        with self.assertRaises(ValueError):
            StubBackend().tts_synthesise("Hello", speaker="Kavya")

    def test_tts_status_unknown_raises(self):
        with self.assertRaises(RuntimeError):
            StubBackend().tts_status("tts-no-such")


class TestLiveJobStatusKinds(unittest.TestCase):
    def test_live_review_status_unknown_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            with unittest.mock.patch.dict(
                    os.environ, {"MCP_JOBS_DIR": str(jobs_dir)}):
                with self.assertRaises(ValueError):
                    LiveBackend().review_status("review-no-such")

    def test_live_tts_status_unknown_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            with unittest.mock.patch.dict(
                    os.environ, {"MCP_JOBS_DIR": str(jobs_dir)}):
                with self.assertRaises(ValueError):
                    LiveBackend().tts_status("tts-no-such")

    def test_live_review_status_wrong_kind_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            env = {"MCP_JOBS_DIR": str(jobs_dir)}
            with unittest.mock.patch.dict(os.environ, env):
                backend = LiveBackend()
                from rawmcp import jobs as jobs_mod
                record = {
                    "job_id": "eval-20261203T000000Z-abcdef",
                    "project": "agentic-projects/proj-a",
                    "split": "dev", "state": "queued",
                    "created_at": "2026-12-03T00:00:00Z",
                    "results_path": str(Path(tmp) / "runs"),
                    "log_path": str(jobs_dir / "eval-x.log"),
                    "pid": None, "passed": None, "total": None,
                    "results_file": None, "note": None,
                }
                jobs_mod._write_job(record)
                with self.assertRaises(ValueError):
                    backend.review_status(record["job_id"])
                with self.assertRaises(ValueError):
                    backend.tts_status(record["job_id"])

    def test_live_bus_poll_missing_dir_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {"MCP_BUS_DIR": str(Path(tmp) / "no-bus")}
            with unittest.mock.patch.dict(os.environ, env):
                with self.assertRaises(RuntimeError):
                    LiveBackend().bus_poll()


if __name__ == "__main__":
    unittest.main()

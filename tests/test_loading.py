"""Loading-memory bundle and dreaming-status collectors.

Covers what the wire tests cannot: the index file read (missing,
truncated), the newest-first records query against a scratch SQLite
store (never the real memory.db), the dreaming-log parse against a
scratch log, and the live backend assembly against scratch sources
with dead service URLs.
"""

import os
import sqlite3
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from rawmcp import loading
from rawmcp.backend import LiveBackend, StubBackend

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


def _scratch_db(directory):
    path = Path(directory) / "memory.db"
    db = sqlite3.connect(str(path))
    db.execute(
        "CREATE TABLE records(id INTEGER PRIMARY KEY, type TEXT, "
        "title TEXT, text TEXT, path TEXT, date TEXT, author TEXT, "
        "source TEXT, salience INTEGER, supersedes INTEGER, "
        "valid_from TEXT, valid_to TEXT)")
    db.execute(
        "CREATE TABLE notes(id INTEGER PRIMARY KEY, title TEXT UNIQUE, "
        "text TEXT, updated TEXT)")
    db.execute(
        "INSERT INTO records VALUES (1, 'note', 'Older', 'old text', "
        "NULL, NULL, 'tester', NULL, 5, NULL, "
        "'2026-12-02T00:00:00Z', NULL)")
    db.execute(
        "INSERT INTO records VALUES (2, 'note', 'Newer', 'new text', "
        "NULL, NULL, 'tester', NULL, 5, NULL, "
        "'2026-12-03T00:00:00Z', NULL)")
    long_text = "x" * 600
    db.execute(
        "INSERT INTO records VALUES (3, 'note', 'Long', ?, NULL, NULL, "
        "'tester', NULL, 5, NULL, '2026-12-03T01:00:00Z', NULL)",
        (long_text,))
    db.execute(
        "INSERT INTO notes VALUES (1, 'Seed note', 'seed text', "
        "'2026-12-03T00:00:00Z')")
    db.commit()
    db.close()
    return path


DREAM_LINES = [
    "2026-12-02T02:00:01Z === dreaming pass start (dry_run=False) "
    "=== (durable run dream-2026-12-02)",
    "2026-12-02T02:00:05Z === dreaming pass done ===",
    "2026-12-03T02:00:01Z === dreaming pass start (dry_run=False) "
    "=== (durable run dream-2026-12-03)",
    "2026-12-03T02:00:05Z === dreaming pass done ===",
]


class TestReadIndex(unittest.TestCase):
    def test_reads_file_with_mtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            index = Path(tmp) / "top-layer-seed.md"
            index.write_text("Session facts.\n", encoding="utf-8")
            text, _updated, note = loading.read_index(index)
            self.assertEqual(text["text"], "Session facts.\n")
            self.assertEqual(text["path"], str(index))
            self.assertFalse(text["truncated"])
            self.assertIsNone(note)

    def test_missing_file_reports_note_not_error(self):
        text, _updated, note = loading.read_index(
            Path("/definitely/not/here/top-layer-seed.md"))
        self.assertIsNone(text)
        self.assertIn("not found", note)

    def test_long_index_truncates(self):
        with tempfile.TemporaryDirectory() as tmp:
            index = Path(tmp) / "top-layer-seed.md"
            index.write_text("y" * (loading.MAX_INDEX_CHARS + 10),
                             encoding="utf-8")
            text, _updated, _note = loading.read_index(index)
            self.assertTrue(text["truncated"])
            self.assertEqual(len(text["text"]), loading.MAX_INDEX_CHARS)


class TestRecentRecords(unittest.TestCase):
    def test_newest_first_and_text_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = _scratch_db(tmp)
            items, total, note = loading.collect_recent_records(
                db_path, limit=10)
            self.assertIsNone(note)
            self.assertEqual(total, 3)
            self.assertEqual([i["id"] for i in items], [3, 2, 1])
            self.assertTrue(items[0]["truncated"])
            self.assertEqual(len(items[0]["text"]),
                             loading.MAX_RECORD_TEXT)
            self.assertFalse(items[1]["truncated"])

    def test_limit_applies(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = _scratch_db(tmp)
            items, total, _note = loading.collect_recent_records(
                db_path, limit=1)
            self.assertEqual(total, 3)
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["id"], 3)

    def test_missing_db_reports_note(self):
        items, total, note = loading.collect_recent_records(
            Path("/definitely/not/here/memory.db"))
        self.assertEqual(items, [])
        self.assertEqual(total, 0)
        self.assertIn("not found", note)


class TestDreamingStatus(unittest.TestCase):
    def test_latest_and_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "dream.log"
            log.write_text("\n".join(DREAM_LINES) + "\n",
                           encoding="utf-8")
            result = loading.build_dreaming_status(3, log_path=log)
            self.assertEqual(result["total"], 2)
            self.assertFalse(result["truncated"])
            self.assertEqual(result["latest"]["run_id"],
                             "dream-2026-12-03")
            self.assertTrue(result["latest"]["completed"])
            self.assertEqual(result["schedule"],
                             "02:00 UTC daily (cron)")
            self.assertIsNone(result["note"])

    def test_limit_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "dream.log"
            log.write_text("\n".join(DREAM_LINES) + "\n",
                           encoding="utf-8")
            result = loading.build_dreaming_status(1, log_path=log)
            self.assertEqual(result["total"], 2)
            self.assertTrue(result["truncated"])
            self.assertEqual(len(result["passes"]), 1)

    def test_missing_log_reports_empty(self):
        result = loading.build_dreaming_status(
            3, log_path=Path("/definitely/not/here/dream.log"))
        self.assertIsNone(result["latest"])
        self.assertEqual(result["passes"], [])
        self.assertEqual(result["total"], 0)
        self.assertIn("no dreaming log found", result["note"])


class TestStubLoading(unittest.TestCase):
    def test_stub_bundle_shape(self):
        stub = StubBackend()
        payload = stub.loading_memory()
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["counts"], {"records": 2, "notes": 2})
        self.assertEqual(len(payload["records"]), 2)
        self.assertEqual(payload["records"][0]["id"], 1)
        self.assertEqual(payload["notes_backend"], "stub")
        self.assertIsNone(payload["note"])

    def test_stub_bundle_limit(self):
        stub = StubBackend()
        payload = stub.loading_memory(limit=1)
        self.assertEqual(len(payload["records"]), 1)
        self.assertEqual(payload["counts"]["records"], 2)

    def test_stub_dreaming_status(self):
        stub = StubBackend()
        payload = stub.dreaming_status()
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["total"], 2)
        self.assertEqual(payload["latest"]["run_id"], "dream-2026-12-03")
        self.assertTrue(payload["latest"]["completed"])

    def test_stub_dreaming_limit(self):
        stub = StubBackend()
        payload = stub.dreaming_status(limit=1)
        self.assertEqual(len(payload["passes"]), 1)
        self.assertTrue(payload["truncated"])


class TestLiveLoading(unittest.TestCase):
    def test_live_bundle_from_scratch_sources(self):
        with tempfile.TemporaryDirectory() as tmp:
            index = Path(tmp) / "top-layer-seed.md"
            index.write_text("Scratch index.\n", encoding="utf-8")
            db_path = _scratch_db(tmp)
            log = Path(tmp) / "dream.log"
            log.write_text("\n".join(DREAM_LINES) + "\n",
                           encoding="utf-8")
            env = {
                "MCP_MEMORY_INDEX": str(index),
                "MCP_MEMORY_DB": str(db_path),
                "MCP_DREAM_LOG": str(log),
            }
            with unittest.mock.patch.dict(os.environ, env):
                backend = _dead_backend()
                payload = backend.loading_memory(limit=1)
                self.assertEqual(payload["backend"], "live")
                self.assertEqual(payload["index"]["text"],
                                 "Scratch index.\n")
                self.assertEqual(len(payload["records"]), 1)
                self.assertEqual(payload["records"][0]["id"], 3)
                self.assertEqual(payload["counts"]["records"], 3)
                # Notes fall back to the stub when the service is
                # dead; the payload says so honestly.
                self.assertEqual(payload["notes_backend"], "stub")
                self.assertIsNone(payload["note"])
                dream = backend.dreaming_status(limit=1)
                self.assertEqual(dream["backend"], "live")
                self.assertEqual(dream["total"], 2)
                self.assertTrue(dream["truncated"])
                self.assertEqual(dream["latest"]["run_id"],
                                 "dream-2026-12-03")

    def test_live_bundle_missing_index(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = _scratch_db(tmp)
            env = {
                "MCP_MEMORY_INDEX": str(Path(tmp) / "missing.md"),
                "MCP_MEMORY_DB": str(db_path),
            }
            with unittest.mock.patch.dict(os.environ, env):
                payload = _dead_backend().loading_memory()
                self.assertIsNone(payload["index"])
                self.assertIn("not found", payload["note"])
                self.assertEqual(len(payload["records"]), 3)


if __name__ == "__main__":
    unittest.main()

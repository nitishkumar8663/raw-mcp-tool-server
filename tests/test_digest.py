"""Unit tests for the box_digest collectors (rawmcp/digest.py).

Live collectors run against scratch fixtures only: a scratch git
repo, a scratch Spark home with eval results files, a scratch
SQLite memory store, and a scratch dreaming log. Never the real
store, repo, or log.
"""

import json
import os
import sqlite3
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from rawmcp import digest

SINCE = digest.parse_since("2026-12-02T00:00:00Z")


class TestParseSince(unittest.TestCase):
    def test_zulu(self):
        parsed = digest.parse_since("2026-12-03T10:00:00Z")
        self.assertEqual(parsed,
                         datetime(2026, 12, 3, 10, 0, 0,
                                  tzinfo=timezone.utc))

    def test_offset_converted_to_utc(self):
        parsed = digest.parse_since("2026-12-03T12:00:00+02:00")
        self.assertEqual(parsed,
                         datetime(2026, 12, 3, 10, 0, 0,
                                  tzinfo=timezone.utc))

    def test_naive_means_utc(self):
        parsed = digest.parse_since("2026-12-03T10:00:00")
        self.assertEqual(parsed.tzinfo, timezone.utc)

    def test_date_only_is_midnight(self):
        parsed = digest.parse_since("2026-12-03")
        self.assertEqual(parsed,
                         datetime(2026, 12, 3, 0, 0, 0,
                                  tzinfo=timezone.utc))

    def test_fractional_seconds(self):
        parsed = digest.parse_since("2026-12-03T10:00:00.123456Z")
        self.assertEqual(parsed.microsecond, 123456)

    def test_invalid(self):
        for bad in ("not-a-timestamp", "2026-13-01T00:00:00Z",
                    "2026-12-32", "", "  ", 123, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                digest.parse_since(bad)

    def test_default_is_24h_ago(self):
        now = digest.parse_since("2026-12-03T13:00:00Z")
        self.assertEqual(digest.default_since(now),
                         digest.parse_since("2026-12-02T13:00:00Z"))

    def test_format_ts(self):
        self.assertEqual(
            digest.format_ts(digest.parse_since("2026-12-03T12:00:00+02:00")),
            "2026-12-03T10:00:00Z")


def _git(repo, *args, env=None):
    full_env = dict(os.environ)
    full_env.update(env or {})
    proc = subprocess.run(["git", "-C", str(repo), *args],
                          capture_output=True, text=True, env=full_env)
    if proc.returncode != 0:
        raise AssertionError(f"git {args} failed: {proc.stderr}")
    return proc.stdout


class TestCollectCommits(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name) / "spark"
        self.repo.mkdir()
        _git(self.repo, "init", "-q")
        _git(self.repo, "config", "user.email", "test@example.com")
        _git(self.repo, "config", "user.name", "Test")
        self._commit("first.txt", "first\n",
                     "2026-12-02T12:00:00Z", "first commit")
        self._commit("second.txt", "second\n",
                     "2026-12-03T09:00:00Z", "second commit")
        self._commit("first.txt", "first v2\n",
                     "2026-12-03T10:00:00Z", "third commit touches one")

    def tearDown(self):
        self.tmp.cleanup()

    def _commit(self, name, content, date, subject):
        (self.repo / name).write_text(content)
        _git(self.repo, "add", name)
        env = {"GIT_AUTHOR_DATE": date, "GIT_COMMITTER_DATE": date}
        _git(self.repo, "commit", "-q", "-m", subject, env=env)

    def test_since_filters_and_counts_files(self):
        section = digest.collect_commits(
            self.repo, digest.parse_since("2026-12-03T00:00:00Z"), 10)
        self.assertEqual(section["total"], 2)
        self.assertFalse(section["truncated"])
        self.assertIsNone(section["note"])
        self.assertEqual(
            [item["subject"] for item in section["items"]],
            ["third commit touches one", "second commit"])
        self.assertEqual(section["items"][0]["files"], 1)
        self.assertEqual(len(section["items"][0]["hash"]), 40)

    def test_limit_truncates(self):
        section = digest.collect_commits(self.repo, SINCE, 1)
        self.assertEqual(section["total"], 3)
        self.assertTrue(section["truncated"])
        self.assertEqual(len(section["items"]), 1)

    def test_future_since_is_empty(self):
        section = digest.collect_commits(
            self.repo, digest.parse_since("2026-12-04T00:00:00Z"), 10)
        self.assertEqual(section, {"total": 0, "truncated": False,
                                   "items": [], "note": None})

    def test_missing_repo_is_empty_not_error(self):
        section = digest.collect_commits(
            Path(self.tmp.name) / "no-such-dir", SINCE, 10)
        self.assertEqual(section["total"], 0)
        self.assertEqual(section["items"], [])
        self.assertIsNotNone(section["note"])


class TestCollectEvals(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        runs = (self.home / "agentic-projects" / "proj-a"
                / "eval" / "runs")
        runs.mkdir(parents=True)
        (self.home / "agentic-projects" / "proj-a" / "eval"
         / "FROZEN.md").write_text(
             "# Freeze record\n\nSHA-256: " + "ab" * 32 + "\n")
        self.new = runs / "results-2026-12-03T090000Z.json"
        self.new.write_text(json.dumps(
            {"split": "dev", "passed": 5, "total": 5, "verdict": "GO"}))
        os.utime(self.new, (1796288400, 1796288400))  # 2026-12-03T09:00Z
        self.old = runs / "results-2026-12-01T090000Z.json"
        self.old.write_text(json.dumps(
            {"split": "holdout", "passed": 4, "total": 5,
             "verdict": "NO-GO"}))
        os.utime(self.old, (1796115600, 1796115600))  # 2026-12-01T09:00Z
        self.broken = runs / "results-2026-12-03T100000Z.json"
        self.broken.write_text(json.dumps({"split": "dev"}))
        os.utime(self.broken, (1796292000, 1796292000))

    def tearDown(self):
        self.tmp.cleanup()

    def test_since_filters_by_mtime(self):
        section = digest.collect_evals(self.home, SINCE, 10)
        self.assertEqual(section["total"], 1)
        item = section["items"][0]
        self.assertEqual(item["project"],
                         "agentic-projects/proj-a")
        self.assertEqual(item["split"], "dev")
        self.assertEqual((item["passed"], item["total"]), (5, 5))
        self.assertEqual(item["verdict"], "GO")
        self.assertEqual(item["frozen_sha256"], "ab" * 32)
        self.assertEqual(item["run_at"], "2026-12-03T09:00:00Z")

    def test_broken_file_skipped_with_note(self):
        section = digest.collect_evals(self.home, SINCE, 10)
        self.assertIsNotNone(section["note"])
        self.assertIn("1 results file(s) skipped", section["note"])

    def test_empty_home(self):
        section = digest.collect_evals(Path(self.tmp.name) / "empty",
                                       SINCE, 10)
        self.assertEqual(section["total"], 0)
        self.assertEqual(section["items"], [])


class TestCollectMemory(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "memory.db"
        db = sqlite3.connect(str(self.db_path))
        db.execute("CREATE TABLE records(id INTEGER PRIMARY KEY, "
                   "type TEXT, title TEXT, text TEXT, path TEXT, "
                   "date TEXT, author TEXT, source TEXT, "
                   "salience INTEGER, supersedes INTEGER, "
                   "valid_from TEXT, valid_to TEXT)")
        db.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, "
                   "title TEXT UNIQUE, text TEXT, updated TEXT)")
        db.execute(
            "INSERT INTO records VALUES (1, 'note', 'New record', "
            "'First line here\nsecond line', NULL, '2026-12-03', "
            "'agent-a', NULL, 5, NULL, '2026-12-03T10:00:00.000000Z', NULL)")
        db.execute(
            "INSERT INTO records VALUES (2, 'note', 'Old record', "
            "'Old text', NULL, '2026-12-01', 'agent-a', NULL, 5, NULL, "
            "'2026-12-01T10:00:00.000000Z', NULL)")
        db.execute(
            "INSERT INTO records VALUES (3, 'note', 'No stamp', "
            "'Undated', NULL, '2026-12-03', 'agent-a', NULL, 5, NULL, "
            "NULL, NULL)")
        db.execute(
            "INSERT INTO notes VALUES (1, 'New note', 'Note first line', "
            "'2026-12-03T11:00:00Z')")
        db.commit()
        db.close()

    def tearDown(self):
        self.tmp.cleanup()

    def test_newest_first_merged(self):
        section = digest.collect_memory(self.db_path, SINCE, 10)
        self.assertEqual(section["total"], 2)
        self.assertEqual(
            [(item["id"], item["kind"]) for item in section["items"]],
            [(1, "note"), (1, "record")])
        self.assertEqual(section["items"][0]["first_line"],
                         "Note first line")
        self.assertEqual(section["items"][1]["first_line"],
                         "First line here")
        self.assertIsNone(section["note"])

    def test_limit_truncates(self):
        section = digest.collect_memory(self.db_path, SINCE, 1)
        self.assertEqual(section["total"], 2)
        self.assertTrue(section["truncated"])
        self.assertEqual(len(section["items"]), 1)

    def test_missing_db_is_empty_not_error(self):
        section = digest.collect_memory(
            Path(self.tmp.name) / "nope.db", SINCE, 10)
        self.assertEqual(section["total"], 0)
        self.assertEqual(section["items"], [])
        self.assertIn("not found", section["note"])

    def test_first_line_truncation(self):
        long_text = "x" * 300
        self.assertEqual(len(digest._first_line(long_text)), 200)
        self.assertEqual(digest._first_line(""), "")
        self.assertEqual(digest._first_line("one\ntwo"), "one")


class TestCollectDreaming(unittest.TestCase):
    LOG = (
        "2026-12-02T02:00:01Z === dreaming pass start (dry_run=False) "
        "=== (durable run dream-2026-12-02)\n"
        "ingested 22 files, 23 chunks from the PARA store\n"
        "2026-12-02T02:00:05Z dream-durable: run dream-2026-12-02 "
        "-> completed\n"
        "2026-12-02T02:00:05Z === dreaming pass done ===\n"
        "2026-12-03T02:00:01Z === dreaming pass start (dry_run=False) "
        "=== (durable run dream-2026-12-03)\n"
        "ingested 22 files, 23 chunks from the PARA store\n"
    )

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.log_path = Path(self.tmp.name) / "dream.log"
        self.log_path.write_text(self.LOG)

    def tearDown(self):
        self.tmp.cleanup()

    def test_runs_newest_first(self):
        section = digest.collect_dreaming(self.log_path, SINCE, 10)
        self.assertEqual(section["total"], 2)
        self.assertEqual(
            [run["run_id"] for run in section["items"]],
            ["dream-2026-12-03", "dream-2026-12-02"])
        self.assertFalse(section["items"][0]["completed"])
        self.assertTrue(section["items"][1]["completed"])
        self.assertEqual(len(section["items"][1]["lines"]), 4)
        self.assertEqual(section["log_path"], str(self.log_path))

    def test_since_filters_runs(self):
        section = digest.collect_dreaming(
            self.log_path,
            digest.parse_since("2026-12-03T00:00:00Z"), 10)
        self.assertEqual(section["total"], 1)
        self.assertEqual(section["items"][0]["run_id"],
                         "dream-2026-12-03")

    def test_missing_log_is_empty_not_error(self):
        section = digest.collect_dreaming(
            Path(self.tmp.name) / "nope.log", SINCE, 10)
        self.assertEqual(section["total"], 0)
        self.assertEqual(section["items"], [])
        self.assertIn("no dreaming log found", section["note"])


class TestBuildDigest(unittest.TestCase):
    def test_assembles_four_sections(self):
        tmp = tempfile.TemporaryDirectory()
        home = Path(tmp.name)
        db_path = home / "memory.db"
        db = sqlite3.connect(str(db_path))
        db.execute("CREATE TABLE records(id INTEGER PRIMARY KEY, "
                   "type TEXT, title TEXT, text TEXT, path TEXT, "
                   "date TEXT, author TEXT, source TEXT, "
                   "salience INTEGER, supersedes INTEGER, "
                   "valid_from TEXT, valid_to TEXT)")
        db.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, "
                   "title TEXT UNIQUE, text TEXT, updated TEXT)")
        db.commit()
        db.close()
        result = digest.build_digest(SINCE, 10, home=home,
                                     db_path=db_path,
                                     log_path=home / "nope.log")
        self.assertEqual(result["since"], "2026-12-02T00:00:00Z")
        self.assertEqual(set(result),
                         {"since", "commits", "evals", "memory",
                          "dreaming"})
        for section in ("commits", "evals", "memory", "dreaming"):
            self.assertEqual(result[section]["total"], 0)
        tmp.cleanup()


if __name__ == "__main__":
    unittest.main()

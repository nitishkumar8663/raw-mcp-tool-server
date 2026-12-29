"""Review jobs: target validation, launcher outcomes, public summary.

The launcher tests run the reviewer through a fake CLI script (pointed
at by MCP_REVIEWER_CLI) that writes a result file and exits 0 (PASS),
1 (FAIL) or 2 (error), so no model is loaded. Target validation
runs against a scratch Spark home (MCP_SPARK_HOME) with a file and
a directory in it.
"""

import json
import os
import subprocess
import tempfile
import time
import unittest
import unittest.mock
from pathlib import Path

from rawmcp import jobs, review_jobs

FAKE_PASS = """#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
out = args[args.index("--out") + 1]
result = {"verdict": "PASS", "type": "post", "path": "x",
          "truth": "", "image": "", "deterministic_only": False,
          "model": "fake", "resource_lease": None,
          "deterministic_findings": [], "model_findings": [],
          "findings": [], "review_log": "/tmp/fake-review-pass.json"}
with open(out, "w", encoding="utf-8") as f:
    json.dump(result, f)
print(json.dumps(result))
"""

FAKE_FAIL = """#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
out = args[args.index("--out") + 1]
finding = {"rule": "tone", "location": "x:1",
           "quote": "a loud line", "fix": "cut it"}
result = {"verdict": "FAIL", "type": "post", "path": "x",
          "truth": "", "image": "", "deterministic_only": False,
          "model": "fake", "resource_lease": None,
          "deterministic_findings": [finding],
          "model_findings": [],
          "findings": [finding],
          "review_log": "/tmp/fake-review-fail.json"}
with open(out, "w", encoding="utf-8") as f:
    json.dump(result, f)
print(json.dumps(result))
sys.exit(1)
"""

FAKE_ERROR = """#!/usr/bin/env python3
import json, sys
print(json.dumps({"verdict": "ERROR",
                  "error": "model unreachable"}))
sys.exit(2)
"""


def _scratch_home(tmp):
    home = Path(tmp) / "spark-home"
    (home / "docs").mkdir(parents=True)
    (home / "docs" / "note.md").write_text("A short note.\n",
                                           encoding="utf-8")
    (home / "team" / "bus" / "keys").mkdir(parents=True)
    (home / "team" / "bus" / "keys" / "agent-a.key").write_text(
        "ab" * 32, encoding="utf-8")
    return home


def _write_fake(tmp, name, text):
    path = Path(tmp) / name
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)
    return path


def _env(tmp, home, jobs_dir, cli=None):
    env = {
        "MCP_SPARK_HOME": str(home),
        "MCP_JOBS_DIR": str(jobs_dir),
    }
    if cli is not None:
        env["MCP_REVIEWER_CLI"] = str(cli)
    return env


class TestValidateTarget(unittest.TestCase):
    def test_file_and_repo_targets(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            resolved = review_jobs.validate_review_target(
                "docs/note.md", "post", spark_home=home)
            self.assertEqual(resolved, (home / "docs" / "note.md"))
            resolved = review_jobs.validate_review_target(
                "docs", "repo", spark_home=home)
            self.assertEqual(resolved, (home / "docs"))

    def test_repo_needs_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            with self.assertRaises(ValueError):
                review_jobs.validate_review_target(
                    "docs/note.md", "repo", spark_home=home)

    def test_post_needs_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            with self.assertRaises(ValueError):
                review_jobs.validate_review_target(
                    "docs", "post", spark_home=home)

    def test_absolute_and_dotdot_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            with self.assertRaises(ValueError):
                review_jobs.validate_review_target(
                    "/etc/passwd", "post", spark_home=home)
            with self.assertRaises(ValueError):
                review_jobs.validate_review_target(
                    "../outside.md", "post", spark_home=home)

    def test_key_files_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            with self.assertRaises(ValueError):
                review_jobs.validate_review_target(
                    "team/bus/keys/agent-a.key", "post", spark_home=home)

    def test_missing_truth_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            with self.assertRaises(ValueError):
                review_jobs.validate_review_target(
                    "docs/note.md", "article", spark_home=home,
                    truth="docs/no-such-truth.md")


class TestRunReviewJob(unittest.TestCase):
    def _run_with_fake(self, tmp, home, jobs_dir, fake_text):
        cli = _write_fake(tmp, "fake-reviewer.py", fake_text)
        with unittest.mock.patch.dict(
                os.environ, _env(tmp, home, jobs_dir, cli)):
            job = review_jobs.create_review_job(
                "post", "docs/note.md")
            code = review_jobs.run_review_job(job["job_id"])
            return code, jobs.load_job(job["job_id"])

    def test_pass_records_verdict_and_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            jobs_dir = Path(tmp) / "jobs"
            code, record = self._run_with_fake(
                tmp, home, jobs_dir, FAKE_PASS)
            self.assertEqual(code, 0)
            self.assertEqual(record["state"], "done")
            self.assertEqual(record["verdict"], "PASS")
            self.assertEqual(record["findings_total"], 0)
            self.assertEqual(record["findings"], [])
            self.assertEqual(record["review_log"],
                             "/tmp/fake-review-pass.json")

    def test_fail_is_done_not_failed(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            jobs_dir = Path(tmp) / "jobs"
            code, record = self._run_with_fake(
                tmp, home, jobs_dir, FAKE_FAIL)
            self.assertEqual(code, 0)
            self.assertEqual(record["state"], "done")
            self.assertEqual(record["verdict"], "FAIL")
            self.assertEqual(record["findings_total"], 1)
            self.assertEqual(record["findings"][0]["rule"], "tone")

    def test_error_exit_fails_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            jobs_dir = Path(tmp) / "jobs"
            code, record = self._run_with_fake(
                tmp, home, jobs_dir, FAKE_ERROR)
            self.assertEqual(code, 1)
            self.assertEqual(record["state"], "failed")
            self.assertIn("exited 2", record["note"])

    def test_unknown_job_returns_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            with unittest.mock.patch.dict(
                    os.environ, {"MCP_JOBS_DIR": str(jobs_dir)}):
                self.assertEqual(
                    review_jobs.run_review_job("review-no-such"), 2)

    def test_spawned_launcher_reaches_done(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = _scratch_home(tmp)
            jobs_dir = Path(tmp) / "jobs"
            cli = _write_fake(tmp, "fake-reviewer.py", FAKE_PASS)
            with unittest.mock.patch.dict(
                    os.environ, _env(tmp, home, jobs_dir, cli)):
                job = review_jobs.create_review_job(
                    "post", "docs/note.md")
                review_jobs.spawn_review_launcher(job["job_id"])
                deadline = time.time() + 30
                record = jobs.load_job(job["job_id"])
                while record["state"] in ("queued", "running") \
                        and time.time() < deadline:
                    time.sleep(0.5)
                    record = jobs.load_job(job["job_id"])
                self.assertEqual(record["state"], "done")
                self.assertEqual(record["verdict"], "PASS")


class TestReviewSummary(unittest.TestCase):
    def test_queued_summary_nulls(self):
        record = {
            "job_id": "review-x", "kind": "review", "type": "post",
            "path": "docs/note.md", "state": "queued",
            "verdict": None, "findings_total": None,
            "findings": None, "review_log": None,
            "log_path": "/tmp/review-x.log", "note": None,
        }
        summary = review_jobs.review_public_summary(record, "live")
        self.assertEqual(summary["state"], "queued")
        self.assertIsNone(summary["verdict"])
        self.assertFalse(summary["findings_truncated"])

    def test_truncation_flag(self):
        record = {
            "job_id": "review-x", "kind": "review", "type": "repo",
            "path": "docs", "state": "done", "verdict": "FAIL",
            "findings_total": 60, "findings": [{"rule": "tone"}] * 50,
            "review_log": "/tmp/r.json",
            "log_path": "/tmp/review-x.log", "note": None,
        }
        summary = review_jobs.review_public_summary(record, "live")
        self.assertTrue(summary["findings_truncated"])
        self.assertEqual(summary["findings_total"], 60)
        self.assertEqual(len(summary["findings"]), 50)


if __name__ == "__main__":
    unittest.main()

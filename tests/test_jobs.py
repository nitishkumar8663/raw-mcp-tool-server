"""Job registry + launcher tests for run_eval / eval_status.

The registry lives on disk (one JSON file per job) because the MCP
server is spawned per call. These tests use a scratch Spark home and
a scratch jobs dir, and a fake `rm` that just execs the command after
`--` (the real `rm run` lease behaviour is proven live, not here).
"""

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from rawmcp import jobs

FAKE_RM = """#!/bin/sh
# fake rm run: drop args up to --, then exec the command.
while [ "$1" != "--" ]; do shift; done
shift
exec "$@"
"""

FAKE_RUN_EVAL = """import json
from datetime import datetime, timezone
from pathlib import Path
stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
(Path(__file__).parent / "runs" / ("results-%s.json" % stamp)).write_text(
    json.dumps({"split": "dev", "passed": 3, "total": 3,
                "verdict": "GO"}))
print("dev: 3/3 GO")
"""

FAKE_RUN_EVAL_FAIL = """import sys
print("boom", file=sys.stderr)
sys.exit(3)
"""


class JobsTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.spark_home = self.root / "spark"
        self.project = (self.spark_home / "agentic-projects"
                        / "proj-x")
        (self.project / "eval" / "runs").mkdir(parents=True)
        (self.project / "eval" / "run_eval.py").write_text(FAKE_RUN_EVAL)
        self.jobs_dir = self.root / "jobs"
        self.fake_rm = self.root / "fake-rm"
        self.fake_rm.write_text(FAKE_RM)
        self.fake_rm.chmod(0o755)
        self._old_env = dict(os.environ)
        os.environ["MCP_SPARK_HOME"] = str(self.spark_home)
        os.environ["MCP_JOBS_DIR"] = str(self.jobs_dir)
        os.environ["MCP_RM_CLI"] = str(self.fake_rm)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._old_env)
        self.tmp.cleanup()


class TestValidateProject(JobsTestBase):
    def test_valid_project_resolves(self):
        self.assertEqual(
            jobs.validate_project("agentic-projects/proj-x"),
            self.project.resolve())

    def test_each_allowlisted_root(self):
        for root in jobs.ALLOWED_PROJECT_ROOTS:
            proj = self.spark_home / root / "p"
            (proj / "eval").mkdir(parents=True)
            (proj / "eval" / "run_eval.py").write_text("x")
            self.assertTrue(
                jobs.validate_project(f"{root}/p").is_dir())

    def test_absolute_path_rejected(self):
        with self.assertRaises(ValueError):
            jobs.validate_project(str(self.project))

    def test_root_outside_allowlist_rejected(self):
        with self.assertRaises(ValueError):
            jobs.validate_project("etc/passwd")

    def test_dotdot_escape_rejected(self):
        with self.assertRaises(ValueError):
            jobs.validate_project("agentic-projects/../etc")

    def test_missing_run_eval_rejected(self):
        with self.assertRaises(ValueError):
            jobs.validate_project("agentic-projects/no-such-project")

    def test_empty_project_rejected(self):
        with self.assertRaises(ValueError):
            jobs.validate_project("")


class TestRegistry(JobsTestBase):
    def test_create_load_update_round_trip(self):
        job = jobs.create_job("agentic-projects/proj-x", "dev",
                              jobs_dir=self.jobs_dir)
        self.assertEqual(job["state"], "queued")
        self.assertTrue(job["job_id"].startswith("eval-"))
        self.assertEqual(
            job["results_path"],
            str(self.project.resolve() / "eval" / "runs"))
        self.assertEqual(
            job["log_path"],
            str(self.jobs_dir / f"{job['job_id']}.log"))
        loaded = jobs.load_job(job["job_id"], self.jobs_dir)
        self.assertEqual(loaded, job)
        updated = jobs.update_job(job["job_id"], self.jobs_dir,
                                  state="running", pid=123)
        self.assertEqual(updated["state"], "running")
        self.assertEqual(updated["pid"], 123)
        self.assertEqual(jobs.load_job(job["job_id"],
                                       self.jobs_dir)["state"],
                         "running")

    def test_unknown_job_id_raises(self):
        with self.assertRaises(ValueError):
            jobs.load_job("eval-no-such-job", self.jobs_dir)

    def test_job_ids_unique(self):
        ids = {jobs.create_job("agentic-projects/proj-x", "dev",
                               jobs_dir=self.jobs_dir)["job_id"]
               for _ in range(3)}
        self.assertEqual(len(ids), 3)

    def test_public_summary_shapes(self):
        job = jobs.create_job("agentic-projects/proj-x", "dev",
                              jobs_dir=self.jobs_dir)
        summary = jobs.public_summary(job, "live")
        self.assertEqual(summary, {
            "backend": "live", "job_id": job["job_id"],
            "state": "queued", "project": "agentic-projects/proj-x",
            "split": "dev", "passed": None, "total": None,
            "results_path": job["results_path"],
            "log_path": job["log_path"], "note": None})
        done = dict(job, state="done", passed=3, total=3,
                    results_file="/x/results-1.json")
        summary = jobs.public_summary(done, "live")
        self.assertEqual(summary["state"], "done")
        self.assertEqual(summary["passed"], 3)
        self.assertEqual(summary["results_path"], "/x/results-1.json")


class TestBuildRmCommand(JobsTestBase):
    def test_command_wraps_eval_under_rm_run(self):
        job = jobs.create_job("agentic-projects/proj-x", "holdout",
                              jobs_dir=self.jobs_dir)
        cmd = jobs.build_rm_command(job)
        self.assertEqual(cmd[0], str(self.fake_rm))
        self.assertEqual(cmd[1], "run")
        self.assertIn("--job", cmd)
        self.assertIn(job["job_id"], cmd)
        self.assertIn("--need-mem", cmd)
        self.assertIn("--kind", cmd)
        self.assertIn("eval", cmd)
        self.assertIn("--", cmd)
        tail = cmd[cmd.index("--") + 1:]
        self.assertEqual(tail, [sys.executable, "eval/run_eval.py",
                                "--split", "holdout"])


class TestRunJob(JobsTestBase):
    def _wait_done(self, job_id, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            job = jobs.load_job(job_id, self.jobs_dir)
            if job["state"] in ("done", "failed"):
                return job
            time.sleep(0.2)
        return jobs.load_job(job_id, self.jobs_dir)

    def test_run_job_synchronous_done(self):
        job = jobs.create_job("agentic-projects/proj-x", "dev",
                              jobs_dir=self.jobs_dir)
        rc = jobs.run_job(job["job_id"], self.jobs_dir)
        self.assertEqual(rc, 0)
        done = jobs.load_job(job["job_id"], self.jobs_dir)
        self.assertEqual(done["state"], "done")
        self.assertEqual((done["passed"], done["total"]), (3, 3))
        self.assertTrue(done["results_file"].endswith(".json"))
        self.assertTrue(Path(done["results_file"]).is_file())

    def test_run_job_failing_eval_marks_failed(self):
        (self.project / "eval" / "run_eval.py").write_text(
            FAKE_RUN_EVAL_FAIL)
        job = jobs.create_job("agentic-projects/proj-x", "dev",
                              jobs_dir=self.jobs_dir)
        rc = jobs.run_job(job["job_id"], self.jobs_dir)
        self.assertEqual(rc, 3)
        failed = jobs.load_job(job["job_id"], self.jobs_dir)
        self.assertEqual(failed["state"], "failed")
        self.assertIn("exited 3", failed["note"])

    def test_run_job_unknown_id_exits_2(self):
        self.assertEqual(jobs.run_job("eval-nope", self.jobs_dir), 2)

    def test_spawn_launcher_detached_completes(self):
        job = jobs.create_job("agentic-projects/proj-x", "dev",
                              jobs_dir=self.jobs_dir)
        jobs.spawn_launcher(job["job_id"], self.jobs_dir)
        done = self._wait_done(job["job_id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual((done["passed"], done["total"]), (3, 3))
        log = Path(done["log_path"]).read_text()
        self.assertIn("dev: 3/3 GO", log)
        self.assertIn("done 3/3", log)

    def test_find_results_file_ignores_old_files(self):
        old = self.project / "eval" / "runs" / "results-old.json"
        old.write_text('{"passed": 0, "total": 0}')
        old_time = time.time() - 3600
        os.utime(old, (old_time, old_time))
        self.assertIsNone(
            jobs.find_results_file(self.project, time.time()))


if __name__ == "__main__":
    unittest.main()

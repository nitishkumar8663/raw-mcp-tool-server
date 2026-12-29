"""Eval-job registry and detached launcher for the run_eval tool.

Why this module exists: the MCP server is spawned per call, so no
in-memory state survives between a ``run_eval`` call and a later
``eval_status`` call. Job state therefore lives on disk as one small
JSON file per job in ``<project>/jobs/`` (git-ignored), written
atomically (temp file + os.replace).

``run_eval`` never blocks: it validates the project, writes a
``queued`` job record, and spawns a detached launcher (a fresh
Python process running ``rawmcp.jobs:main`` with ``run <job_id>``)
that runs the eval and updates the record to ``running`` / ``done`` /
``failed``. ``eval_status`` only reads the record.

Resource manager: the launcher runs the eval under ``rm run``
(``team/resource-manager/rm``), which acquires a lease, enqueues and
waits (up to 4 h) if the box is busy, runs the command, and releases
the lease when the command exits -- even on failure. The eval command
itself is ``python3 eval/run_eval.py --split <split>`` in the target
project directory, so the project's own scorer writes its results
file to ``<project>/eval/runs/results-<stamp>.json``; the launcher
finds the newest such file and records passed/total from it. The
detached ``rm run`` process holds the lease for the whole eval, so
no separate acquire/release dance is needed. ``--need-mem 1``: the
evals are stub-only scorers (no model calls); the manager may still
judge the job from the command and override the declared need.

Only explicit calls start a job: nothing here auto-runs, schedules,
or retries. Holdout is a separate explicit ``run_eval`` call with
``split: "holdout"``, never implied.

Paths are overridable for tests via environment variables:
``MCP_JOBS_DIR``, ``MCP_SPARK_HOME``, ``MCP_RM_CLI``.
"""

import json
import os
import secrets
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SPARK_HOME_DEFAULT = Path.home() / "spark"
RM_CLI_DEFAULT = str(SPARK_HOME_DEFAULT / "team" / "resource-manager"
                     / "rm")

ALLOWED_PROJECT_ROOTS = ("agentic-projects", "fde-builds", "fde-projects",
                         "inference-projects", "autonomous-projects")
# Lease TTL and queue wait for the detached eval, seconds. 4 h covers
# the longest frozen-eval runs seen on this box (100-case live-model
# evals run ~3-4 h); the Raw MCP eval itself takes seconds.
RM_TTL_S = 14400
RM_WAIT_TIMEOUT_S = 14400
RM_NEED_MEM_GB = 1


def _jobs_dir(jobs_dir=None):
    if jobs_dir is not None:
        return Path(jobs_dir)
    return Path(os.environ.get("MCP_JOBS_DIR", str(PROJECT_ROOT / "jobs")))


def _spark_home(spark_home=None):
    if spark_home is not None:
        return Path(spark_home)
    return Path(os.environ.get("MCP_SPARK_HOME", str(SPARK_HOME_DEFAULT)))


def _rm_cli():
    return os.environ.get("MCP_RM_CLI", RM_CLI_DEFAULT)


def validate_project(project, spark_home=None):
    """Check a run_eval project argument. Returns the resolved
    project directory. Raises ValueError with a plain message for
    anything outside the allowlist (the server surfaces it as a
    -32002 tool failure, not a crash)."""
    home = _spark_home(spark_home)
    if not isinstance(project, str) or not project:
        raise ValueError(
            f"project must be a non-empty relative path, got {project!r}")
    if os.path.isabs(project):
        raise ValueError(
            f"project {project!r} must be a relative path under {home}")
    parts = PurePosixPath(project).parts
    if not parts or parts[0] not in ALLOWED_PROJECT_ROOTS:
        raise ValueError(
            f"project {project!r} is outside the allowlisted roots "
            f"{list(ALLOWED_PROJECT_ROOTS)}")
    if ".." in parts or "." in parts:
        raise ValueError(
            f"project {project!r} must not contain '.' or '..'")
    resolved = (home / project).resolve()
    if not resolved.is_relative_to(home.resolve()):
        raise ValueError(f"project {project!r} escapes {home}")
    if not (resolved / "eval" / "run_eval.py").is_file():
        raise ValueError(
            f"project {project!r} has no eval/run_eval.py")
    return resolved


def new_job_id():
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"eval-{stamp}-{secrets.token_hex(3)}"


def _job_path(job_id, jobs_dir=None):
    return _jobs_dir(jobs_dir) / f"{job_id}.json"


def _write_job(job, jobs_dir=None):
    """Atomic write: temp file in the jobs dir + os.replace."""
    directory = _jobs_dir(jobs_dir)
    directory.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(directory), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(job, fh, indent=2, sort_keys=True)
            fh.write("\n")
        os.replace(tmp_name, _job_path(job["job_id"], jobs_dir))
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def create_job(project, split, jobs_dir=None):
    """Validate the project and write a queued job record. Returns
    the record. ``results_path`` is the eval runs directory at start
    (the concrete results file is unknown until the eval finishes);
    ``eval_status`` reports the concrete file once the job is done."""
    project_dir = validate_project(project)
    now = datetime.now(timezone.utc)
    job_id = new_job_id()
    job = {
        "job_id": job_id,
        "project": project,
        "split": split,
        "state": "queued",
        "created_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "results_path": str(project_dir / "eval" / "runs"),
        "log_path": str(_jobs_dir(jobs_dir) / f"{job_id}.log"),
        "pid": None,
        "passed": None,
        "total": None,
        "results_file": None,
        "note": None,
    }
    _write_job(job, jobs_dir)
    return job


def load_job(job_id, jobs_dir=None):
    """Read a job record. Raises ValueError for an unknown job id."""
    path = _job_path(job_id, jobs_dir)
    if not path.is_file():
        raise ValueError(f"unknown job_id '{job_id}'")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        raise RuntimeError(
            f"job record {job_id!r} is unreadable: {exc}") from exc


def update_job(job_id, jobs_dir=None, **fields):
    job = load_job(job_id, jobs_dir)
    job.update(fields)
    _write_job(job, jobs_dir)
    return job


def public_summary(job, backend):
    """The eval_status payload: same keys for live and stub, nulls
    where a value does not apply yet. ``results_path`` is the runs
    directory while queued/running/failed, and the concrete results
    file once done."""
    results_path = job.get("results_file") or job["results_path"]
    return {
        "backend": backend,
        "job_id": job["job_id"],
        "state": job["state"],
        "project": job["project"],
        "split": job["split"],
        "passed": job.get("passed"),
        "total": job.get("total"),
        "results_path": results_path,
        "log_path": job["log_path"],
        "note": job.get("note"),
    }


def build_rm_command(job):
    """The exact argv the launcher runs: the eval under ``rm run`` so
    the resource manager vets it, holds a lease for it, and releases
    the lease when it exits."""
    return [
        _rm_cli(), "run",
        "--job", job["job_id"],
        "--need-mem", str(RM_NEED_MEM_GB),
        "--kind", "eval",
        "--ttl", str(RM_TTL_S),
        "--wait-timeout", str(RM_WAIT_TIMEOUT_S),
        "--",
        sys.executable, "eval/run_eval.py",
        "--split", job["split"],
    ]


def find_results_file(project_dir, since_epoch):
    """Newest eval/runs/results-*.json written at or after
    ``since_epoch`` (the job's creation), or None."""
    runs_dir = Path(project_dir) / "eval" / "runs"
    if not runs_dir.is_dir():
        return None
    candidates = []
    for path in runs_dir.glob("results-*.json"):
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if mtime >= since_epoch - 1:
            candidates.append((mtime, path))
    if not candidates:
        return None
    return max(candidates)[1]


def spawn_launcher(job_id, jobs_dir=None):
    """Spawn the detached launcher for a queued job and return
    immediately. The launcher survives the MCP server process
    exiting: new session, stdin /dev/null, stdout+stderr to the job
    log. On spawn failure the job is marked failed and the error is
    raised (the server answers -32002)."""
    job = load_job(job_id, jobs_dir)
    log_path = Path(job["log_path"])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONPATH=str(PROJECT_ROOT))
    try:
        log_fh = open(log_path, "a", encoding="utf-8")
        try:
            # -c, not `-m rawmcp.jobs`: the package __init__ imports
            # server -> backend -> jobs, so `-m rawmcp.jobs` would
            # re-execute an already-imported module and warn.
            proc = subprocess.Popen(
                [sys.executable, "-c",
                 "import sys; from rawmcp.jobs import main; "
                 "raise SystemExit(main())",
                 "run", job_id],
                cwd=str(PROJECT_ROOT), stdin=subprocess.DEVNULL,
                stdout=log_fh, stderr=subprocess.STDOUT,
                start_new_session=True, close_fds=True, env=env)
        finally:
            log_fh.close()
    except Exception as exc:  # noqa: BLE001 - mark failed, then report
        update_job(job_id, jobs_dir,
                   state="failed",
                   note=f"launcher failed to start: {exc}")
        raise RuntimeError(
            f"run_eval failed to start job {job_id}: {exc}") from exc
    update_job(job_id, jobs_dir, pid=proc.pid)
    return load_job(job_id, jobs_dir)


def _parse_created_at(created_at):
    try:
        return datetime.strptime(
            created_at, "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=timezone.utc).timestamp()
    except (ValueError, TypeError):
        return 0


def run_job(job_id, jobs_dir=None):
    """Launcher entry point: run one job's eval under ``rm run`` and
    record the outcome. Returns a process exit code (0 only when the
    eval ran and a results file with passed/total was recorded)."""
    try:
        job = load_job(job_id, jobs_dir)
    except ValueError:
        print(f"unknown job_id {job_id!r}", file=sys.stderr)
        return 2
    project_dir = validate_project(job["project"])
    update_job(job_id, jobs_dir, state="running", pid=os.getpid())
    print(f"job {job_id}: {job['project']} split={job['split']} "
          f"under rm run", flush=True)
    try:
        proc = subprocess.run(build_rm_command(job),
                              cwd=str(project_dir))
        rc = proc.returncode
    except Exception as exc:  # noqa: BLE001 - a failed spawn is a failed job
        update_job(job_id, jobs_dir, state="failed",
                   note=f"eval launcher failed: {exc}")
        return 1
    if rc != 0:
        update_job(job_id, jobs_dir, state="failed",
                   note=f"eval exited {rc} (see log)")
        return rc
    since = _parse_created_at(job.get("created_at"))
    results_file = find_results_file(project_dir, since)
    if results_file is None:
        update_job(job_id, jobs_dir, state="failed",
                   note="eval exited 0 but no results file appeared "
                        "in eval/runs")
        return 1
    try:
        data = json.loads(results_file.read_text(encoding="utf-8"))
        passed, total = int(data["passed"]), int(data["total"])
    except (ValueError, KeyError, OSError) as exc:
        update_job(job_id, jobs_dir, state="failed",
                   note=f"results file unreadable: {exc}")
        return 1
    update_job(job_id, jobs_dir, state="done", passed=passed, total=total,
               results_file=str(results_file))
    print(f"job {job_id}: done {passed}/{total} "
          f"({results_file})", flush=True)
    return 0


def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if len(argv) == 2 and argv[0] == "run":
        return run_job(argv[1])
    print("usage: python -m rawmcp.jobs run <job_id>", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

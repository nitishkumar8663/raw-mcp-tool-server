"""Review-job registry and detached launcher for the review tool.

Why this module exists: a local-model review takes minutes (model load
plus the review itself) and the MCP server is spawned per call, so
no in-memory state survives between a ``review`` call and a later
``review_status`` call. Job state therefore lives on disk as one
small JSON file per job in ``<project>/jobs/`` (git-ignored), written
atomically, reusing the eval-job registry in ``rawmcp.jobs``: the
same jobs directory, the same load/update helpers, a different job
id prefix (``review-``) and a ``kind`` field that says which tool
started the job.

``review`` never blocks: it validates the target, writes a ``queued``
job record, and spawns a detached launcher (a fresh Python process
running ``rawmcp.review_jobs:main`` with ``run <job_id>``) that runs
the review and updates the record to ``running`` / ``done`` /
``failed``. ``review_status`` only reads the record.

Resource manager: the launcher runs the reviewer directly, with NO
``rm run`` wrapper around it. The reviewer takes its own 20 GB
resource-manager lease before the model call (its own code acquires
and releases it), so wrapping it in a second lease would double
count the same GPU memory and could deadlock the queue. The
launcher passes ``--out`` so the review result is written to a
job-specific file the launcher can read even if stdout is lost.

Target rules (validated before any job is created, the same rule
for the stub and the live backend): the path is relative to the
Spark home directory, must stay inside it (no absolute path, no
``..``), and must exist; type ``repo`` needs a directory, the other
types need a file. Paths under ``team/bus/keys`` and ``*.key``
files are refused outright: a review sends file contents to the
model and writes a review log, and bus keys must never enter either.
Truth and image, when given, are relative paths under the Spark
home that must exist.

Only explicit calls start a job: nothing here auto-runs, schedules,
or retries.

Paths are overridable for tests via environment variables:
``MCP_JOBS_DIR``, ``MCP_SPARK_HOME``, ``MCP_REVIEWER_CLI``.
"""

import json
import os
import secrets
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from . import jobs

PROJECT_ROOT = jobs.PROJECT_ROOT
REVIEW_TYPES = ("article", "post", "comment", "repo")
REVIEWER_CLI_DEFAULT = str(jobs._spark_home() / "team" / "reviewer"
                         / "reviewer.py")
MAX_FINDINGS = 50


def _reviewer_cli():
    return os.environ.get("MCP_REVIEWER_CLI", REVIEWER_CLI_DEFAULT)


def _spark_home(spark_home=None):
    return jobs._spark_home(spark_home)


def validate_review_target(path, rtype, spark_home=None,
                           truth=None, image=None):
    """Check a review target. Returns the resolved target directory.
    Raises ValueError with a plain message for anything outside the
    rules (the server surfaces it as a -32002 tool failure)."""
    home = _spark_home(spark_home)
    if rtype not in REVIEW_TYPES:
        raise ValueError(f"unknown review type {rtype!r}")
    if not isinstance(path, str) or not path:
        raise ValueError(
            f"path must be a non-empty relative path, got {path!r}")
    if os.path.isabs(path):
        raise ValueError(
            f"path {path!r} must be a relative path under {home}")
    parts = PurePosixPath(path).parts
    if ".." in parts or "." in parts:
        raise ValueError(
            f"path {path!r} must not contain '.' or '..'")
    resolved = (home / path).resolve()
    if not resolved.is_relative_to(home.resolve()):
        raise ValueError(f"path {path!r} escapes {home}")
    keys_dir = home.resolve() / "team" / "bus" / "keys"
    if resolved == keys_dir or keys_dir in resolved.parents:
        raise ValueError(
            f"path {path!r} is under the bus keys directory")
    if resolved.suffix == ".key":
        raise ValueError(f"path {path!r} is a key file")
    if rtype == "repo":
        if not resolved.is_dir():
            raise ValueError(
                f"path {path!r} must be a directory for a repo review")
    else:
        if not resolved.is_file():
            raise ValueError(
                f"path {path!r} must be a file for a {rtype} review")
    for label, extra in (("truth", truth), ("image", image)):
        if extra is None:
            continue
        if not isinstance(extra, str) or not extra \
                or os.path.isabs(extra):
            raise ValueError(
                f"{label} {extra!r} must be a non-empty relative path")
        extra_parts = PurePosixPath(extra).parts
        if ".." in extra_parts or "." in extra_parts:
            raise ValueError(
                f"{label} {extra!r} must not contain '.' or '..'")
        extra_resolved = (home / extra).resolve()
        if not extra_resolved.is_relative_to(home.resolve()):
            raise ValueError(f"{label} {extra!r} escapes {home}")
        if not extra_resolved.is_file():
            raise ValueError(f"{label} {extra!r} does not exist")
    return resolved


def new_review_job_id():
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"review-{stamp}-{secrets.token_hex(3)}"


def create_review_job(rtype, path, truth=None, image=None,
                      description=None, jobs_dir=None):
    """Validate the target and write a queued job record. Returns
    the record. ``review_log`` is unknown until the review finishes;
    ``review_status`` reports it once the job is done."""
    resolved = validate_review_target(path, rtype, truth=truth,
                                      image=image)
    now = datetime.now(timezone.utc)
    job_id = new_review_job_id()
    job = {
        "job_id": job_id,
        "kind": "review",
        "type": rtype,
        "path": path,
        "resolved_path": str(resolved),
        "truth": truth,
        "image": image,
        "description": description,
        "state": "queued",
        "created_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "review_log": None,
        "log_path": str(jobs._jobs_dir(jobs_dir) / f"{job_id}.log"),
        "result_path": str(jobs._jobs_dir(jobs_dir)
                           / f"{job_id}.result.json"),
        "pid": None,
        "verdict": None,
        "findings_total": None,
        "findings": None,
        "note": None,
    }
    jobs._write_job(job, jobs_dir)
    return job


def build_reviewer_command(job):
    """The exact argv the launcher runs: the reviewer directly, no rm
    wrapper (it takes its own lease)."""
    command = [sys.executable, _reviewer_cli(), "review",
               "--type", job["type"],
               "--path", job["resolved_path"],
               "--out", job["result_path"]]
    if job.get("truth"):
        command += ["--truth",
                    str(_spark_home() / job["truth"])]
    if job.get("image"):
        command += ["--image",
                    str(_spark_home() / job["image"])]
    if job.get("description"):
        command += ["--description", job["description"]]
    return command


def spawn_review_launcher(job_id, jobs_dir=None):
    """Spawn the detached launcher for a queued review job and
    return immediately. On spawn failure the job is marked failed
    and the error is raised (the server answers -32002)."""
    job = jobs.load_job(job_id, jobs_dir)
    log_path = Path(job["log_path"])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONPATH=str(PROJECT_ROOT))
    try:
        log_fh = open(log_path, "a", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                [sys.executable, "-c",
                 "import sys; from rawmcp.review_jobs import main; "
                 "raise SystemExit(main())",
                 "run", job_id],
                cwd=str(PROJECT_ROOT), stdin=subprocess.DEVNULL,
                stdout=log_fh, stderr=subprocess.STDOUT,
                start_new_session=True, close_fds=True, env=env)
        finally:
            log_fh.close()
    except Exception as exc:  # noqa: BLE001 - mark failed, then report
        jobs.update_job(job_id, jobs_dir,
                        state="failed",
                        note=f"launcher failed to start: {exc}")
        raise RuntimeError(
            f"review failed to start job {job_id}: {exc}") from exc
    jobs.update_job(job_id, jobs_dir, pid=proc.pid)
    return jobs.load_job(job_id, jobs_dir)


def run_review_job(job_id, jobs_dir=None):
    """Launcher entry point: run one review under the reviewer and record
    the outcome. Returns a process exit code (0 only when the review
    ran and a result file with a verdict was recorded). The reviewer exit
    0 is PASS and 1 is FAIL: both are a completed review. Exit 2 is
    an error (bad args, missing files, model unreachable): the job
    fails, and a gate that cannot run is a closed gate."""
    try:
        job = jobs.load_job(job_id, jobs_dir)
    except ValueError:
        print(f"unknown job_id {job_id!r}", file=sys.stderr)
        return 2
    jobs.update_job(job_id, jobs_dir, state="running", pid=os.getpid())
    print(f"job {job_id}: {job['type']} review of {job['path']} "
          f"under the reviewer", flush=True)
    try:
        proc = subprocess.run(build_reviewer_command(job),
                              cwd=str(_spark_home()))
    except Exception as exc:  # noqa: BLE001 - a failed spawn is a failed job
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"review launcher failed: {exc}")
        return 1
    if proc.returncode not in (0, 1):
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"reviewer exited {proc.returncode} "
                             "(see log)")
        return 1
    try:
        result = json.loads(
            Path(job["result_path"]).read_text(encoding="utf-8"))
        verdict = str(result["verdict"])
        findings = result.get("findings") or []
    except (ValueError, KeyError, OSError) as exc:
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"review result unreadable: {exc}")
        return 1
    if verdict not in ("PASS", "FAIL"):
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"review result has no verdict: {verdict}")
        return 1
    jobs.update_job(
        job_id, jobs_dir, state="done", verdict=verdict,
        findings_total=len(findings),
        findings=findings[:MAX_FINDINGS],
        review_log=result.get("review_log"))
    print(f"job {job_id}: done {verdict} "
          f"({len(findings)} findings)", flush=True)
    return 0


def review_public_summary(job, backend):
    """The review_status payload: same keys for live and stub, nulls
    where a value does not apply yet."""
    findings = job.get("findings")
    total = job.get("findings_total")
    return {
        "backend": backend,
        "job_id": job["job_id"],
        "state": job["state"],
        "type": job.get("type"),
        "path": job.get("path"),
        "verdict": job.get("verdict"),
        "findings_total": total,
        "findings": findings,
        "findings_truncated": (total is not None and findings is not None
                               and total > len(findings)),
        "review_log": job.get("review_log"),
        "log_path": job.get("log_path"),
        "note": job.get("note"),
    }


def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if len(argv) == 2 and argv[0] == "run":
        return run_review_job(argv[1])
    print("usage: python -m rawmcp.review_jobs run <job_id>",
          file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

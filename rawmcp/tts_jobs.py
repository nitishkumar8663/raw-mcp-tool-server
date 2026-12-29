"""TTS-job registry and detached launcher for the tts tools.

Why this module exists: synthesising even a short text takes tens
of seconds on the box (the service reports its last synthesis at
about 25 s), and a long text takes minutes, while the MCP server is
spawned per call. Job state therefore lives on disk as one small
JSON file per job in ``<project>/jobs/`` (git-ignored), written
atomically, reusing the eval-job registry in ``rawmcp.jobs``: the
same jobs directory, the same load/update helpers, a different job
id prefix (``tts-``) and a ``kind`` field that says which tool
started the job.

``tts_synthesise`` never blocks: it validates the text, writes a
``queued`` job record, and spawns a detached launcher (a fresh
Python process running ``rawmcp.tts_jobs:main`` with ``run
<job_id>``) that POSTs to the TTS service and writes the WAV file,
then updates the record to ``running`` / ``done`` / ``failed``.
``tts_status`` only reads the record.

Shape decision: the tool returns a WAV file path on the box, not
audio bytes and not base64. A 30 s clip at 24 kHz 16-bit mono is
about 1.4 MB, about 1.9 MB as base64: far too large for a JSON-RPC
text result over stdio, and the caller that wants the audio (the
morning brief, a voice note) runs on the box or fetches the file
over the existing SSH route anyway. The file lands in
``team/tts/out/``, next to the brief chunk files, named after the
job id. The service already holds its own 8 GB resource-manager
lease while the model is resident, so the launcher takes no lease
of its own.

Only the default voice is offered: that is the brief voice, and the
batch-4 scope names default only. A speaker outside that is a
validation error, not a silent substitution.

Only explicit calls start a job: nothing here auto-runs, schedules,
or retries.

Paths are overridable for tests via environment variables:
``MCP_JOBS_DIR``, ``MCP_SPARK_HOME``, ``MCP_TTS_OUT_DIR``.
"""

import json
import os
import secrets
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from . import jobs

PROJECT_ROOT = jobs.PROJECT_ROOT
TTS_SPEAKERS = ("default",)
TTS_TIMEOUT_S = 900
SAMPLE_RATE = 24000


def _tts_out_dir():
    return Path(os.environ.get(
        "MCP_TTS_OUT_DIR",
        str(jobs._spark_home() / "team" / "tts" / "out")))


def new_tts_job_id():
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"tts-{stamp}-{secrets.token_hex(3)}"


def create_tts_job(text, speaker="default", tts_url=None, jobs_dir=None):
    """Validate the text and speaker and write a queued job record.
    Returns the record. ``out_path`` is the WAV file the launcher
    will write; ``tts_status`` reports it once the job is done."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError("text must be a non-empty string")
    if speaker not in TTS_SPEAKERS:
        raise ValueError(f"speaker must be one of {list(TTS_SPEAKERS)}, "
                         f"got {speaker!r}")
    now = datetime.now(timezone.utc)
    job_id = new_tts_job_id()
    out_dir = _tts_out_dir()
    job = {
        "job_id": job_id,
        "kind": "tts",
        "text": text,
        "speaker": speaker,
        "tts_url": tts_url or "http://127.0.0.1:18793",
        "state": "queued",
        "created_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "out_path": str(out_dir / f"{job_id}.wav"),
        "log_path": str(jobs._jobs_dir(jobs_dir) / f"{job_id}.log"),
        "pid": None,
        "audio_seconds": None,
        "synth_seconds": None,
        "sample_rate": SAMPLE_RATE,
        "note": None,
    }
    jobs._write_job(job, jobs_dir)
    return job


def spawn_tts_launcher(job_id, jobs_dir=None):
    """Spawn the detached launcher for a queued TTS job and return
    immediately. On spawn failure the job is marked failed and the
    error is raised (the server answers -32002)."""
    job = jobs.load_job(job_id, jobs_dir)
    log_path = Path(job["log_path"])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONPATH=str(PROJECT_ROOT))
    try:
        log_fh = open(log_path, "a", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                [sys.executable, "-c",
                 "import sys; from rawmcp.tts_jobs import main; "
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
            f"tts_synthesise failed to start job {job_id}: {exc}") from exc
    jobs.update_job(job_id, jobs_dir, pid=proc.pid)
    return jobs.load_job(job_id, jobs_dir)


def _header_seconds(headers, name):
    try:
        return float(headers.get(name))
    except (TypeError, ValueError):
        return None


def run_tts_job(job_id, jobs_dir=None):
    """Launcher entry point: synthesise one job's text and write the
    WAV file. Returns a process exit code (0 only when the audio was
    written). A non-2xx answer or a transport failure fails the job
    with the status and the first 200 chars of the body in the note;
    no partial file is left behind."""
    try:
        job = jobs.load_job(job_id, jobs_dir)
    except ValueError:
        print(f"unknown job_id {job_id!r}", file=sys.stderr)
        return 2
    jobs.update_job(job_id, jobs_dir, state="running", pid=os.getpid())
    print(f"job {job_id}: synthesising {len(job['text'])} chars "
          f"with {job['speaker']}", flush=True)
    out_path = Path(job["out_path"])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({
        "text": job["text"], "speaker": job["speaker"], "style": "",
        "temperature": 0.6}).encode()
    req = urllib.request.Request(
        job["tts_url"].rstrip("/") + "/synthesise", data=payload,
        method="POST")
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=TTS_TIMEOUT_S) as resp:
            audio = resp.read()
            audio_seconds = _header_seconds(resp.headers,
                                            "X-Audio-Seconds")
            synth_seconds = _header_seconds(resp.headers,
                                            "X-Synth-Seconds")
            status = resp.status
    except urllib.error.HTTPError as exc:
        detail = exc.read()[:200].decode("utf-8", "replace") \
            if exc.fp is not None else ""
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"tts service answered {exc.code}: {detail}")
        return 1
    except Exception as exc:  # noqa: BLE001 - a failed call is a failed job
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"tts call failed: {exc}")
        return 1
    if status != 200 or not audio:
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"tts service answered {status} with no audio")
        return 1
    try:
        fd, tmp_name = tempfile.mkstemp(dir=str(out_path.parent),
                                        suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(audio)
            os.replace(tmp_name, out_path)
        except OSError:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    except OSError as exc:
        jobs.update_job(job_id, jobs_dir, state="failed",
                        note=f"could not write {out_path}: {exc}")
        return 1
    jobs.update_job(job_id, jobs_dir, state="done",
                    audio_seconds=audio_seconds,
                    synth_seconds=synth_seconds)
    print(f"job {job_id}: done {audio_seconds} s of audio "
          f"({out_path})", flush=True)
    return 0


def tts_public_summary(job, backend):
    """The tts_status payload: same keys for live and stub, nulls
    where a value does not apply yet."""
    return {
        "backend": backend,
        "job_id": job["job_id"],
        "state": job["state"],
        "out_path": job.get("out_path"),
        "audio_seconds": job.get("audio_seconds"),
        "synth_seconds": job.get("synth_seconds"),
        "sample_rate": job.get("sample_rate"),
        "log_path": job.get("log_path"),
        "note": job.get("note"),
    }


def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if len(argv) == 2 and argv[0] == "run":
        return run_tts_job(argv[1])
    print("usage: python -m rawmcp.tts_jobs run <job_id>",
          file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

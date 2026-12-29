"""TTS jobs: validation, launcher outcomes, public summary.

The launcher tests POST to a fake in-thread HTTP server that
answers /synthesise with WAV bytes and the X-Audio-Seconds /
X-Synth-Seconds headers, or with a 500, so no model is loaded.
"""

import os
import tempfile
import threading
import time
import unittest
import unittest.mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from rawmcp import jobs, tts_jobs

WAV_BYTES = b"RIFF" + b"\x00" * 100


def _make_server(status=200, body=WAV_BYTES, headers=None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(length)
            self.send_response(status)
            for key, value in (headers or {}).items():
                self.send_header(key, value)
            self.send_header("Content-Type", "audio/wav")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


class TestCreateTtsJob(unittest.TestCase):
    def test_bad_speaker_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            with unittest.mock.patch.dict(
                    os.environ, {"MCP_JOBS_DIR": str(jobs_dir)}):
                with self.assertRaises(ValueError):
                    tts_jobs.create_tts_job("hello", speaker="Kavya")

    def test_empty_text_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            with unittest.mock.patch.dict(
                    os.environ, {"MCP_JOBS_DIR": str(jobs_dir)}):
                with self.assertRaises(ValueError):
                    tts_jobs.create_tts_job("   ")


class TestRunTtsJob(unittest.TestCase):
    def test_done_writes_wav_and_seconds(self):
        server, url = _make_server(headers={
            "X-Audio-Seconds": "1.50", "X-Synth-Seconds": "2.00"})
        try:
            with tempfile.TemporaryDirectory() as tmp:
                jobs_dir = Path(tmp) / "jobs"
                out_dir = Path(tmp) / "out"
                env = {"MCP_JOBS_DIR": str(jobs_dir),
                       "MCP_TTS_OUT_DIR": str(out_dir)}
                with unittest.mock.patch.dict(os.environ, env):
                    job = tts_jobs.create_tts_job(
                        "Hello there", tts_url=url)
                    code = tts_jobs.run_tts_job(job["job_id"])
                    record = jobs.load_job(job["job_id"])
                self.assertEqual(code, 0)
                self.assertEqual(record["state"], "done")
                self.assertEqual(record["audio_seconds"], 1.5)
                self.assertEqual(record["synth_seconds"], 2.0)
                self.assertEqual(record["sample_rate"], 24000)
                self.assertTrue(Path(record["out_path"]).is_file())
                self.assertEqual(
                    Path(record["out_path"]).read_bytes(), WAV_BYTES)
        finally:
            server.shutdown()
            server.server_close()

    def test_server_error_fails_job(self):
        server, url = _make_server(status=500, body=b"overloaded")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                jobs_dir = Path(tmp) / "jobs"
                out_dir = Path(tmp) / "out"
                env = {"MCP_JOBS_DIR": str(jobs_dir),
                       "MCP_TTS_OUT_DIR": str(out_dir)}
                with unittest.mock.patch.dict(os.environ, env):
                    job = tts_jobs.create_tts_job(
                        "Hello there", tts_url=url)
                    code = tts_jobs.run_tts_job(job["job_id"])
                    record = jobs.load_job(job["job_id"])
                self.assertEqual(code, 1)
                self.assertEqual(record["state"], "failed")
                self.assertIn("500", record["note"])
                self.assertFalse(Path(record["out_path"]).exists())
        finally:
            server.shutdown()
            server.server_close()

    def test_unknown_job_returns_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs_dir = Path(tmp) / "jobs"
            with unittest.mock.patch.dict(
                    os.environ, {"MCP_JOBS_DIR": str(jobs_dir)}):
                self.assertEqual(
                    tts_jobs.run_tts_job("tts-no-such"), 2)

    def test_spawned_launcher_reaches_done(self):
        server, url = _make_server(headers={
            "X-Audio-Seconds": "1.50", "X-Synth-Seconds": "2.00"})
        try:
            with tempfile.TemporaryDirectory() as tmp:
                jobs_dir = Path(tmp) / "jobs"
                out_dir = Path(tmp) / "out"
                env = {"MCP_JOBS_DIR": str(jobs_dir),
                       "MCP_TTS_OUT_DIR": str(out_dir)}
                with unittest.mock.patch.dict(os.environ, env):
                    job = tts_jobs.create_tts_job(
                        "Hello there", tts_url=url)
                    tts_jobs.spawn_tts_launcher(job["job_id"])
                    deadline = time.time() + 30
                    record = jobs.load_job(job["job_id"])
                    while record["state"] in ("queued", "running") \
                            and time.time() < deadline:
                        time.sleep(0.5)
                        record = jobs.load_job(job["job_id"])
                self.assertEqual(record["state"], "done")
                self.assertEqual(record["audio_seconds"], 1.5)
        finally:
            server.shutdown()
            server.server_close()


class TestTtsSummary(unittest.TestCase):
    def test_queued_summary_nulls(self):
        record = {
            "job_id": "tts-x", "kind": "tts", "state": "queued",
            "out_path": "/tmp/tts-x.wav", "audio_seconds": None,
            "synth_seconds": None, "sample_rate": 24000,
            "log_path": "/tmp/tts-x.log", "note": None,
        }
        summary = tts_jobs.tts_public_summary(record, "live")
        self.assertEqual(summary["state"], "queued")
        self.assertIsNone(summary["audio_seconds"])
        self.assertEqual(summary["sample_rate"], 24000)


if __name__ == "__main__":
    unittest.main()

"""Task bus send and poll.

Covers what the wire tests cannot: the signed send against a
scratch bus directory (the envelope verifies against the scratch
sender key with the shared bus_auth module), daily sequence
numbering, fail-closed behaviour without a key, the private-key
rejection, and the outbox poll (newest first, body cap, skipped
files). The send tests need the real shared bus_auth module, so
they skip when it is not at its canonical path and MCP_BUS_AUTH
does not point at one.
"""

import json
import os
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from rawmcp import bus as bus_mod
from rawmcp.backend import StubBackend

REAL_AUTH = Path.home() / "spark" / "agentic-projects" \
    / "project-07-inter-agent-sanitization-proxy" / "guard" \
    / "bus_auth.py"


def _auth_available():
    return REAL_AUTH.is_file() or bool(os.environ.get("MCP_BUS_AUTH"))


def _scratch_bus(directory, with_key=True):
    base = Path(directory) / "bus"
    (base / "inbox").mkdir(parents=True)
    (base / "outbox").mkdir(parents=True)
    if with_key:
        (base / "keys").mkdir(parents=True)
        (base / "keys" / "agent-a.key").write_text("ab" * 32 + "\n",
                                                encoding="utf-8")
    return base


def _write_outbox(base, name, envelope):
    path = base / "outbox" / name
    path.write_text(json.dumps(envelope, indent=2) + "\n",
                    encoding="utf-8")
    return path


class TestPollOutbox(unittest.TestCase):
    def test_newest_first_and_total(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = _scratch_bus(tmp)
            _write_outbox(base, "msg-20261202-001.json", {
                "id": "msg-20261202-001", "from": "coordinator",
                "to": "agent-a", "task": "Older", "body": "old",
                "sent_utc": "2026-12-02T10:00:00Z", "reply_to": None,
                "needs_owner": False})
            _write_outbox(base, "msg-20261203-001.json", {
                "id": "msg-20261203-001", "from": "coordinator",
                "to": "agent-a", "task": "Newer", "body": "new",
                "sent_utc": "2026-12-03T10:00:00Z",
                "reply_to": "msg-20261202-001", "needs_owner": True})
            items, total, note = bus_mod.poll_outbox(base, limit=10)
            self.assertEqual(total, 2)
            self.assertIsNone(note)
            self.assertEqual([i["id"] for i in items],
                             ["msg-20261203-001", "msg-20261202-001"])
            self.assertTrue(items[0]["needs_owner"])

    def test_body_cap_and_skipped_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = _scratch_bus(tmp)
            _write_outbox(base, "msg-20261203-001.json", {
                "id": "msg-20261203-001", "from": "coordinator",
                "to": "agent-a", "task": "Long", "body": "z" * 2500,
                "sent_utc": "2026-12-03T10:00:00Z", "reply_to": None,
                "needs_owner": False})
            (base / "outbox" / "broken.json").write_text(
                "{not json", encoding="utf-8")
            items, total, note = bus_mod.poll_outbox(base, limit=10)
            self.assertEqual(total, 1)
            self.assertTrue(items[0]["truncated"])
            self.assertEqual(len(items[0]["body"]),
                             bus_mod.MAX_POLL_BODY)
            self.assertIn("1 outbox file(s) skipped", note)

    def test_missing_outbox_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(RuntimeError):
                bus_mod.poll_outbox(Path(tmp) / "no-bus", limit=10)


@unittest.skipUnless(_auth_available(),
                     "shared bus_auth module not available")
class TestSendMessage(unittest.TestCase):
    def test_signed_envelope_verifies(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = _scratch_bus(tmp)
            auth = bus_mod._load_bus_auth()
            keys = auth.load_keys(str(base / "keys"))
            message_id, file_path = bus_mod.send_message(
                base, "coordinator", "Check the bus", "Is the bus live?",
                needs_owner=False)
            self.assertTrue(message_id.startswith("msg-"))
            envelope = json.loads(Path(file_path).read_text(
                encoding="utf-8"))
            self.assertEqual(envelope["from"], "agent-a")
            self.assertEqual(envelope["to"], "coordinator")
            self.assertEqual(envelope["needs_owner"], False)
            self.assertEqual(auth.verify_envelope(envelope, keys),
                             "agent-a")

    def test_daily_sequence_increments(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = _scratch_bus(tmp)
            first, _ = bus_mod.send_message(base, "coordinator", "One", "1")
            second, _ = bus_mod.send_message(base, "coordinator", "Two", "2")
            self.assertNotEqual(first, second)
            self.assertTrue(first.endswith("-001"))
            self.assertTrue(second.endswith("-002"))

    def test_missing_key_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = _scratch_bus(tmp, with_key=False)
            with self.assertRaises(RuntimeError):
                bus_mod.send_message(base, "coordinator", "One", "1")
            self.assertEqual(list((base / "inbox").iterdir()), [])

    def test_private_key_body_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = _scratch_bus(tmp)
            with self.assertRaises(RuntimeError):
                bus_mod.send_message(
                    base, "coordinator", "Keys",
                    "here is -----BEGIN RSA PRIVATE KEY----- data")
            self.assertEqual(list((base / "inbox").iterdir()), [])


class TestStubBus(unittest.TestCase):
    def test_stub_send_shape(self):
        stub = StubBackend()
        payload = stub.bus_send("coordinator", "Check the bus",
                                "Is the bus live?")
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["id"], "msg-20261203-001")
        self.assertTrue(payload["signed"])
        self.assertEqual(payload["needs_owner"], True)

    def test_stub_send_wrong_recipient(self):
        stub = StubBackend()
        with self.assertRaises(ValueError):
            stub.bus_send("agent-b", "Hi", "hello")

    def test_stub_send_private_key_rejected(self):
        stub = StubBackend()
        with self.assertRaises(RuntimeError):
            stub.bus_send("coordinator", "Keys",
                          "-----BEGIN RSA PRIVATE KEY-----")

    def test_stub_poll_shape_and_limit(self):
        stub = StubBackend()
        payload = stub.bus_poll()
        self.assertEqual(payload["backend"], "stub")
        self.assertEqual(payload["total"], 2)
        self.assertEqual(payload["messages"][0]["id"],
                         "msg-20261203-002")
        limited = stub.bus_poll(limit=1)
        self.assertEqual(len(limited["messages"]), 1)
        self.assertTrue(limited["truncated"])


if __name__ == "__main__":
    unittest.main()

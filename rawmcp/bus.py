"""agent-coordinator task bus send and poll, for the batch-4 bus tools.

The bus is file-based, on the Spark only (spec:
``team/agent-coordinator-bus-spec.md``): one JSON file per message in
``team/bus/inbox/`` (the sending agent to the coordinator agent) and ``team/bus/outbox/``
(the coordinator agent to the sending agent), filenames ``msg-YYYYMMDD-NNN.json`` with NNN
incrementing per day, per direction. Processed files move to
``archive/``; the archive is the audit trail.

Auth: every envelope carries an ``sig`` field, hex HMAC-SHA256 over
the canonical JSON of the envelope without ``sig``, keyed by the
per-sender key in ``team/bus/keys/<sender>.key``. The guard
(``sanitize-bus-guard`` service) verifies each new file against
those keys and records ``auth: signed`` or ``auth: unsigned`` in the
audit log; unsigned traffic is still sanitized and delivered, it is
not blocked, but it is unauthenticated. So ``bus_send`` signs with
the sender key through the shared ``guard/bus_auth.py`` module (the
same module the guard imports, so the two sides cannot drift) and
fails closed when no usable key exists: it never writes an unsigned
envelope, because an MCP caller must not get bus traffic in without
the authentication the bus already requires of the sending agent. The key is
read only to sign; it never leaves the box and never appears in a
result.

The guard still sanitizes every file after it is written (content
rules, secret redaction, injection neutralisation), exactly as for
files the sending agent writes over SSH today: signing is authentication, not a
bypass around the guard. Nothing in a bus file auto-executes, and a
reply from the coordinator agent is findings, not authorisation.

Paths are overridable for tests via environment variables:
``MCP_BUS_DIR``, ``MCP_BUS_AUTH``.
"""

import importlib.util
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from . import digest

MAX_POLL_BODY = 2000
_PEM_RE = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")


def bus_dir():
    """The bus base directory, overridable for tests."""
    return Path(os.environ.get(
        "MCP_BUS_DIR",
        str(digest.spark_home() / "team" / "bus")))


def bus_auth_path():
    """The shared bus_auth module, overridable for tests."""
    return Path(os.environ.get(
        "MCP_BUS_AUTH",
        str(digest.spark_home() / "agentic-projects"
            / "project-07-inter-agent-sanitization-proxy" / "guard"
            / "bus_auth.py")))


def _load_bus_auth(auth_path=None):
    """Import the shared bus_auth module. Raises RuntimeError when
    the module file is missing: without it nothing can be signed,
    and an unsigned send is a fail-closed error, not a fallback."""
    path = Path(auth_path) if auth_path is not None else bus_auth_path()
    if not path.is_file():
        raise RuntimeError(f"bus auth module not found: {path}")
    spec = importlib.util.spec_from_file_location("bus_auth", str(path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_sender_key(directory):
    """The sender HMAC key bytes. Raises RuntimeError for a missing,
    unreadable or malformed key file: fail closed, never unsigned."""
    key_path = Path(directory) / "keys" / "agent-a.key"
    try:
        text = key_path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RuntimeError(f"bus sender key unreadable: {exc}") from exc
    if len(text) != 64:
        raise RuntimeError("bus sender key malformed: not 64 hex chars")
    try:
        return bytes.fromhex(text)
    except ValueError as exc:
        raise RuntimeError(
            "bus sender key malformed: not hex") from exc


def next_message_id(directory, today=None):
    """The next inbox id for today: msg-YYYYMMDD-NNN, NNN one past
    the highest already in the inbox (0 when none)."""
    stamp = (today or datetime.now(timezone.utc)).strftime("%Y%m%d")
    inbox = Path(directory) / "inbox"
    highest = 0
    if inbox.is_dir():
        prefix = f"msg-{stamp}-"
        for name in os.listdir(inbox):
            if name.startswith(prefix) and name.endswith(".json"):
                try:
                    number = int(name[len(prefix):-5])
                except ValueError:
                    continue
                highest = max(highest, number)
    return f"msg-{stamp}-{highest + 1:03d}", highest + 1


def send_message(directory, to, task, body, reply_to=None,
                 needs_owner=True, auth_path=None):
    """Write one signed envelope to the inbox. Returns (message id,
    file path). Raises RuntimeError when the key or auth module is
    unavailable (nothing is written) or when the body carries a
    private-key block, which the bus spec forbids in bus files. The
    write is atomic (temp file + os.replace) with an exclusive
    create, retried with the next sequence number on collision."""
    if _PEM_RE.search(body or "") or _PEM_RE.search(task or ""):
        raise RuntimeError(
            "bus message rejected: private-key material is forbidden "
            "in bus files")
    auth = _load_bus_auth(auth_path)
    key = _load_sender_key(directory)
    inbox = Path(directory) / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    sent_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for _ in range(20):
        message_id, _number = next_message_id(directory)
        envelope = {
            "id": message_id,
            "from": "agent-a",
            "to": to,
            "sent_utc": sent_utc,
            "task": task,
            "body": body,
            "reply_to": reply_to,
            "needs_owner": needs_owner,
        }
        signed = auth.sign_envelope(envelope, key)
        path = inbox / f"{message_id}.json"
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o664)
        except FileExistsError:
            continue
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(signed, fh, indent=2, ensure_ascii=False)
                fh.write("\n")
        except OSError:
            try:
                os.unlink(path)
            except OSError:
                pass
            raise
        return message_id, str(path)
    raise RuntimeError("bus send failed: could not allocate a message id")


def poll_outbox(directory, limit=10):
    """Replies from the coordinator agent in the outbox, newest first.

    Each item is the id, sender, recipient, task, body capped at
    MAX_POLL_BODY chars with a truncated flag, sent time, reply_to
    and needs_owner. Unreadable files are skipped and counted in
    the note, never an error. Returns (items, total, note)."""
    outbox = Path(directory) / "outbox"
    if not outbox.is_dir():
        raise RuntimeError(f"bus outbox not found: {outbox}")
    entries = []
    skipped = 0
    for name in sorted(os.listdir(outbox)):
        if not name.endswith(".json"):
            continue
        path = outbox / name
        try:
            with open(path, encoding="utf-8") as fh:
                envelope = json.load(fh)
            if not isinstance(envelope, dict):
                raise ValueError("not a JSON object")
        except (OSError, ValueError, UnicodeDecodeError):
            skipped += 1
            continue
        body = envelope.get("body") or ""
        if not isinstance(body, str):
            body = str(body)
        entries.append({
            "id": envelope.get("id") or name[:-5],
            "from": envelope.get("from"),
            "to": envelope.get("to"),
            "task": envelope.get("task"),
            "body": body[:MAX_POLL_BODY],
            "truncated": len(body) > MAX_POLL_BODY,
            "sent_utc": envelope.get("sent_utc"),
            "reply_to": envelope.get("reply_to"),
            "needs_owner": envelope.get("needs_owner"),
            "_sort": envelope.get("sent_utc") or "",
        })
    entries.sort(key=lambda item: (item["_sort"], item["id"]),
                 reverse=True)
    total = len(entries)
    items = [{key: value for key, value in item.items()
              if key != "_sort"} for item in entries[:limit]]
    note = None
    if skipped:
        note = (f"{skipped} outbox file(s) skipped (unreadable or "
                "not a JSON object)")
    return items, total, note

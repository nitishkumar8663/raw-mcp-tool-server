"""Session-start memory bundle and dreaming status collectors.

Two read-only collectors for the batch-4 tools:

* ``loading_memory``: the session-start bundle. The memory index is
  the durable-facts file rebuilt nightly by the dreaming pass
  (``services/memory-service/top-layer-seed.md``: its own header says
  it loads at the start of every session), plus the most recently
  stored records from the memory store SQLite file and the notes
  list. This is not a duplicate of ``memory_notes``: that tool lists
  notes only, with no index and no records. All live records
  currently carry salience 5 (verified 2026-12-03: every row in the
  store has salience 5), so there is no high-salience filter to
  apply; the index file is the high-salience bundle, and records are
  newest first.
* ``dreaming_status``: the nightly dreaming pass (02:00 cron, under
  the Durable Agent State Machine wrapper) parsed from its
  append-only log, reusing the digest dreaming parser. Unlike
  ``box_digest``, which reports dreaming as one section among four
  since a timestamp, this answers "what happened in the last pass".

Both collectors are live local reads and never fall back to the
stub on the live path: a missing source reports empty with a note,
never an error and never stub data.
"""

import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from . import digest

DEFAULT_LIMIT = 10
MAX_LIMIT = 20
MAX_INDEX_CHARS = 20000
MAX_RECORD_TEXT = 500
DREAMING_SCHEDULE = "02:00 UTC daily (cron)"
_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)


def memory_index_path():
    """The session-start memory index file, overridable for tests."""
    return Path(os.environ.get(
        "MCP_MEMORY_INDEX",
        str(digest.spark_home() / "services" / "memory-service"
            / "top-layer-seed.md")))


def read_index(index_path=None):
    """Read the memory index file. Returns (text, updated, note):
    text is None when the file is missing or unreadable, and note
    names the path."""
    path = Path(index_path) if index_path is not None \
        else memory_index_path()
    if not path.is_file():
        return None, None, f"memory index not found: {path}"
    try:
        text = path.read_text(encoding="utf-8")
        updated = digest.format_ts(datetime.fromtimestamp(
            path.stat().st_mtime, tz=timezone.utc))
    except OSError as exc:
        return None, None, f"memory index unreadable: {exc}"
    truncated = False
    if len(text) > MAX_INDEX_CHARS:
        text = text[:MAX_INDEX_CHARS]
        truncated = True
    return {"path": str(path), "updated": updated, "text": text,
            "truncated": truncated}, updated, None


def collect_recent_records(db_path=None, limit=DEFAULT_LIMIT):
    """Newest memory records first, from the store SQLite file.

    Read-only (``mode=ro``). Each item is the id, title, text capped
    at MAX_RECORD_TEXT chars with a truncated flag, salience, and
    time. Returns (items, total, note)."""
    path = Path(db_path) if db_path is not None else digest.memory_db_path()
    if not path.is_file():
        return [], 0, f"memory store not found: {path}"
    try:
        db = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    except sqlite3.Error as exc:
        return [], 0, f"memory store unreadable: {exc}"
    try:
        total = db.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        rows = db.execute(
            "SELECT id, title, text, salience, valid_from FROM records "
            "ORDER BY valid_from DESC LIMIT ?",
            (limit,)).fetchall()
    except sqlite3.Error as exc:
        return [], 0, f"memory store unreadable: {exc}"
    finally:
        db.close()
    items = []
    for record_id, title, text, salience, at in rows:
        text = text or ""
        truncated = len(text) > MAX_RECORD_TEXT
        items.append({"id": record_id, "title": title,
                      "text": text[:MAX_RECORD_TEXT],
                      "truncated": truncated,
                      "salience": salience, "at": at})
    return items, total, None


def build_dreaming_status(limit=3, log_path=None):
    """Latest and recent dreaming passes from the dreaming log.

    Returns the log path, the daily schedule, the latest pass (or
    None when no pass has ever run), and the recent passes newest
    first with a total and a truncated flag."""
    path = Path(log_path) if log_path is not None \
        else digest.dream_log_path()
    section = digest.collect_dreaming(path, _EPOCH, limit)
    items = section["items"]
    return {
        "log_path": str(path),
        "schedule": DREAMING_SCHEDULE,
        "latest": items[0] if items else None,
        "passes": items,
        "total": section["total"],
        "truncated": section["truncated"],
        "note": section["note"],
    }

"""box_digest collectors: what changed on the box since a timestamp.

Four read-only sections, each newest first, bounded, with a total and
a truncated flag. A section with no source or nothing changed reports
empty with a note, never an error:

* commits: ``git log`` on the private Spark repo (the Spark home
  directory) since the timestamp. Each item is the full hash, the
  committer date, the subject, and how many files the commit touched.
* evals: frozen-eval results files (``eval/runs/results-*.json``)
  under the allowlisted project roots, picked by file mtime. Each
  item is the project, split, pass/total, verdict, run time, and the
  frozen SHA-256 from the project's ``eval/FROZEN.md`` (null when the
  project has no freeze record).
* memory: new records and notes from the memory store SQLite file,
  read with ``mode=ro`` so the call can never write. Each item is the
  id, kind (record or note), title, first line of text, and time.
  Comparison is on the stored ISO 8601 UTC strings (the ingest
  writes ``valid_from`` / ``updated`` as ``...Z`` timestamps, so
  string order is time order); rows with no timestamp are skipped.
* dreaming: runs of the nightly dreaming pass (02:00 cron) parsed
  from its append-only log. Each item is one pass: run id, start,
  whether it reached the done marker, and its log lines (capped).

Timestamps: ``parse_since`` accepts ISO 8601 (date-only, or datetime
with a ``T``, optional seconds and fraction, ``Z`` or a numeric
offset). A naive timestamp means UTC. Anything else raises
ValueError; the backend turns that into a -32602 validation error.
Omitting the timestamp means 24 hours ago.
"""

import json
import os
import re
import sqlite3
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import jobs

DEFAULT_LIMIT = 10
MAX_LIMIT = 50
MAX_LINES_PER_DREAM_RUN = 20

_TIMESTAMP_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)\s?(.*)$")
_FROZEN_SHA_RE = re.compile(r"([0-9a-f]{64})")
_RUN_ID_RE = re.compile(r"\(durable run (dream-[0-9-]+)\)")


def spark_home():
    """The Spark home directory, overridable for tests."""
    return Path(os.environ.get("MCP_SPARK_HOME",
                               str(Path.home() / "spark")))


def memory_db_path():
    """The memory store SQLite file, overridable for tests."""
    return Path(os.environ.get(
        "MCP_MEMORY_DB",
        str(Path.home() / "memory-store" / "memory.db")))


def dream_log_path():
    """The nightly dreaming pass log, overridable for tests."""
    return Path(os.environ.get(
        "MCP_DREAM_LOG",
        str(Path.home() / "memory-store" / "dream.log")))


def parse_since(value):
    """Parse an ISO 8601 timestamp into an aware UTC datetime.

    Raises ValueError for anything that is not one. A naive value
    means UTC; a date-only value means midnight UTC that day.
    """
    if not isinstance(value, str) or not value.strip():
        raise ValueError("not a valid ISO 8601 timestamp")
    text = value.strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("not a valid ISO 8601 timestamp") from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_ts(moment):
    """An aware datetime as ISO 8601 UTC with a Z suffix."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_utc():
    return datetime.now(timezone.utc)


def default_since(moment=None):
    """24 hours before the given moment (or now)."""
    return (moment or now_utc()) - timedelta(hours=24)


def _section(items, total, note=None, **extra):
    """One bounded section: total, truncated flag, items, note."""
    out = {"total": total, "truncated": total > len(items),
           "items": items, "note": note}
    out.update(extra)
    return out


def _run_git(home, args, timeout=15):
    """Run git in the Spark home directory. Returns stdout, or raises
    RuntimeError with a plain message on any failure."""
    try:
        proc = subprocess.run(
            ["git", "-C", str(home), *args],
            capture_output=True, text=True, timeout=timeout)
    except FileNotFoundError as exc:
        raise RuntimeError(f"git unavailable: {exc}") from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"git timed out: {exc}") from exc
    if proc.returncode != 0:
        raise RuntimeError(
            f"git failed: {proc.stderr.strip()[:200]}")
    return proc.stdout


def collect_commits(home, since_dt, limit):
    """New commits on the private repo since the timestamp."""
    since_text = format_ts(since_dt)
    try:
        total_text = _run_git(
            home, ["rev-list", "--count", "--since", since_text, "HEAD"])
        total = int(total_text.strip())
    except (RuntimeError, ValueError) as exc:
        return _section([], 0, note=f"git log unavailable: {exc}")
    try:
        out = _run_git(
            home, ["log", "--since", since_text, "--max-count",
                   str(limit),
                   "--pretty=format:COMMIT%x1f%H%x1f%cI%x1f%s",
                   "--name-only"])
    except RuntimeError as exc:
        return _section([], 0, note=f"git log unavailable: {exc}")
    # Each entry starts with a COMMIT marker line (hash, date,
    # subject); the file names follow on the lines after it until the
    # next marker. Blank lines between entries are skipped.
    items = []
    current = None
    for line in out.splitlines():
        if line.startswith("COMMIT\x1f"):
            if current is not None:
                items.append(current)
            head = line.split("\x1f")
            if len(head) != 4:
                current = None
                continue
            _, commit_hash, date_text, subject = head
            try:
                date = format_ts(parse_since(date_text))
            except ValueError:
                current = None
                continue
            current = {"hash": commit_hash, "date": date,
                       "subject": subject, "files": 0}
        elif line.strip() and current is not None:
            current["files"] += 1
    if current is not None:
        items.append(current)
    return _section(items, total)


def _frozen_sha256(project_dir):
    """The frozen SHA-256 from a project's eval/FROZEN.md, or None."""
    frozen = Path(project_dir) / "eval" / "FROZEN.md"
    try:
        text = frozen.read_text(encoding="utf-8")
    except OSError:
        return None
    match = _FROZEN_SHA_RE.search(text)
    return match.group(1) if match else None


def collect_evals(home, since_dt, limit):
    """Frozen-eval results files written since the timestamp."""
    home = Path(home)
    since_epoch = since_dt.timestamp()
    found = []
    skipped = 0
    for root in jobs.ALLOWED_PROJECT_ROOTS:
        root_dir = home / root
        if not root_dir.is_dir():
            continue
        for path in root_dir.glob("*/eval/runs/results-*.json"):
            try:
                mtime = path.stat().st_mtime
            except OSError:
                skipped += 1
                continue
            if mtime < since_epoch:
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                passed = int(data["passed"])
                total = int(data["total"])
                split = str(data["split"])
            except (ValueError, KeyError, OSError, TypeError):
                skipped += 1
                continue
            project_dir = path.parent.parent.parent
            try:
                project = str(project_dir.relative_to(home))
            except ValueError:
                project = str(project_dir)
            found.append({
                "project": project,
                "split": split,
                "passed": passed,
                "total": total,
                "verdict": data.get("verdict"),
                "frozen_sha256": _frozen_sha256(project_dir),
                "run_at": format_ts(
                    datetime.fromtimestamp(mtime, tz=timezone.utc)),
                "_mtime": mtime,
            })
    found.sort(key=lambda item: -item["_mtime"])
    for item in found:
        del item["_mtime"]
    note = None
    if skipped:
        note = (f"{skipped} results file(s) skipped (unreadable or "
                "missing passed/total/split)")
    return _section(found[:limit], len(found), note=note)


def _first_line(text, max_chars=200):
    """First line of a text, stripped, capped at max_chars."""
    if not text:
        return ""
    line = text.splitlines()[0].strip() if text.splitlines() else ""
    return line[:max_chars]


def collect_memory(db_path, since_dt, limit):
    """New memory records and notes since the timestamp.

    Read-only SQLite (``mode=ro``). Records compare on ``valid_from``,
    notes on ``updated``; both are ISO 8601 UTC strings from the
    ingest, so string order is time order.
    """
    db_path = Path(db_path)
    if not db_path.is_file():
        return _section([], 0, note=f"memory store not found: {db_path}")
    since_text = format_ts(since_dt)
    try:
        db = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True,
                             timeout=10)
    except sqlite3.Error as exc:
        return _section([], 0, note=f"memory store unreadable: {exc}")
    try:
        records_total = db.execute(
            "SELECT COUNT(*) FROM records WHERE valid_from IS NOT NULL "
            "AND valid_from >= ?", (since_text,)).fetchone()[0]
        records = db.execute(
            "SELECT id, title, text, valid_from FROM records "
            "WHERE valid_from IS NOT NULL AND valid_from >= ? "
            "ORDER BY valid_from DESC LIMIT ?",
            (since_text, limit + 1)).fetchall()
        notes_total = db.execute(
            "SELECT COUNT(*) FROM notes WHERE updated IS NOT NULL "
            "AND updated >= ?", (since_text,)).fetchone()[0]
        notes = db.execute(
            "SELECT id, title, text, updated FROM notes "
            "WHERE updated IS NOT NULL AND updated >= ? "
            "ORDER BY updated DESC LIMIT ?",
            (since_text, limit + 1)).fetchall()
    except sqlite3.Error as exc:
        return _section([], 0, note=f"memory store unreadable: {exc}")
    finally:
        db.close()
    items = []
    for record_id, title, text, at in records:
        items.append({"id": record_id, "kind": "record",
                      "title": title, "first_line": _first_line(text),
                      "at": at})
    for note_id, title, text, at in notes:
        items.append({"id": note_id, "kind": "note",
                      "title": title, "first_line": _first_line(text),
                      "at": at})
    items.sort(key=lambda item: (item["at"], item["id"]), reverse=True)
    total = records_total + notes_total
    return _section(items[:limit], total)


def collect_dreaming(log_path, since_dt, limit):
    """Nightly dreaming passes since the timestamp, from the log.

    One item per pass: run id, start, whether the pass reached its
    done marker, and its log lines (capped). A pass counts when it
    started at or after the timestamp.
    """
    log_path = Path(log_path)
    if not log_path.is_file():
        return _section([], 0, note=f"no dreaming log found: {log_path}",
                        log_path=str(log_path))
    try:
        lines = log_path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        return _section([], 0, note=f"dreaming log unreadable: {exc}",
                        log_path=str(log_path))
    runs = []
    current = None
    for line in lines:
        match = _TIMESTAMP_RE.match(line)
        if match is None:
            if current is not None:
                current["lines"].append(line)
            continue
        stamp, rest = match.group(1), match.group(2)
        if "=== dreaming pass start" in rest:
            if current is not None:
                runs.append(current)
            run_match = _RUN_ID_RE.search(rest)
            current = {
                "run_id": run_match.group(1) if run_match else None,
                "started": stamp,
                "completed": False,
                "lines": [line],
            }
        elif "=== dreaming pass done ===" in rest:
            if current is not None:
                current["lines"].append(line)
                current["completed"] = True
                runs.append(current)
                current = None
        elif current is not None:
            current["lines"].append(line)
    if current is not None:
        runs.append(current)
    since_text = format_ts(since_dt)
    runs = [run for run in runs if run["started"] >= since_text]
    runs.sort(key=lambda run: run["started"], reverse=True)
    for run in runs:
        run["lines"] = run["lines"][:MAX_LINES_PER_DREAM_RUN]
    return _section(runs[:limit], len(runs), log_path=str(log_path))


def build_digest(since_dt, limit, home=None, db_path=None,
                 log_path=None):
    """Assemble the four sections for one digest call."""
    home = Path(home) if home is not None else spark_home()
    db_path = db_path if db_path is not None else memory_db_path()
    log_path = log_path if log_path is not None else dream_log_path()
    return {
        "since": format_ts(since_dt),
        "commits": collect_commits(home, since_dt, limit),
        "evals": collect_evals(home, since_dt, limit),
        "memory": collect_memory(db_path, since_dt, limit),
        "dreaming": collect_dreaming(log_path, since_dt, limit),
    }


def filter_since(items, since_dt, key):
    """Keep fixed fixture items at or after the timestamp."""
    since_text = format_ts(since_dt)
    return [item for item in items if item[key] >= since_text]

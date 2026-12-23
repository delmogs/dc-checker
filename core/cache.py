"""Global SQLite WAL cache for taken, invalid, and available usernames."""

import sqlite3
import threading
import time
from typing import Dict, Iterable, List, Optional, Set, Tuple

from core.config import HISTORY_DIR, RESULTS_DIR, invalidate_stats_cache, read_hits_file

CACHE_DB_FILE = HISTORY_DIR / "cache.db"

_DB_LOCK = threading.RLock()
_INITIALIZED = False
_TAKEN_SET: Set[str] = set()
_INVALID_SET: Set[str] = set()
_AVAILABLE_SET: Set[str] = set()


def _connect() -> sqlite3.Connection:
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(CACHE_DB_FILE), timeout=15.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def _migrate_legacy_files(conn: sqlite3.Connection) -> None:
    legacy = sorted(HISTORY_DIR.glob("*.checked"))
    if not legacy:
        return
    known_hits: Set[str] = set()
    if RESULTS_DIR.is_dir():
        for rf in RESULTS_DIR.glob("*.txt"):
            for h in read_hits_file(rf):
                known_hits.add(h.lower())

    rows: List[Tuple[str, str, int, str]] = []
    for path in legacy:
        mtime = int(path.stat().st_mtime)
        src = path.stem
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            u = line.strip().lower()
            if not u:
                continue
            status = "available" if u in known_hits else "taken"
            rows.append((u, status, mtime, src))

    if rows:
        conn.executemany(
            "INSERT OR IGNORE INTO checked_usernames (username, status, checked_at, source) VALUES (?, ?, ?, ?)",
            rows,
        )
        conn.commit()

    for path in legacy:
        path.unlink(missing_ok=True)


def _reload_memory_locked(conn: sqlite3.Connection) -> None:
    _TAKEN_SET.clear()
    _INVALID_SET.clear()
    _AVAILABLE_SET.clear()
    for u, st in conn.execute("SELECT username, status FROM checked_usernames"):
        if st == "taken":
            _TAKEN_SET.add(u)
        elif st == "invalid":
            _INVALID_SET.add(u)
        elif st == "available":
            _AVAILABLE_SET.add(u)


def init_cache() -> None:
    global _INITIALIZED
    with _DB_LOCK:
        if _INITIALIZED:
            return
        conn = _connect()
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS checked_usernames ("
                "username TEXT PRIMARY KEY, "
                "status TEXT NOT NULL, "
                "checked_at INTEGER NOT NULL, "
                "source TEXT NOT NULL"
                ")"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_status_time ON checked_usernames(status, checked_at)"
            )
            conn.commit()
            _migrate_legacy_files(conn)
            _reload_memory_locked(conn)
            _INITIALIZED = True
        finally:
            conn.close()


def record_batch(entries: Iterable[Tuple[str, str]], source: str = "") -> None:
    items = [(u.strip().lower(), st) for u, st in entries if u and u.strip()]
    if not items:
        return
    init_cache()
    now_ts = int(time.time())
    with _DB_LOCK:
        conn = _connect()
        try:
            conn.executemany(
                "INSERT OR REPLACE INTO checked_usernames (username, status, checked_at, source) VALUES (?, ?, ?, ?)",
                [(u, st, now_ts, source) for u, st in items],
            )
            conn.commit()
        finally:
            conn.close()
        for u, st in items:
            _TAKEN_SET.discard(u)
            _INVALID_SET.discard(u)
            _AVAILABLE_SET.discard(u)
            if st == "taken":
                _TAKEN_SET.add(u)
            elif st == "invalid":
                _INVALID_SET.add(u)
            elif st == "available":
                _AVAILABLE_SET.add(u)
        invalidate_stats_cache()


def get_taken_set() -> Set[str]:
    init_cache()
    with _DB_LOCK:
        return set(_TAKEN_SET)


def get_invalid_set() -> Set[str]:
    init_cache()
    with _DB_LOCK:
        return set(_INVALID_SET)


def get_blocked_set(include_taken: bool = True, include_available: bool = True) -> Set[str]:
    init_cache()
    with _DB_LOCK:
        out = set(_INVALID_SET)
        if include_taken:
            out |= _TAKEN_SET
        if include_available:
            out |= _AVAILABLE_SET
        return out


def get_cache_counts() -> Dict[str, int]:
    init_cache()
    with _DB_LOCK:
        t = len(_TAKEN_SET)
        i = len(_INVALID_SET)
        a = len(_AVAILABLE_SET)
        return {"taken": t, "invalid": i, "available": a, "total": t + i + a}


def reset_taken(older_than_days: Optional[float] = None) -> int:
    """Unlock cached taken usernames (all, or older than N days). Keeps invalid 400s and results intact."""
    init_cache()
    with _DB_LOCK:
        conn = _connect()
        try:
            if older_than_days is not None and older_than_days > 0:
                cutoff = int(time.time() - (older_than_days * 86400.0))
                cur = conn.execute(
                    "DELETE FROM checked_usernames WHERE status = ? AND checked_at <= ?",
                    ("taken", cutoff),
                )
            else:
                cur = conn.execute(
                    "DELETE FROM checked_usernames WHERE status = ?",
                    ("taken",),
                )
            removed = cur.rowcount if cur.rowcount is not None else 0
            conn.commit()
            _reload_memory_locked(conn)
        finally:
            conn.close()
        invalidate_stats_cache()
        return removed


def clear_all_cache() -> int:
    """Clear all cached taken and invalid entries (never deletes results/*.txt)."""
    init_cache()
    with _DB_LOCK:
        conn = _connect()
        try:
            cur = conn.execute(
                "DELETE FROM checked_usernames WHERE status IN (?, ?)",
                ("taken", "invalid"),
            )
            removed = cur.rowcount if cur.rowcount is not None else 0
            conn.commit()
            _reload_memory_locked(conn)
        finally:
            conn.close()
        invalidate_stats_cache()
        return removed

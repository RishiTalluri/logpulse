"""SQLite database connection, schema management, and fault-injection hooks."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

T = TypeVar("T")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    timestamp TEXT NOT NULL,
    timestamp_ns INTEGER NOT NULL,
    received_at TEXT NOT NULL,
    received_at_ns INTEGER NOT NULL,
    service TEXT NOT NULL,
    level TEXT NOT NULL,
    message TEXT NOT NULL,
    normalized_message TEXT,
    source TEXT NOT NULL DEFAULT '',
    metadata_json TEXT,
    extracted_metadata_json TEXT,
    status TEXT NOT NULL DEFAULT 'PENDING',
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at_ns INTEGER,
    last_error TEXT,
    processed_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_logs_ts_id ON logs(timestamp_ns, id);
CREATE INDEX IF NOT EXISTS idx_logs_ts_eid ON logs(timestamp_ns, event_id);
CREATE INDEX IF NOT EXISTS idx_logs_service_ts_eid ON logs(service, timestamp_ns, event_id);
CREATE INDEX IF NOT EXISTS idx_logs_level_ts_eid ON logs(level, timestamp_ns, event_id);
CREATE INDEX IF NOT EXISTS idx_logs_service_level_ts_eid
    ON logs(service, level, timestamp_ns, event_id);
CREATE INDEX IF NOT EXISTS idx_logs_status_retry ON logs(status, next_retry_at_ns, id);

CREATE TABLE IF NOT EXISTS index_segments (
    seg_id INTEGER PRIMARY KEY AUTOINCREMENT,
    doc_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    payload BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS index_tombstones (
    doc_id INTEGER PRIMARY KEY,
    min_valid_seg_id INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS services (
    name TEXT PRIMARY KEY,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    log_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS failed_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    raw_payload TEXT NOT NULL,
    error_type TEXT NOT NULL,
    error_message TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'DEAD_LETTER',
    created_at TEXT NOT NULL,
    last_failed_at TEXT NOT NULL,
    log_id INTEGER
);

CREATE INDEX IF NOT EXISTS idx_failed_events_status ON failed_events(status, id);
CREATE INDEX IF NOT EXISTS idx_failed_events_log_id ON failed_events(log_id);

CREATE TABLE IF NOT EXISTS system_state (
    key TEXT PRIMARY KEY,
    int_value INTEGER NOT NULL DEFAULT 0
);

INSERT OR IGNORE INTO system_state(key, int_value) VALUES ('index_generation', 1);
"""


class DatabaseUnavailableError(RuntimeError):
    """Raised when SQLite cannot serve a request due to unavailability or I/O failure."""


class Database:
    """Thread-safe SQLite manager with WAL mode, serialized writes, and clean teardown."""

    def __init__(
        self,
        db_path: str,
        synchronous: str = "NORMAL",
        busy_timeout_ms: int = 5000,
    ) -> None:
        self.db_path = db_path
        self.synchronous = synchronous
        self.busy_timeout_ms = busy_timeout_ms
        self._write_lock = threading.RLock()
        self._read_lock = threading.RLock()
        self._async_write_lock = asyncio.Lock()
        self._writer_conn: sqlite3.Connection | None = None
        self._reader_conn: sqlite3.Connection | None = None
        self._closed = False
        # Optional fault injection hook for reliability tests
        self.simulated_unavailable: bool = False

    def _configure_connection(self, conn: sqlite3.Connection, read_only: bool = False) -> None:
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout_ms)}")
        conn.execute("PRAGMA temp_store = MEMORY")
        if self.db_path != ":memory:":
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute(f"PRAGMA synchronous = {self.synchronous}")
        if read_only:
            conn.execute("PRAGMA query_only = ON")

    def initialize(self) -> None:
        """Open connections and initialize schema tables and indexes."""
        with self._write_lock:
            if self.db_path != ":memory:":
                Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
            self._writer_conn = sqlite3.connect(
                self.db_path,
                check_same_thread=False,
                isolation_level=None,
                timeout=self.busy_timeout_ms / 1000.0,
            )
            self._configure_connection(self._writer_conn, read_only=False)
            self._writer_conn.executescript(SCHEMA_SQL)

            # In-memory SQLite shares a single connection; file-backed uses WAL reader conn.
            if self.db_path == ":memory:":
                self._reader_conn = self._writer_conn
            else:
                self._reader_conn = sqlite3.connect(
                    self.db_path,
                    check_same_thread=False,
                    isolation_level=None,
                    timeout=self.busy_timeout_ms / 1000.0,
                )
                self._configure_connection(self._reader_conn, read_only=True)
            self._closed = False

    def _ensure_available(self) -> None:
        if self.simulated_unavailable:
            raise DatabaseUnavailableError("Database is temporarily unavailable (simulated)")
        if self._closed or self._writer_conn is None or self._reader_conn is None:
            raise DatabaseUnavailableError("Database connection is not initialized or is closed")

    def run_write_sync(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Execute a synchronous transactional write operation under write lock."""
        self._ensure_available()
        with self._write_lock:
            self._ensure_available()
            conn = self._writer_conn
            assert conn is not None
            try:
                conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                conn.execute("COMMIT")
                return result
            except sqlite3.OperationalError as exc:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise DatabaseUnavailableError(f"SQLite write error: {exc}") from exc
            except Exception:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise

    def run_read_sync(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Execute a synchronous read operation using the WAL reader connection."""
        self._ensure_available()
        lock = self._write_lock if self.db_path == ":memory:" else self._read_lock
        with lock:
            self._ensure_available()
            conn = self._reader_conn
            assert conn is not None
            try:
                return fn(conn)
            except sqlite3.OperationalError as exc:
                raise DatabaseUnavailableError(f"SQLite read error: {exc}") from exc

    async def run_write(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Run a transactional write in a worker thread without blocking the event loop."""
        async with self._async_write_lock:
            return await asyncio.to_thread(self.run_write_sync, fn)

    async def run_read(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Run a read query in a worker thread without blocking the event loop."""
        return await asyncio.to_thread(self.run_read_sync, fn)

    def check_health_sync(self) -> tuple[bool, float, str | None]:
        """Verify database availability and measure round-trip query latency in ms."""
        t0 = time.perf_counter()
        try:
            self.run_read_sync(lambda conn: conn.execute("SELECT 1").fetchone())
            return True, (time.perf_counter() - t0) * 1000.0, None
        except Exception as exc:
            return False, (time.perf_counter() - t0) * 1000.0, str(exc)

    def close(self) -> None:
        """Close all SQLite connections cleanly."""
        with self._write_lock, self._read_lock:
            self._closed = True
            if self._reader_conn is not None and self._reader_conn is not self._writer_conn:
                with contextlib.suppress(sqlite3.Error):
                    self._reader_conn.close()
            self._reader_conn = None
            if self._writer_conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    self._writer_conn.close()
            self._writer_conn = None

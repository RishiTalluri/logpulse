"""Transactional repository operations for logs, inverted index segments, and DLQ."""

from __future__ import annotations

import asyncio
import base64
import json
import sqlite3
import time
from array import array
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from app.indexing.inverted_index import InvertedIndex
from app.indexing.tokenizer import normalize_message, tokenize_with_positions
from app.storage.database import Database

_DELETE_TOMBSTONE_SEG = 9_223_372_036_854_775_807
_MAX_SQLITE_IN_CHUNK = 900


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def encode_cursor(timestamp_ns: int, event_id: str) -> str:
    payload = json.dumps({"ts": timestamp_ns, "eid": event_id}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).decode("ascii")


def decode_cursor(cursor: str) -> tuple[int, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii"))
        obj = json.loads(raw.decode("utf-8"))
        ts = int(obj["ts"])
        eid = str(obj["eid"])
        return ts, eid
    except Exception as exc:
        raise ValueError("Invalid pagination cursor") from exc


@dataclass(slots=True)
class StagedLogInput:
    """Validated event ready to be durably staged as PENDING in SQLite."""

    event_id: str
    timestamp: str
    timestamp_ns: int
    received_at: str
    received_at_ns: int
    service: str
    level: str
    message: str
    source: str
    metadata_json: str | None


@dataclass(slots=True)
class ProcessedLogBatchItem:
    """Fully processed log item ready for atomic indexing commit."""

    doc_id: int
    event_id: str
    timestamp: str
    service: str
    normalized_message: str
    extracted_metadata_json: str | None
    term_positions: dict[str, list[int]]


@dataclass(slots=True)
class LogRecord:
    """Complete stored log record returned by API queries."""

    id: int
    event_id: str
    timestamp: str
    timestamp_ns: int
    received_at: str
    service: str
    level: str
    message: str
    normalized_message: str | None
    source: str
    metadata: dict[str, Any] | None
    extracted_metadata: dict[str, Any] | None
    status: str
    retry_count: int
    last_error: str | None
    processed_at: str | None


@dataclass(slots=True)
class FailedEventRecord:
    """Dead-letter or failed event inspection record."""

    id: int
    event_id: str | None
    raw_payload: str
    error_type: str
    error_message: str
    retry_count: int
    status: str
    created_at: str
    last_failed_at: str
    log_id: int | None


@dataclass(slots=True)
class SearchFilters:
    """Structured filters and pagination parameters for search queries."""

    services: tuple[str, ...] = ()
    levels: tuple[str, ...] = ()
    start_time_ns: int | None = None
    end_time_ns: int | None = None
    limit: int = 50
    offset: int = 0
    cursor: str | None = None
    sort: Literal["asc", "desc"] = "desc"


def _row_to_log_record(row: sqlite3.Row) -> LogRecord:
    metadata = json.loads(row["metadata_json"]) if row["metadata_json"] else None
    extracted = (
        json.loads(row["extracted_metadata_json"]) if row["extracted_metadata_json"] else None
    )
    return LogRecord(
        id=int(row["id"]),
        event_id=row["event_id"],
        timestamp=row["timestamp"],
        timestamp_ns=int(row["timestamp_ns"]),
        received_at=row["received_at"],
        service=row["service"],
        level=row["level"],
        message=row["message"],
        normalized_message=row["normalized_message"],
        source=row["source"],
        metadata=metadata,
        extracted_metadata=extracted,
        status=row["status"],
        retry_count=int(row["retry_count"]),
        last_error=row["last_error"],
        processed_at=row["processed_at"],
    )


class LogRepository:
    """Coordinates SQLite persistence, index segments, recovery, and search queries."""

    def __init__(self, db: Database) -> None:
        self.db = db

    async def stage_single_event(self, event: StagedLogInput) -> tuple[int, bool]:
        """Durably insert a single PENDING log event. Returns `(doc_id, inserted)`."""

        def _tx(conn: sqlite3.Connection) -> tuple[int, bool]:
            now_iso = event.received_at
            cur = conn.execute(
                """
                INSERT INTO logs (
                    event_id, timestamp, timestamp_ns, received_at, received_at_ns,
                    service, level, message, source, metadata_json, status, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                ON CONFLICT(event_id) DO NOTHING
                RETURNING id
                """,
                (
                    event.event_id,
                    event.timestamp,
                    event.timestamp_ns,
                    event.received_at,
                    event.received_at_ns,
                    event.service,
                    event.level,
                    event.message,
                    event.source,
                    event.metadata_json,
                    now_iso,
                ),
            )
            row = cur.fetchone()
            if row is None:
                return 0, False
            return int(row[0]), True

        return await self.db.run_write(_tx)

    async def stage_bulk_events(
        self, events: Sequence[StagedLogInput]
    ) -> tuple[list[tuple[int, StagedLogInput]], list[str]]:
        """Durably insert a batch of PENDING events, rejecting intra-batch and DB duplicates."""
        if not events:
            return [], []

        def _tx(conn: sqlite3.Connection) -> tuple[list[tuple[int, StagedLogInput]], list[str]]:
            seen_batch: set[str] = set()
            unique_events: list[StagedLogInput] = []
            duplicates: list[str] = []

            for ev in events:
                if ev.event_id in seen_batch:
                    duplicates.append(ev.event_id)
                else:
                    seen_batch.add(ev.event_id)
                    unique_events.append(ev)

            if not unique_events:
                return [], duplicates

            # Detect duplicates already persisted in SQLite.
            existing_ids: set[str] = set()
            candidate_ids = [ev.event_id for ev in unique_events]
            for i in range(0, len(candidate_ids), _MAX_SQLITE_IN_CHUNK):
                chunk = candidate_ids[i : i + _MAX_SQLITE_IN_CHUNK]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT event_id FROM logs WHERE event_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                existing_ids.update(r[0] for r in rows)

            to_insert: list[StagedLogInput] = []
            for ev in unique_events:
                if ev.event_id in existing_ids:
                    duplicates.append(ev.event_id)
                else:
                    to_insert.append(ev)

            if not to_insert:
                return [], duplicates

            conn.executemany(
                """
                INSERT INTO logs (
                    event_id, timestamp, timestamp_ns, received_at, received_at_ns,
                    service, level, message, source, metadata_json, status, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                [
                    (
                        ev.event_id,
                        ev.timestamp,
                        ev.timestamp_ns,
                        ev.received_at,
                        ev.received_at_ns,
                        ev.service,
                        ev.level,
                        ev.message,
                        ev.source,
                        ev.metadata_json,
                        ev.received_at,
                    )
                    for ev in to_insert
                ],
            )

            # Resolve assigned primary keys cleanly.
            id_map: dict[str, int] = {}
            inserted_eids = [ev.event_id for ev in to_insert]
            for i in range(0, len(inserted_eids), _MAX_SQLITE_IN_CHUNK):
                chunk = inserted_eids[i : i + _MAX_SQLITE_IN_CHUNK]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT id, event_id FROM logs WHERE event_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for r in rows:
                    id_map[r[1]] = int(r[0])

            accepted = [(id_map[ev.event_id], ev) for ev in to_insert]
            return accepted, duplicates

        return await self.db.run_write(_tx)

    async def delete_staged_events(self, doc_ids: Sequence[int]) -> None:
        """Roll back staged PENDING events if queue backpressure rejects them."""
        if not doc_ids:
            return

        def _tx(conn: sqlite3.Connection) -> None:
            for i in range(0, len(doc_ids), _MAX_SQLITE_IN_CHUNK):
                chunk = list(doc_ids[i : i + _MAX_SQLITE_IN_CHUNK])
                placeholders = ",".join("?" for _ in chunk)
                conn.execute(
                    f"DELETE FROM logs WHERE status = 'PENDING' AND id IN ({placeholders})",
                    chunk,
                )

        await self.db.run_write(_tx)

    async def commit_indexed_batch(
        self,
        items: Sequence[ProcessedLogBatchItem],
        index: InvertedIndex | None = None,
    ) -> tuple[list[ProcessedLogBatchItem], int]:
        """Atomically persist processed logs, index segment, service stats, and cache epoch.

        When `index` is provided, updates the in-memory inverted index under the same
        write lock so reindex cannot race with concurrent batch commits.
        """
        if not items:
            gen = await self.get_index_generation()
            return [], gen

        def _tx(conn: sqlite3.Connection) -> tuple[list[ProcessedLogBatchItem], int]:
            doc_ids = [item.doc_id for item in items]
            existing_status: dict[int, str] = {}
            for i in range(0, len(doc_ids), _MAX_SQLITE_IN_CHUNK):
                chunk = doc_ids[i : i + _MAX_SQLITE_IN_CHUNK]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT id, status FROM logs WHERE id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for r in rows:
                    existing_status[int(r[0])] = str(r[1])

            eligible = [
                item for item in items if existing_status.get(item.doc_id) not in (None, "INDEXED")
            ]
            if not eligible:
                row = conn.execute(
                    "SELECT int_value FROM system_state WHERE key = 'index_generation'"
                ).fetchone()
                return [], int(row[0]) if row else 1

            now_iso = utc_now_iso()
            seg_payload = InvertedIndex.serialize_segment(
                [(item.doc_id, item.term_positions) for item in eligible]
            )
            conn.execute(
                "INSERT INTO index_segments(doc_count, created_at, payload) VALUES (?, ?, ?)",
                (len(eligible), now_iso, seg_payload),
            )

            conn.executemany(
                """
                UPDATE logs
                SET normalized_message = ?,
                    extracted_metadata_json = ?,
                    status = 'INDEXED',
                    last_error = NULL,
                    processed_at = ?,
                    updated_at = ?
                WHERE id = ? AND status != 'INDEXED'
                """,
                [
                    (
                        item.normalized_message,
                        item.extracted_metadata_json,
                        now_iso,
                        now_iso,
                        item.doc_id,
                    )
                    for item in eligible
                ],
            )

            # Aggregate service statistics per batch to minimize DB round-trips.
            svc_agg: dict[str, list[Any]] = {}
            for item in eligible:
                cur_svc = svc_agg.get(item.service)
                if cur_svc is None:
                    svc_agg[item.service] = [item.timestamp, item.timestamp, 1]
                else:
                    if item.timestamp < cur_svc[0]:
                        cur_svc[0] = item.timestamp
                    if item.timestamp > cur_svc[1]:
                        cur_svc[1] = item.timestamp
                    cur_svc[2] += 1

            conn.executemany(
                """
                INSERT INTO services(name, first_seen_at, last_seen_at, log_count)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    first_seen_at = CASE
                        WHEN excluded.first_seen_at < services.first_seen_at
                        THEN excluded.first_seen_at ELSE services.first_seen_at END,
                    last_seen_at = CASE
                        WHEN excluded.last_seen_at > services.last_seen_at
                        THEN excluded.last_seen_at ELSE services.last_seen_at END,
                    log_count = services.log_count + excluded.log_count
                """,
                [(svc, vals[0], vals[1], vals[2]) for svc, vals in svc_agg.items()],
            )

            # Mark any previously failed entries for recovered logs as RESOLVED.
            eligible_ids = [item.doc_id for item in eligible]
            for i in range(0, len(eligible_ids), _MAX_SQLITE_IN_CHUNK):
                chunk = eligible_ids[i : i + _MAX_SQLITE_IN_CHUNK]
                placeholders = ",".join("?" for _ in chunk)
                conn.execute(
                    f"""
                    UPDATE failed_events SET status = 'RESOLVED'
                    WHERE log_id IN ({placeholders}) AND status != 'RESOLVED'
                    """,
                    chunk,
                )

            row = conn.execute(
                """
                UPDATE system_state
                SET int_value = int_value + 1
                WHERE key = 'index_generation'
                RETURNING int_value
                """
            ).fetchone()
            new_gen = int(row[0]) if row else 1
            return eligible, new_gen

        async with self.db._async_write_lock:
            committed, new_gen = await asyncio.to_thread(self.db.run_write_sync, _tx)
            if committed and index is not None:
                await asyncio.to_thread(
                    index.add_tokenized_batch,
                    [(c.doc_id, c.term_positions) for c in committed],
                )
            return committed, new_gen

    async def mark_events_retrying(
        self,
        items: Sequence[tuple[int, int, int, str]],
    ) -> None:
        """Update `(doc_id, new_retry_count, next_retry_at_ns, error_msg)` to RETRYING."""
        if not items:
            return

        def _tx(conn: sqlite3.Connection) -> None:
            now_iso = utc_now_iso()
            conn.executemany(
                """
                UPDATE logs
                SET status = 'RETRYING',
                    retry_count = ?,
                    next_retry_at_ns = ?,
                    last_error = ?,
                    updated_at = ?
                WHERE id = ? AND status != 'INDEXED'
                """,
                [(rc, next_ns, err[:1000], now_iso, doc_id) for doc_id, rc, next_ns, err in items],
            )

        await self.db.run_write(_tx)

    async def record_dead_letters(
        self,
        entries: Sequence[tuple[int | None, str | None, str, str, str, int]],
    ) -> None:
        """Persist permanently failed events into dead-letter storage.

        Each tuple: `(log_id, event_id, raw_payload, error_type, error_message, retry_count)`.
        """
        if not entries:
            return

        def _tx(conn: sqlite3.Connection) -> None:
            now_iso = utc_now_iso()
            log_updates = [
                (err_msg[:1000], rc, now_iso, log_id)
                for log_id, _, _, _, err_msg, rc in entries
                if log_id is not None and log_id > 0
            ]
            if log_updates:
                conn.executemany(
                    """
                    UPDATE logs
                    SET status = 'DEAD_LETTER',
                        last_error = ?,
                        retry_count = ?,
                        updated_at = ?
                    WHERE id = ? AND status != 'INDEXED'
                    """,
                    log_updates,
                )

            conn.executemany(
                """
                INSERT INTO failed_events (
                    event_id, raw_payload, error_type, error_message,
                    retry_count, status, created_at, last_failed_at, log_id
                )
                VALUES (?, ?, ?, ?, ?, 'DEAD_LETTER', ?, ?, ?)
                """,
                [
                    (
                        event_id,
                        raw_payload,
                        err_type,
                        err_msg[:1000],
                        rc,
                        now_iso,
                        now_iso,
                        log_id if (log_id is not None and log_id > 0) else None,
                    )
                    for log_id, event_id, raw_payload, err_type, err_msg, rc in entries
                ],
            )

        await self.db.run_write(_tx)

    async def get_pending_for_recovery(self, limit: int = 2000) -> list[dict[str, Any]]:
        """Fetch unindexed PENDING/PROCESSING logs and due RETRYING logs for recovery."""
        now_ns = time.time_ns()

        def _read(conn: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = conn.execute(
                """
                SELECT id, event_id, timestamp, timestamp_ns, received_at, received_at_ns,
                       service, level, message, source, metadata_json, retry_count
                FROM logs
                WHERE status IN ('PENDING', 'PROCESSING')
                   OR (status = 'RETRYING' AND (next_retry_at_ns IS NULL OR next_retry_at_ns <= ?))
                ORDER BY id ASC
                LIMIT ?
                """,
                (now_ns, limit),
            ).fetchall()
            return [dict(r) for r in rows]

        return await self.db.run_read(_read)

    async def get_due_retries_for_recovery(self, limit: int = 500) -> list[dict[str, Any]]:
        """Fetch RETRYING logs whose next_retry_at_ns is now due."""
        now_ns = time.time_ns()

        def _read(conn: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = conn.execute(
                """
                SELECT id, event_id, timestamp, timestamp_ns, received_at, received_at_ns,
                       service, level, message, source, metadata_json, retry_count
                FROM logs
                WHERE status = 'RETRYING'
                  AND (next_retry_at_ns IS NULL OR next_retry_at_ns <= ?)
                ORDER BY id ASC
                LIMIT ?
                """,
                (now_ns, limit),
            ).fetchall()
            return [dict(r) for r in rows]

        return await self.db.run_read(_read)

    async def load_persisted_index(self, index: InvertedIndex) -> tuple[int, int]:
        """Load persisted binary segments + tombstones directly into `InvertedIndex`."""

        def _read(
            conn: sqlite3.Connection,
        ) -> tuple[list[tuple[int, bytes]], dict[int, int], int]:
            seg_rows = conn.execute(
                "SELECT seg_id, payload FROM index_segments ORDER BY seg_id ASC"
            ).fetchall()
            tomb_rows = conn.execute(
                "SELECT doc_id, min_valid_seg_id FROM index_tombstones"
            ).fetchall()
            gen_row = conn.execute(
                "SELECT int_value FROM system_state WHERE key = 'index_generation'"
            ).fetchone()
            segments = [(int(r[0]), bytes(r[1])) for r in seg_rows]
            tombstones = {int(r[0]): int(r[1]) for r in tomb_rows}
            gen = int(gen_row[0]) if gen_row else 1
            return segments, tombstones, gen

        segments, tombstones, gen = await self.db.run_read(_read)
        loaded_docs = await asyncio.to_thread(index.load_segments, segments, tombstones)
        return loaded_docs, gen

    async def rebuild_index_from_logs(
        self,
        index: InvertedIndex,
        batch_size: int = 2000,
        parallel_tokenize_fn: Callable[
            [list[tuple[int, str]]], list[tuple[int, str, dict[str, list[int]]]]
        ]
        | None = None,
    ) -> tuple[int, int, int]:
        """Rebuild the persisted and in-memory inverted index safely alongside ingestion."""

        def _fetch_all_indexed(conn: sqlite3.Connection) -> list[tuple[int, str]]:
            rows = conn.execute(
                "SELECT id, message FROM logs WHERE status = 'INDEXED' ORDER BY id ASC"
            ).fetchall()
            return [(int(r[0]), str(r[1])) for r in rows]

        snapshot_rows = await self.db.run_read(_fetch_all_indexed)
        if parallel_tokenize_fn is not None and snapshot_rows:
            tokenized_snapshot = await asyncio.to_thread(parallel_tokenize_fn, snapshot_rows)
        else:
            tokenized_snapshot = await asyncio.to_thread(
                lambda data: [
                    (
                        doc_id,
                        normalize_message(msg),
                        tokenize_with_positions(normalize_message(msg)),
                    )
                    for doc_id, msg in data
                ],
                snapshot_rows,
            )

        snapshot_msg_by_id = dict(snapshot_rows)
        tokenized_by_id: dict[int, tuple[str, dict[str, list[int]]]] = {
            doc_id: (norm, term_pos) for doc_id, norm, term_pos in tokenized_snapshot
        }

        final_pairs: list[tuple[int, dict[str, list[int]]]] = []

        def _tx(conn: sqlite3.Connection) -> int:
            # Re-read INDEXED rows under write lock to catch logs committed or updated
            # while the initial snapshot was being tokenized.
            current_rows = conn.execute(
                "SELECT id, message FROM logs WHERE status = 'INDEXED' ORDER BY id ASC"
            ).fetchall()

            final_rows: list[tuple[int, str, dict[str, list[int]]]] = []
            delta_updates: list[tuple[str, int]] = []
            for r in current_rows:
                doc_id = int(r[0])
                raw_msg = str(r[1])
                if snapshot_msg_by_id.get(doc_id) == raw_msg and doc_id in tokenized_by_id:
                    norm, term_pos = tokenized_by_id[doc_id]
                else:
                    norm = normalize_message(raw_msg)
                    term_pos = tokenize_with_positions(norm)
                    delta_updates.append((norm, doc_id))
                final_rows.append((doc_id, norm, term_pos))
                final_pairs.append((doc_id, term_pos))

            now_iso = utc_now_iso()
            segments_to_write: list[tuple[int, str, bytes]] = []
            for i in range(0, len(final_rows), batch_size):
                chunk = final_rows[i : i + batch_size]
                batch_pairs = [(doc_id, term_pos) for doc_id, _, term_pos in chunk]
                seg_blob = InvertedIndex.serialize_segment(batch_pairs)
                segments_to_write.append((len(chunk), now_iso, seg_blob))

            conn.execute("DELETE FROM index_segments")
            conn.execute("DELETE FROM index_tombstones")
            if segments_to_write:
                conn.executemany(
                    "INSERT INTO index_segments(doc_count, created_at, payload) VALUES (?, ?, ?)",
                    segments_to_write,
                )
            if delta_updates:
                conn.executemany(
                    "UPDATE logs SET normalized_message = ? WHERE id = ?",
                    delta_updates,
                )
            row = conn.execute(
                """
                UPDATE system_state
                SET int_value = int_value + 1
                WHERE key = 'index_generation'
                RETURNING int_value
                """
            ).fetchone()
            return int(row[0]) if row else 1

        async with self.db._async_write_lock:
            new_gen = await asyncio.to_thread(self.db.run_write_sync, _tx)
            await asyncio.to_thread(index.replace_tokenized, final_pairs)

        return len(final_pairs), index.term_count, new_gen

    async def update_log_message(
        self, event_id: str, new_message: str, index: InvertedIndex
    ) -> bool:
        """Update an existing log's message and update both persisted and memory index cleanly."""
        norm = normalize_message(new_message)
        term_positions = tokenize_with_positions(norm)

        def _tx(conn: sqlite3.Connection) -> tuple[int, int] | None:
            row = conn.execute(
                "SELECT id, status FROM logs WHERE event_id = ?", (event_id,)
            ).fetchone()
            if row is None:
                return None
            doc_id = int(row[0])
            now_iso = utc_now_iso()
            conn.execute(
                """
                UPDATE logs
                SET message = ?, normalized_message = ?, updated_at = ?
                WHERE id = ?
                """,
                (new_message, norm, now_iso, doc_id),
            )
            seg_id = _DELETE_TOMBSTONE_SEG
            if row[1] == "INDEXED":
                seg_blob = InvertedIndex.serialize_segment([(doc_id, term_positions)])
                cur = conn.execute(
                    """
                    INSERT INTO index_segments(doc_count, created_at, payload)
                    VALUES (1, ?, ?) RETURNING seg_id
                    """,
                    (now_iso, seg_blob),
                )
                seg_id = int(cur.fetchone()[0])
                conn.execute(
                    """
                    INSERT INTO index_tombstones(doc_id, min_valid_seg_id) VALUES (?, ?)
                    ON CONFLICT(doc_id) DO UPDATE SET min_valid_seg_id = excluded.min_valid_seg_id
                    """,
                    (doc_id, seg_id),
                )
            gen_row = conn.execute(
                """
                UPDATE system_state SET int_value = int_value + 1
                WHERE key = 'index_generation' RETURNING int_value
                """
            ).fetchone()
            return doc_id, int(gen_row[0]) if gen_row else 1

        async with self.db._async_write_lock:
            res = await asyncio.to_thread(self.db.run_write_sync, _tx)
            if res is None:
                return False
            doc_id, _ = res
            index.update_document(doc_id, norm)
            return True

    async def delete_log(self, event_id: str, index: InvertedIndex) -> bool:
        """Delete a log by event_id without leaving stale entries in disk or memory index."""

        def _tx(conn: sqlite3.Connection) -> tuple[int, str, str] | None:
            row = conn.execute(
                "SELECT id, service, status FROM logs WHERE event_id = ?", (event_id,)
            ).fetchone()
            if row is None:
                return None
            doc_id = int(row[0])
            service = str(row[1])
            status = str(row[2])
            conn.execute("DELETE FROM logs WHERE id = ?", (doc_id,))
            conn.execute(
                """
                INSERT INTO index_tombstones(doc_id, min_valid_seg_id) VALUES (?, ?)
                ON CONFLICT(doc_id) DO UPDATE SET min_valid_seg_id = excluded.min_valid_seg_id
                """,
                (doc_id, _DELETE_TOMBSTONE_SEG),
            )
            if status == "INDEXED":
                conn.execute(
                    """
                    UPDATE services
                    SET log_count = CASE WHEN log_count > 0 THEN log_count - 1 ELSE 0 END
                    WHERE name = ?
                    """,
                    (service,),
                )
            conn.execute(
                "UPDATE system_state SET int_value = int_value + 1 WHERE key = 'index_generation'"
            )
            return doc_id, service, status

        async with self.db._async_write_lock:
            res = await asyncio.to_thread(self.db.run_write_sync, _tx)
            if res is None:
                return False
            index.delete_document(res[0])
            return True

    async def get_log_by_event_id(self, event_id: str) -> LogRecord | None:
        def _read(conn: sqlite3.Connection) -> LogRecord | None:
            row = conn.execute("SELECT * FROM logs WHERE event_id = ?", (event_id,)).fetchone()
            return _row_to_log_record(row) if row is not None else None

        return await self.db.run_read(_read)

    async def search_logs(
        self,
        candidate_doc_ids: array[int] | None,
        filters: SearchFilters,
    ) -> tuple[int, list[LogRecord], str | None]:
        """Filter, sort, and paginate logs using indexed DB fields without scanning full rows."""
        if candidate_doc_ids is not None and len(candidate_doc_ids) == 0:
            return 0, [], None

        cursor_tuple = decode_cursor(filters.cursor) if filters.cursor else None

        def _read(conn: sqlite3.Connection) -> tuple[int, list[LogRecord], str | None]:
            where_clauses: list[str] = ["l.status = 'INDEXED'"]
            params: list[Any] = []

            if filters.services:
                placeholders = ",".join("?" for _ in filters.services)
                where_clauses.append(f"l.service IN ({placeholders})")
                params.extend(filters.services)

            if filters.levels:
                placeholders = ",".join("?" for _ in filters.levels)
                where_clauses.append(f"l.level IN ({placeholders})")
                params.extend(filters.levels)

            if filters.start_time_ns is not None:
                where_clauses.append("l.timestamp_ns >= ?")
                params.append(filters.start_time_ns)

            if filters.end_time_ns is not None:
                where_clauses.append("l.timestamp_ns <= ?")
                params.append(filters.end_time_ns)

            has_filters = bool(
                filters.services
                or filters.levels
                or filters.start_time_ns is not None
                or filters.end_time_ns is not None
            )

            from_clause = "FROM logs l"
            if candidate_doc_ids is not None:
                if len(candidate_doc_ids) <= _MAX_SQLITE_IN_CHUNK:
                    placeholders = ",".join("?" for _ in candidate_doc_ids)
                    where_clauses.append(f"l.id IN ({placeholders})")
                    params.extend(candidate_doc_ids)
                else:
                    where_clauses.append("l.id IN (SELECT value FROM json_each(?))")
                    params.append(json.dumps(list(candidate_doc_ids), separators=(",", ":")))

            base_where = " AND ".join(where_clauses)
            if candidate_doc_ids is not None and not has_filters:
                total = len(candidate_doc_ids)
            else:
                total_row = conn.execute(
                    f"SELECT COUNT(*) {from_clause} WHERE {base_where}",
                    params,
                ).fetchone()
                total = int(total_row[0]) if total_row else 0
            if total == 0:
                return 0, [], None

            order_dir = "ASC" if filters.sort == "asc" else "DESC"
            page_clauses = list(where_clauses)
            page_params = list(params)

            if cursor_tuple is not None:
                c_ts, c_eid = cursor_tuple
                op = ">" if filters.sort == "asc" else "<"
                page_clauses.append(
                    f"(l.timestamp_ns {op} ? OR (l.timestamp_ns = ? AND l.event_id {op} ?))"
                )
                page_params.extend([c_ts, c_ts, c_eid])

            page_where = " AND ".join(page_clauses)
            if cursor_tuple is not None:
                sql = (
                    f"SELECT l.* {from_clause} WHERE {page_where} "
                    f"ORDER BY l.timestamp_ns {order_dir}, l.event_id {order_dir} LIMIT ?"
                )
                page_params.append(filters.limit)
            else:
                sql = (
                    f"SELECT l.* {from_clause} WHERE {page_where} "
                    f"ORDER BY l.timestamp_ns {order_dir}, l.event_id {order_dir} LIMIT ? OFFSET ?"
                )
                page_params.extend([filters.limit, filters.offset])

            rows = conn.execute(sql, page_params).fetchall()

            records = [_row_to_log_record(r) for r in rows]
            next_cursor: str | None = None
            if records and len(records) == filters.limit:
                has_more = (filters.offset + len(records)) < total if cursor_tuple is None else True
                if has_more:
                    last = records[-1]
                    next_cursor = encode_cursor(last.timestamp_ns, last.event_id)
            return total, records, next_cursor

        return await self.db.run_read(_read)

    async def full_scan_search(
        self,
        terms: Sequence[str],
        operator: Literal["AND", "OR"] = "AND",
        phrase_terms: Sequence[str] | None = None,
        filters: SearchFilters | None = None,
    ) -> tuple[int, list[LogRecord]]:
        """Explicit full-table scan baseline used solely for benchmarking vs inverted index."""
        flt = filters or SearchFilters()
        norm_terms = [t.lower() for t in terms]
        norm_phrase = [t.lower() for t in phrase_terms] if phrase_terms else None

        def _read(conn: sqlite3.Connection) -> tuple[int, list[LogRecord]]:
            rows = conn.execute("SELECT * FROM logs WHERE status = 'INDEXED'").fetchall()
            matched: list[sqlite3.Row] = []
            for r in rows:
                if flt.services and r["service"] not in flt.services:
                    continue
                if flt.levels and r["level"] not in flt.levels:
                    continue
                ts_ns = int(r["timestamp_ns"])
                if flt.start_time_ns is not None and ts_ns < flt.start_time_ns:
                    continue
                if flt.end_time_ns is not None and ts_ns > flt.end_time_ns:
                    continue

                if norm_terms or norm_phrase:
                    tokens_pos = tokenize_with_positions(str(r["message"]))
                    if norm_terms:
                        if operator == "AND":
                            if not all(t in tokens_pos for t in norm_terms):
                                continue
                        elif not any(t in tokens_pos for t in norm_terms):
                            continue
                    if norm_phrase:
                        p0 = tokens_pos.get(norm_phrase[0], [])
                        if not p0:
                            continue
                        rest_sets = [set(tokens_pos.get(pt, [])) for pt in norm_phrase[1:]]
                        if not any(
                            all((pos + off) in ps for off, ps in enumerate(rest_sets, start=1))
                            for pos in p0
                        ):
                            continue
                matched.append(r)

            reverse = flt.sort == "desc"
            matched.sort(
                key=lambda r: (int(r["timestamp_ns"]), str(r["event_id"])),
                reverse=reverse,
            )
            total = len(matched)
            sliced = matched[flt.offset : flt.offset + flt.limit]
            return total, [_row_to_log_record(r) for r in sliced]

        return await self.db.run_read(_read)

    async def list_services(self) -> list[dict[str, Any]]:
        def _read(conn: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = conn.execute(
                """
                SELECT name, first_seen_at, last_seen_at, log_count
                FROM services
                ORDER BY name ASC
                """
            ).fetchall()
            return [dict(r) for r in rows]

        return await self.db.run_read(_read)

    async def get_storage_stats(self) -> dict[str, int]:
        def _read(conn: sqlite3.Connection) -> dict[str, int]:
            rows = conn.execute(
                "SELECT status, COUNT(*) as cnt FROM logs GROUP BY status"
            ).fetchall()
            counts = {str(r["status"]): int(r["cnt"]) for r in rows}
            failed_row = conn.execute(
                "SELECT COUNT(*) FROM failed_events WHERE status = 'DEAD_LETTER'"
            ).fetchone()
            seg_row = conn.execute("SELECT COUNT(*) FROM index_segments").fetchone()
            gen_row = conn.execute(
                "SELECT int_value FROM system_state WHERE key = 'index_generation'"
            ).fetchone()
            return {
                "total_logs": sum(counts.values()),
                "pending": counts.get("PENDING", 0),
                "processing": counts.get("PROCESSING", 0),
                "indexed": counts.get("INDEXED", 0),
                "retrying": counts.get("RETRYING", 0),
                "dead_letter": counts.get("DEAD_LETTER", 0),
                "failed_events_open": int(failed_row[0]) if failed_row else 0,
                "index_segments": int(seg_row[0]) if seg_row else 0,
                "index_generation": int(gen_row[0]) if gen_row else 1,
            }

        return await self.db.run_read(_read)

    async def get_index_generation(self) -> int:
        def _read(conn: sqlite3.Connection) -> int:
            row = conn.execute(
                "SELECT int_value FROM system_state WHERE key = 'index_generation'"
            ).fetchone()
            return int(row[0]) if row else 1

        return await self.db.run_read(_read)

    async def list_failed_events(
        self, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> tuple[int, list[FailedEventRecord]]:
        def _read(conn: sqlite3.Connection) -> tuple[int, list[FailedEventRecord]]:
            if status:
                total_row = conn.execute(
                    "SELECT COUNT(*) FROM failed_events WHERE status = ?", (status,)
                ).fetchone()
                rows = conn.execute(
                    """
                    SELECT * FROM failed_events
                    WHERE status = ?
                    ORDER BY id DESC LIMIT ? OFFSET ?
                    """,
                    (status, limit, offset),
                ).fetchall()
            else:
                total_row = conn.execute("SELECT COUNT(*) FROM failed_events").fetchone()
                rows = conn.execute(
                    """
                    SELECT * FROM failed_events
                    ORDER BY id DESC LIMIT ? OFFSET ?
                    """,
                    (limit, offset),
                ).fetchall()
            total = int(total_row[0]) if total_row else 0
            records = [
                FailedEventRecord(
                    id=int(r["id"]),
                    event_id=r["event_id"],
                    raw_payload=r["raw_payload"],
                    error_type=r["error_type"],
                    error_message=r["error_message"],
                    retry_count=int(r["retry_count"]),
                    status=r["status"],
                    created_at=r["created_at"],
                    last_failed_at=r["last_failed_at"],
                    log_id=int(r["log_id"]) if r["log_id"] is not None else None,
                )
                for r in rows
            ]
            return total, records

        return await self.db.run_read(_read)

    async def prepare_failed_events_for_retry(
        self,
        event_ids: Sequence[str] | None = None,
        failed_ids: Sequence[int] | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Reset DEAD_LETTER failed events back to PENDING so workers can reprocess them."""

        def _tx(conn: sqlite3.Connection) -> list[dict[str, Any]]:
            clauses = ["status = 'DEAD_LETTER'"]
            params: list[Any] = []
            if event_ids:
                placeholders = ",".join("?" for _ in event_ids)
                clauses.append(f"event_id IN ({placeholders})")
                params.extend(event_ids)
            if failed_ids:
                placeholders = ",".join("?" for _ in failed_ids)
                clauses.append(f"id IN ({placeholders})")
                params.extend(failed_ids)
            where = " AND ".join(clauses)
            params.append(limit)
            rows = conn.execute(
                f"SELECT * FROM failed_events WHERE {where} ORDER BY id ASC LIMIT ?",
                params,
            ).fetchall()
            if not rows:
                return []

            now_iso = utc_now_iso()
            f_ids = [int(r["id"]) for r in rows]
            log_ids = [int(r["log_id"]) for r in rows if r["log_id"] is not None]

            for i in range(0, len(f_ids), _MAX_SQLITE_IN_CHUNK):
                chunk = f_ids[i : i + _MAX_SQLITE_IN_CHUNK]
                placeholders = ",".join("?" for _ in chunk)
                conn.execute(
                    f"UPDATE failed_events SET status = 'RETRIED' WHERE id IN ({placeholders})",
                    chunk,
                )

            if log_ids:
                for i in range(0, len(log_ids), _MAX_SQLITE_IN_CHUNK):
                    chunk = log_ids[i : i + _MAX_SQLITE_IN_CHUNK]
                    placeholders = ",".join("?" for _ in chunk)
                    conn.execute(
                        f"""
                        UPDATE logs
                        SET status = 'PENDING',
                            retry_count = 0,
                            next_retry_at_ns = NULL,
                            updated_at = ?
                        WHERE id IN ({placeholders}) AND status != 'INDEXED'
                        """,
                        [now_iso, *chunk],
                    )

            items: list[dict[str, Any]] = []
            for r in rows:
                items.append(
                    {
                        "failed_id": int(r["id"]),
                        "log_id": int(r["log_id"]) if r["log_id"] is not None else None,
                        "event_id": r["event_id"],
                        "raw_payload": r["raw_payload"],
                    }
                )
            return items

        return await self.db.run_write(_tx)

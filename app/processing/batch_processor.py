"""Batch processing logic: validation, tokenization, metadata extraction, and retries."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from concurrent.futures import ProcessPoolExecutor
from typing import Any

from app.indexing.inverted_index import InvertedIndex
from app.indexing.tokenizer import normalize_message, tokenize_batch_worker
from app.ingestion.validator import EventValidationError, extract_metadata, validate_raw_event
from app.monitoring.metrics import MetricsRegistry
from app.processing.queue import QueueItem
from app.storage.database import DatabaseUnavailableError
from app.storage.repository import LogRepository, ProcessedLogBatchItem

logger = logging.getLogger(__name__)


def _safe_json_dump(payload: Any) -> str:
    try:
        return json.dumps(payload, default=str)
    except Exception:
        return repr(payload)


class BatchProcessor:
    """Processes batches of queued log events with error isolation and retries."""

    def __init__(
        self,
        repository: LogRepository,
        index: InvertedIndex,
        metrics: MetricsRegistry,
        schedule_retry_fn: Callable[[QueueItem, float], Awaitable[None]],
        on_index_generation: Callable[[int], None] | None = None,
        get_process_pool_fn: Callable[[], ProcessPoolExecutor | None] | None = None,
        process_pool_threshold: int = 1000,
        max_retries: int = 3,
        retry_base_delay_seconds: float = 0.1,
        retry_max_delay_seconds: float = 5.0,
    ) -> None:
        self.repository = repository
        self.index = index
        self.metrics = metrics
        self._schedule_retry = schedule_retry_fn
        self._on_index_generation = on_index_generation
        self._get_process_pool = get_process_pool_fn
        self.process_pool_threshold = process_pool_threshold
        self.max_retries = max_retries
        self.retry_base_delay_seconds = retry_base_delay_seconds
        self.retry_max_delay_seconds = retry_max_delay_seconds
        # Fallback emergency DLQ buffer when DB itself is down during DLQ persistence.
        self._pending_dlq_buffer: deque[tuple[int | None, str | None, str, str, str, int]] = deque(
            maxlen=10_000
        )

    async def flush_emergency_dlq(self) -> int:
        """Flush buffered dead-letter entries if SQLite has recovered."""
        if not self._pending_dlq_buffer:
            return 0
        items = list(self._pending_dlq_buffer)
        try:
            await self.repository.record_dead_letters(items)
            for _ in range(len(items)):
                if self._pending_dlq_buffer:
                    self._pending_dlq_buffer.popleft()
            return len(items)
        except Exception:
            return 0

    async def process_batch(self, batch: Sequence[QueueItem]) -> int:
        """Validate, normalize, tokenize, extract metadata, and commit a batch atomically."""
        if not batch:
            return 0

        await self.flush_emergency_dlq()

        valid_items: list[tuple[QueueItem, dict[str, Any], str, str | None]] = []
        malformed_entries: list[tuple[int | None, str | None, str, str, str, int]] = []

        # Step 1: Per-event validation (malformed messages fail independently).
        for item in batch:
            try:
                payload = item.payload
                if not isinstance(payload, dict):
                    raise EventValidationError("Queued payload is not a JSON object")

                # Re-validate even if staged, so corrupt queued messages are caught cleanly.
                staged = validate_raw_event(payload)
                if item.doc_id is None or item.doc_id <= 0:
                    raise EventValidationError("Queued event has no valid persisted doc_id")

                # Step 2: Message normalization & Step 4: Metadata extraction.
                norm_msg = normalize_message(staged.message)
                raw_meta = payload.get("metadata")
                extracted_meta = extract_metadata(raw_meta) if isinstance(raw_meta, dict) else None
                extracted_json = (
                    json.dumps(extracted_meta, separators=(",", ":"), sort_keys=True)
                    if extracted_meta is not None
                    else None
                )
                valid_items.append((item, payload, norm_msg, extracted_json))
            except Exception as exc:
                self.metrics.record_failed_attempt(1)
                self.metrics.record_dead_letter(1)
                eid = item.payload.get("event_id") if isinstance(item.payload, dict) else None
                malformed_entries.append(
                    (
                        item.doc_id,
                        eid if isinstance(eid, str) else None,
                        _safe_json_dump(item.payload),
                        type(exc).__name__,
                        str(exc),
                        item.attempt,
                    )
                )

        if malformed_entries:
            await self._persist_dead_letters_safe(malformed_entries)

        if not valid_items:
            return 0

        # Step 3: Tokenization (use ProcessPoolExecutor only when batch size merits IPC).
        to_tokenize = [(item.doc_id, norm_msg) for item, _, norm_msg, _ in valid_items]
        assert all(doc_id is not None for doc_id, _ in to_tokenize)
        typed_pairs: list[tuple[int, str]] = [(int(doc_id), msg) for doc_id, msg in to_tokenize]  # type: ignore[arg-type]

        pool = self._get_process_pool() if self._get_process_pool is not None else None
        if (
            pool is not None
            and self.process_pool_threshold > 0
            and len(typed_pairs) >= self.process_pool_threshold
        ):
            loop = asyncio.get_running_loop()
            tokenized = await loop.run_in_executor(pool, tokenize_batch_worker, typed_pairs)
        else:
            tokenized = await asyncio.to_thread(tokenize_batch_worker, typed_pairs)

        # Step 5: Index preparation.
        prepared: list[ProcessedLogBatchItem] = []
        source_items: list[QueueItem] = []
        for (item, payload, norm_msg, extracted_json), (doc_id, _, term_pos) in zip(
            valid_items, tokenized, strict=True
        ):
            prepared.append(
                ProcessedLogBatchItem(
                    doc_id=doc_id,
                    event_id=str(payload["event_id"]),
                    timestamp=str(payload["timestamp"]),
                    service=str(payload["service"]),
                    normalized_message=norm_msg,
                    extracted_metadata_json=extracted_json,
                    term_positions=term_pos,
                )
            )
            source_items.append(item)

        # Step 6: Atomic persistent commit + in-memory inverted index update.
        t_db = time.perf_counter()
        try:
            committed, new_gen = await self.repository.commit_indexed_batch(prepared)
            self.metrics.record_db_write_latency((time.perf_counter() - t_db) * 1000.0)
        except DatabaseUnavailableError as exc:
            self.metrics.record_db_write_latency((time.perf_counter() - t_db) * 1000.0)
            self.metrics.record_failed_attempt(len(source_items))
            await self._handle_transient_failure(source_items, exc)
            return 0
        except Exception as exc:
            self.metrics.record_failed_attempt(len(source_items))
            await self._handle_transient_failure(source_items, exc)
            return 0

        if committed:
            await asyncio.to_thread(
                self.index.add_tokenized_batch,
                [(c.doc_id, c.term_positions) for c in committed],
            )
            if self._on_index_generation is not None:
                self._on_index_generation(new_gen)

            now_mono = time.monotonic()
            committed_doc_ids = {c.doc_id for c in committed}
            latencies_ms = [
                max(0.0, (now_mono - item.enqueued_monotonic) * 1000.0)
                for item in source_items
                if item.doc_id in committed_doc_ids
            ]
            self.metrics.record_processed(len(committed), latencies_ms)

        return len(committed)

    async def _persist_dead_letters_safe(
        self, entries: Sequence[tuple[int | None, str | None, str, str, str, int]]
    ) -> None:
        try:
            await self.repository.record_dead_letters(entries)
        except Exception as exc:
            logger.warning("Failed to persist dead letters to SQLite; buffering in memory: %s", exc)
            self._pending_dlq_buffer.extend(entries)

    async def _handle_transient_failure(self, items: Sequence[QueueItem], exc: Exception) -> None:
        """Apply exponential backoff retries or move exhausted events to dead-letter."""
        retry_db_updates: list[tuple[int, int, int, str]] = []
        dlq_entries: list[tuple[int | None, str | None, str, str, str, int]] = []
        err_type = type(exc).__name__
        err_msg = str(exc)

        for item in items:
            if item.attempt < self.max_retries:
                next_attempt = item.attempt + 1
                raw_delay = min(
                    self.retry_max_delay_seconds,
                    self.retry_base_delay_seconds * (2**item.attempt),
                )
                delay = raw_delay * random.uniform(0.8, 1.2)
                next_retry_ns = time.time_ns() + int(delay * 1_000_000_000)

                if item.doc_id is not None:
                    retry_db_updates.append((item.doc_id, next_attempt, next_retry_ns, err_msg))

                retry_item = QueueItem(
                    doc_id=item.doc_id,
                    payload=item.payload,
                    enqueued_monotonic=item.enqueued_monotonic,
                    attempt=next_attempt,
                    raw_source=item.raw_source,
                )
                self.metrics.record_retry_scheduled(1)
                await self._schedule_retry(retry_item, delay)
            else:
                self.metrics.record_dead_letter(1)
                eid = item.payload.get("event_id") if isinstance(item.payload, dict) else None
                dlq_entries.append(
                    (
                        item.doc_id,
                        eid if isinstance(eid, str) else None,
                        _safe_json_dump(item.payload),
                        err_type,
                        err_msg,
                        item.attempt,
                    )
                )

        if retry_db_updates:
            try:
                await self.repository.mark_events_retrying(retry_db_updates)
            except Exception as db_exc:
                logger.debug("Could not mark RETRYING in DB while DB unavailable: %s", db_exc)

        if dlq_entries:
            await self._persist_dead_letters_safe(dlq_entries)

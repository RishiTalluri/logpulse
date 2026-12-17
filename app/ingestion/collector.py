"""Async log ingestion collector coordinating validation, durability, and backpressure."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any

from app.ingestion.validator import EventValidationError, validate_raw_event
from app.monitoring.metrics import MetricsRegistry
from app.processing.queue import BoundedLogQueue, QueueItem
from app.storage.repository import LogRepository, StagedLogInput


class QueueFullError(RuntimeError):
    """Raised when the bounded processing queue cannot accept more items."""


class DuplicateEventError(ValueError):
    """Raised when a single log submission has an event_id that already exists."""

    def __init__(self, event_id: str) -> None:
        super().__init__(f"Duplicate event_id: {event_id}")
        self.event_id = event_id


class ServiceShuttingDownError(RuntimeError):
    """Raised when ingestion is requested while the engine is shutting down."""


@dataclass(slots=True)
class SingleIngestResult:
    event_id: str
    status: str
    received_at: str


@dataclass(slots=True)
class BulkItemError:
    index: int
    event_id: str | None
    reason: str
    error_type: str


@dataclass(slots=True)
class BulkIngestResult:
    accepted: int
    duplicates_rejected: int
    malformed_rejected: int
    queue_rejected: int
    accepted_event_ids: list[str]
    duplicate_event_ids: list[str]
    errors: list[BulkItemError]


def _staged_to_queue_item(doc_id: int, ev: StagedLogInput) -> QueueItem:
    metadata = json.loads(ev.metadata_json) if ev.metadata_json else None
    return QueueItem(
        doc_id=doc_id,
        payload={
            "event_id": ev.event_id,
            "timestamp": ev.timestamp,
            "timestamp_ns": ev.timestamp_ns,
            "received_at": ev.received_at,
            "received_at_ns": ev.received_at_ns,
            "service": ev.service,
            "level": ev.level,
            "message": ev.message,
            "source": ev.source,
            "metadata": metadata,
        },
        enqueued_monotonic=time.monotonic(),
        attempt=0,
    )


class IngestionCollector:
    """Validates, durably stages, deduplicates, and enqueues incoming log events."""

    def __init__(
        self,
        repository: LogRepository,
        queue: BoundedLogQueue,
        metrics: MetricsRegistry,
        enqueue_timeout_seconds: float = 0.05,
        max_bulk_events: int = 5000,
    ) -> None:
        self.repository = repository
        self.queue = queue
        self.metrics = metrics
        self.enqueue_timeout_seconds = enqueue_timeout_seconds
        self.max_bulk_events = max_bulk_events
        self.accepting: bool = True

    async def ingest_single(self, raw_payload: Any) -> SingleIngestResult:
        """Validate, durably persist as PENDING, and enqueue a single log event."""
        if not self.accepting:
            raise ServiceShuttingDownError("Engine is shutting down and not accepting new logs")

        self.metrics.record_received(1)
        staged = validate_raw_event(raw_payload)

        reserved = await self.queue.reserve(1, timeout_seconds=self.enqueue_timeout_seconds)
        if reserved == 0:
            self.metrics.record_queue_rejection(1)
            raise QueueFullError("Processing queue is full; please retry later")

        committed_to_queue = False
        try:
            t0 = time.perf_counter()
            doc_id, inserted = await self.repository.stage_single_event(staged)
            self.metrics.record_db_write_latency((time.perf_counter() - t0) * 1000.0)

            if not inserted:
                self.metrics.record_duplicate_rejected(1)
                raise DuplicateEventError(staged.event_id)

            item = _staged_to_queue_item(doc_id, staged)
            self.queue.enqueue_reserved([item])
            committed_to_queue = True
            self.metrics.observe_queue_size(self.queue.qsize())
            return SingleIngestResult(
                event_id=staged.event_id,
                status="PENDING",
                received_at=staged.received_at,
            )
        finally:
            if not committed_to_queue:
                self.queue.release_reserved(reserved)

    async def ingest_bulk(self, raw_events: list[Any]) -> BulkIngestResult:
        """Validate, deduplicate, stage, and enqueue a batch of log events."""
        if not self.accepting:
            raise ServiceShuttingDownError("Engine is shutting down and not accepting new logs")

        if len(raw_events) > self.max_bulk_events:
            raise EventValidationError(
                f"Bulk request exceeds max_bulk_events ({self.max_bulk_events})"
            )

        self.metrics.record_received(len(raw_events))

        valid_staged: list[StagedLogInput] = []
        errors: list[BulkItemError] = []
        malformed_count = 0

        for idx, raw in enumerate(raw_events):
            try:
                valid_staged.append(validate_raw_event(raw))
            except EventValidationError as exc:
                malformed_count += 1
                self.metrics.record_failed_attempt(1)
                eid = raw.get("event_id") if isinstance(raw, dict) else None
                errors.append(
                    BulkItemError(
                        index=idx,
                        event_id=eid if isinstance(eid, str) else None,
                        reason=str(exc),
                        error_type="validation_error",
                    )
                )

        if not valid_staged:
            return BulkIngestResult(
                accepted=0,
                duplicates_rejected=0,
                malformed_rejected=malformed_count,
                queue_rejected=0,
                accepted_event_ids=[],
                duplicate_event_ids=[],
                errors=errors,
            )

        # Reserve up to len(valid_staged) slots, accepting partial fit if capacity is tight
        # or rejecting cleanly if completely full.
        reserved = await self.queue.reserve_up_to(
            len(valid_staged), timeout_seconds=self.enqueue_timeout_seconds
        )
        if reserved == 0:
            self.metrics.record_queue_rejection(len(valid_staged))
            raise QueueFullError("Processing queue is full; please retry later")

        to_stage = valid_staged[:reserved]
        overflow = valid_staged[reserved:]
        queue_rejected = len(overflow)
        if queue_rejected:
            self.metrics.record_queue_rejection(queue_rejected)
            for idx_offset, ov in enumerate(overflow):
                errors.append(
                    BulkItemError(
                        index=reserved + idx_offset,
                        event_id=ov.event_id,
                        reason="Queue capacity reached; backpressure applied",
                        error_type="queue_full",
                    )
                )

        used_slots = 0
        try:
            t0 = time.perf_counter()
            accepted_pairs, duplicates = await self.repository.stage_bulk_events(to_stage)
            self.metrics.record_db_write_latency((time.perf_counter() - t0) * 1000.0)

            if duplicates:
                self.metrics.record_duplicate_rejected(len(duplicates))

            queue_items = [_staged_to_queue_item(doc_id, ev) for doc_id, ev in accepted_pairs]
            if queue_items:
                self.queue.enqueue_reserved(queue_items)
                used_slots = len(queue_items)
                self.metrics.observe_queue_size(self.queue.qsize())

            return BulkIngestResult(
                accepted=len(accepted_pairs),
                duplicates_rejected=len(duplicates),
                malformed_rejected=malformed_count,
                queue_rejected=queue_rejected,
                accepted_event_ids=[ev.event_id for _, ev in accepted_pairs],
                duplicate_event_ids=duplicates,
                errors=errors,
            )
        finally:
            unused = reserved - used_slots
            if unused > 0:
                self.queue.release_reserved(unused)

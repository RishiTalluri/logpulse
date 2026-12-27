"""Pipeline manager supervising workers, crash recovery, startup replay, and shutdown."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from typing import Any

from app.config import Settings
from app.indexing.inverted_index import InvertedIndex
from app.monitoring.metrics import MetricsRegistry
from app.processing.batch_processor import BatchProcessor
from app.processing.queue import BoundedLogQueue, QueueItem
from app.processing.worker import ProcessingWorker
from app.storage.repository import LogRepository

logger = logging.getLogger(__name__)


class PipelineManager:
    """Lifecycle orchestrator for bounded queue, workers, recovery, and CPU process pool."""

    def __init__(
        self,
        settings: Settings,
        repository: LogRepository,
        index: InvertedIndex,
        queue: BoundedLogQueue,
        metrics: MetricsRegistry,
        on_index_generation: Callable[[int], None] | None = None,
    ) -> None:
        self.settings = settings
        self.repository = repository
        self.index = index
        self.queue = queue
        self.metrics = metrics
        self._on_index_generation = on_index_generation

        self._stop_event = asyncio.Event()
        self._worker_tasks: dict[int, asyncio.Task[None]] = {}
        self._retry_tasks: set[asyncio.Task[None]] = set()
        self._scheduled_retry_doc_ids: set[int] = set()
        self._recovery_task: asyncio.Task[None] | None = None
        self._retry_poller_task: asyncio.Task[None] | None = None
        self._process_pool: ProcessPoolExecutor | None = None
        self._next_worker_id = 0
        self._running = False
        self._fault_hook: Callable[[int, list[QueueItem]], Any] | None = None

        self.batch_processor = BatchProcessor(
            repository=repository,
            index=index,
            metrics=metrics,
            schedule_retry_fn=self.schedule_retry,
            on_index_generation=on_index_generation,
            get_process_pool_fn=self.get_process_pool,
            process_pool_threshold=settings.use_process_pool_threshold,
            max_retries=settings.max_retries,
            retry_base_delay_seconds=settings.retry_base_delay_seconds,
            retry_max_delay_seconds=settings.retry_max_delay_seconds,
        )

    def get_process_pool(self) -> ProcessPoolExecutor | None:
        """Lazily initialize ProcessPoolExecutor only when large CPU-bound batches arrive."""
        if self.settings.use_process_pool_threshold <= 0 or self.settings.process_pool_workers <= 0:
            return None
        if self._process_pool is None and self._running:
            self._process_pool = ProcessPoolExecutor(max_workers=self.settings.process_pool_workers)
        return self._process_pool

    def set_worker_fault_hook(self, hook: Callable[[int, list[QueueItem]], Any] | None) -> None:
        """Attach an optional fault-injection hook for testing worker crash recovery."""
        self._fault_hook = hook

    async def start(self) -> tuple[int, int]:
        """Hydrate persisted index segments, start supervised workers, and recover pending logs."""
        self._stop_event.clear()
        self._running = True

        loaded_docs, gen = await self.repository.load_persisted_index(self.index)
        if self._on_index_generation is not None:
            self._on_index_generation(gen)

        for _ in range(self.settings.worker_count):
            self._spawn_worker()

        # Recover any PENDING / PROCESSING / due RETRYING events left from a prior crash.
        recovered = await self.recover_pending_events()
        self._retry_poller_task = asyncio.create_task(
            self._due_retry_poller_loop(), name="log-due-retry-poller"
        )
        return loaded_docs, recovered

    def is_doc_active(self, doc_id: int) -> bool:
        """Return True if `doc_id` is queued, in-flight in a worker, or waiting on retry."""
        return self.queue.is_doc_active(doc_id) or (doc_id in self._scheduled_retry_doc_ids)

    def _spawn_worker(self) -> None:
        wid = self._next_worker_id
        self._next_worker_id += 1
        task = asyncio.create_task(self._supervised_worker(wid), name=f"log-worker-{wid}")
        self._worker_tasks[wid] = task
        self.metrics.set_active_workers(len(self._worker_tasks))

    async def _supervised_worker(self, wid: int) -> None:
        worker = ProcessingWorker(
            worker_id=wid,
            queue=self.queue,
            processor=self.batch_processor,
            batch_size=self.settings.batch_size,
            flush_interval=self.settings.batch_flush_interval_seconds,
            stop_event=self._stop_event,
            fault_hook_getter=lambda: self._fault_hook,
        )
        try:
            await worker.run()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("Processing worker %d crashed unexpectedly: %s", wid, exc)
            self.metrics.record_worker_crash()
            # Re-queue or dead-letter any un-committed items held by the crashed worker.
            if worker.in_flight_batch:
                await self.batch_processor._handle_transient_failure(worker.in_flight_batch, exc)
            # Replace crashed worker if engine is still running.
            if self._running and not self._stop_event.is_set():
                await asyncio.sleep(0.02)
                self._spawn_worker()
        finally:
            self._worker_tasks.pop(wid, None)
            self.metrics.set_active_workers(len(self._worker_tasks))

    async def schedule_retry(self, item: QueueItem, delay_seconds: float) -> None:
        """Schedule an exponential-backoff retry task for a failed QueueItem."""
        if not self._running or self._stop_event.is_set():
            return
        if item.doc_id is not None:
            self._scheduled_retry_doc_ids.add(item.doc_id)

        async def _delayed_requeue() -> None:
            try:
                await asyncio.sleep(delay_seconds)
                if self._stop_event.is_set():
                    return
                ok = await self.queue.enqueue_direct(item, timeout_seconds=2.0)
                if not ok:
                    logger.warning(
                        "Queue saturated during retry for doc_id=%s; remains pending in SQLite",
                        item.doc_id,
                    )
            except asyncio.CancelledError:
                return
            finally:
                if item.doc_id is not None:
                    self._scheduled_retry_doc_ids.discard(item.doc_id)

        t = asyncio.create_task(_delayed_requeue())
        self._retry_tasks.add(t)
        t.add_done_callback(self._retry_tasks.discard)

    async def recover_due_retries(self) -> int:
        """Enqueue due RETRYING logs that are not already waiting or being processed."""
        if not self._running or self._stop_event.is_set():
            return 0
        try:
            rows = await self.repository.get_due_retries_for_recovery(limit=500)
        except Exception as exc:
            logger.debug("Periodic due-retry poll skipped (%s)", exc)
            return 0

        enqueued = 0
        for row in rows:
            if self._stop_event.is_set():
                break
            doc_id = int(row["id"])
            if self.is_doc_active(doc_id):
                continue
            item = self._db_row_to_queue_item(row)
            if not await self.queue.enqueue_direct(item, timeout_seconds=0.1):
                break
            enqueued += 1
        return enqueued

    async def _due_retry_poller_loop(self) -> None:
        interval = max(0.02, self.settings.retry_poll_interval_seconds)
        while self._running and not self._stop_event.is_set():
            try:
                await asyncio.sleep(interval)
                if not self._running or self._stop_event.is_set():
                    break
                await self.recover_due_retries()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Due retry poller error: %s", exc)

    async def recover_pending_events(self) -> int:
        """Load unprocessed events from SQLite and enqueue them respectfully of queue bounds."""
        rows = await self.repository.get_pending_for_recovery(limit=10_000)
        if not rows:
            return 0

        items = [self._db_row_to_queue_item(r) for r in rows]
        if len(items) <= self.queue.maxsize // 2:
            enqueued = 0
            for item in items:
                if item.doc_id is not None and self.is_doc_active(item.doc_id):
                    continue
                if await self.queue.enqueue_direct(item, timeout_seconds=0.5):
                    enqueued += 1
            return enqueued

        # Large backlog: feed asynchronously in chunks so startup never blocks or overflows queue.
        async def _feeder() -> None:
            for item in items:
                if self._stop_event.is_set():
                    break
                if item.doc_id is not None and self.is_doc_active(item.doc_id):
                    continue
                while not self._stop_event.is_set():
                    if await self.queue.enqueue_direct(item, timeout_seconds=0.2):
                        break

        self._recovery_task = asyncio.create_task(_feeder(), name="log-recovery-feeder")
        return len(items)

    async def enqueue_dead_letter_retries(self, entries: list[dict[str, Any]]) -> int:
        """Re-enqueue dead-lettered events selected by /api/v1/admin/retry."""
        enqueued = 0
        for entry in entries:
            try:
                payload = json.loads(entry["raw_payload"])
            except Exception:
                payload = entry["raw_payload"]
            item = QueueItem(
                doc_id=entry["log_id"],
                payload=payload,
                enqueued_monotonic=time.monotonic(),
                attempt=0,
                raw_source="admin_retry",
            )
            if await self.queue.enqueue_direct(item, timeout_seconds=0.5):
                enqueued += 1
        return enqueued

    @staticmethod
    def _db_row_to_queue_item(row: dict[str, Any]) -> QueueItem:
        metadata = json.loads(row["metadata_json"]) if row.get("metadata_json") else None
        return QueueItem(
            doc_id=int(row["id"]),
            payload={
                "event_id": row["event_id"],
                "timestamp": row["timestamp"],
                "timestamp_ns": row["timestamp_ns"],
                "received_at": row["received_at"],
                "received_at_ns": row["received_at_ns"],
                "service": row["service"],
                "level": row["level"],
                "message": row["message"],
                "source": row.get("source", ""),
                "metadata": metadata,
            },
            enqueued_monotonic=time.monotonic(),
            attempt=int(row.get("retry_count", 0)),
            raw_source="recovery",
        )

    async def wait_until_idle(self, timeout_seconds: float = 10.0) -> bool:
        """Wait until queue is drained and active retry tasks complete (helpful for tests)."""
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            if (
                self.queue.is_empty()
                and not self._retry_tasks
                and (self._recovery_task is None or self._recovery_task.done())
            ):
                ok = await self.queue.wait_drained(
                    timeout_seconds=max(0.05, deadline - time.monotonic())
                )
                if ok and not self._retry_tasks:
                    return True
            await asyncio.sleep(0.01)
        return False

    async def stop(self) -> None:
        """Gracefully drain active queue items, flush DLQ, and shut down workers/pools."""
        self._running = False
        if self._retry_poller_task is not None and not self._retry_poller_task.done():
            self._retry_poller_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._retry_poller_task
        if self._recovery_task is not None and not self._recovery_task.done():
            self._recovery_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._recovery_task

        for rt in list(self._retry_tasks):
            rt.cancel()
        if self._retry_tasks:
            await asyncio.gather(*self._retry_tasks, return_exceptions=True)

        # Signal workers to drain remaining queued items and exit.
        self._stop_event.set()
        tasks = list(self._worker_tasks.values())
        if tasks:
            done, pending = await asyncio.wait(
                tasks, timeout=self.settings.shutdown_drain_timeout_seconds
            )
            for p in pending:
                p.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

        await self.batch_processor.flush_emergency_dlq()

        if self._process_pool is not None:
            self._process_pool.shutdown(wait=True, cancel_futures=True)
            self._process_pool = None

"""Concurrent asyncio worker pulling batches from the bounded queue."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Callable
from typing import Any

from app.processing.batch_processor import BatchProcessor
from app.processing.queue import BoundedLogQueue, QueueItem

logger = logging.getLogger(__name__)


class ProcessingWorker:
    """Async worker loop draining batches and executing BatchProcessor."""

    def __init__(
        self,
        worker_id: int,
        queue: BoundedLogQueue,
        processor: BatchProcessor,
        batch_size: int,
        flush_interval: float,
        stop_event: asyncio.Event,
        fault_hook_getter: Callable[[], Callable[[int, list[QueueItem]], Any] | None] | None = None,
    ) -> None:
        self.worker_id = worker_id
        self.queue = queue
        self.processor = processor
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.stop_event = stop_event
        self._fault_hook_getter = fault_hook_getter
        self.in_flight_batch: list[QueueItem] = []

    async def run(self) -> None:
        """Continuously consume batches until stop_event is set and queue is empty."""
        while True:
            if self.stop_event.is_set() and self.queue.qsize() == 0:
                break

            batch = await self.queue.get_batch(
                max_items=self.batch_size,
                flush_interval=self.flush_interval,
                stop_event=self.stop_event,
            )
            if not batch:
                if self.stop_event.is_set():
                    break
                continue

            self.in_flight_batch = batch
            try:
                hook = self._fault_hook_getter() if self._fault_hook_getter is not None else None
                if hook is not None:
                    res = hook(self.worker_id, batch)
                    if inspect.isawaitable(res):
                        await res
                await self.processor.process_batch(batch)
                # Clear only on clean completion so supervisor can recover crashed batches.
                self.in_flight_batch = []
            finally:
                self.queue.task_done_batch(len(batch), [item.doc_id for item in batch])

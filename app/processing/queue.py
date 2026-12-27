"""Bounded asyncio message queue with atomic slot reservation and backpressure."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class QueueItem:
    """Envelope passed from ingestion/recovery to processing workers."""

    doc_id: int | None
    payload: Any
    enqueued_monotonic: float
    attempt: int = 0
    raw_source: str = "ingestion"


class BoundedLogQueue:
    """Bounded async queue preventing unbounded memory growth under slow consumers."""

    def __init__(self, maxsize: int) -> None:
        if maxsize <= 0:
            raise ValueError("queue maxsize must be positive")
        self.maxsize = maxsize
        self._queue: asyncio.Queue[QueueItem] = asyncio.Queue()
        self._reserved: int = 0
        self._tracked_doc_ids: set[int] = set()
        self._space_event = asyncio.Event()
        self._space_event.set()
        self._drained_event = asyncio.Event()
        self._drained_event.set()

    def qsize(self) -> int:
        return self._queue.qsize()

    def reserved_count(self) -> int:
        return self._reserved

    def used_capacity(self) -> int:
        return self._queue.qsize() + self._reserved

    def is_empty(self) -> bool:
        return self._queue.empty() and self._reserved == 0

    def is_full(self) -> bool:
        return self.used_capacity() >= self.maxsize

    def is_doc_active(self, doc_id: int) -> bool:
        """Return True if `doc_id` is queued or currently being processed by a worker."""
        return doc_id in self._tracked_doc_ids

    def _update_space_event(self) -> None:
        if self.used_capacity() < self.maxsize:
            self._space_event.set()
        else:
            self._space_event.clear()

    async def reserve(self, count: int, timeout_seconds: float = 0.05) -> int:
        """Reserve exactly `count` queue slots or return 0 on timeout/backpressure."""
        if count <= 0 or count > self.maxsize:
            return 0

        deadline = time.monotonic() + max(0.0, timeout_seconds)
        while (self._queue.qsize() + self._reserved + count) > self.maxsize:
            self._space_event.clear()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return 0
            try:
                await asyncio.wait_for(self._space_event.wait(), timeout=remaining)
            except TimeoutError:
                return 0

        self._reserved += count
        self._drained_event.clear()
        self._update_space_event()
        return count

    async def reserve_up_to(self, desired: int, timeout_seconds: float = 0.05) -> int:
        """Reserve up to `desired` slots (at least 1 if space becomes available)."""
        if desired <= 0:
            return 0

        deadline = time.monotonic() + max(0.0, timeout_seconds)
        while self.used_capacity() >= self.maxsize:
            self._space_event.clear()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return 0
            try:
                await asyncio.wait_for(self._space_event.wait(), timeout=remaining)
            except TimeoutError:
                return 0

        available = self.maxsize - self.used_capacity()
        granted = min(desired, available)
        if granted > 0:
            self._reserved += granted
            self._drained_event.clear()
            self._update_space_event()
        return granted

    def enqueue_reserved(self, items: Sequence[QueueItem]) -> None:
        """Push items into previously reserved slots (non-blocking)."""
        count = len(items)
        for item in items:
            if item.doc_id is not None:
                self._tracked_doc_ids.add(item.doc_id)
            self._queue.put_nowait(item)
        self._reserved = max(0, self._reserved - count)
        if self.is_empty():
            self._drained_event.set()
        self._update_space_event()

    async def enqueue_direct(self, item: QueueItem, timeout_seconds: float = 1.0) -> bool:
        """Reserve 1 slot and enqueue an internal/test item cleanly."""
        granted = await self.reserve(1, timeout_seconds=timeout_seconds)
        if granted == 0:
            return False
        self.enqueue_reserved([item])
        return True

    def enqueue_nowait_unbounded_bypass(self, item: QueueItem) -> None:
        """Force-push an item directly (used strictly in fault-injection tests)."""
        if item.doc_id is not None:
            self._tracked_doc_ids.add(item.doc_id)
        self._queue.put_nowait(item)
        self._drained_event.clear()
        self._update_space_event()

    def release_reserved(self, count: int) -> None:
        """Release unused reserved slots synchronously and notify waiting producers."""
        if count <= 0:
            return
        self._reserved = max(0, self._reserved - count)
        if self.is_empty():
            self._drained_event.set()
        self._update_space_event()

    async def get_batch(
        self,
        max_items: int,
        flush_interval: float,
        stop_event: asyncio.Event,
    ) -> list[QueueItem]:
        """Dequeue up to `max_items` coalescing items arriving within `flush_interval`."""
        batch: list[QueueItem] = []

        while not batch:
            if stop_event.is_set() and self._queue.empty():
                return []
            try:
                first = await asyncio.wait_for(self._queue.get(), timeout=0.05)
                batch.append(first)
            except TimeoutError:
                continue

        deadline = time.monotonic() + max(0.001, flush_interval)
        while len(batch) < max_items:
            try:
                batch.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or stop_event.is_set():
                    break
                try:
                    nxt = await asyncio.wait_for(self._queue.get(), timeout=min(remaining, 0.01))
                    batch.append(nxt)
                except TimeoutError:
                    break

        if self.is_empty():
            self._drained_event.set()
        self._update_space_event()
        return batch

    def task_done_batch(self, count: int, doc_ids: Sequence[int | None] | None = None) -> None:
        if doc_ids:
            for doc_id in doc_ids:
                if doc_id is not None:
                    self._tracked_doc_ids.discard(doc_id)
        for _ in range(count):
            self._queue.task_done()
        if self.is_empty():
            self._drained_event.set()
        self._update_space_event()

    async def wait_drained(self, timeout_seconds: float | None = None) -> bool:
        """Wait until all queued items have been dequeued and marked task_done."""
        try:
            async with asyncio.timeout(timeout_seconds):
                await self._queue.join()
            return True
        except TimeoutError:
            return False

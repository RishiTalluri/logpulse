"""Monotonic high-resolution latency and throughput metrics registry."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = idx - lo
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * frac


@dataclass(slots=True)
class MetricsSnapshot:
    """Point-in-time snapshot of all engine performance counters and latencies."""

    uptime_seconds: float
    total_logs_received: int
    total_logs_processed: int
    failed_processing_attempts: int
    duplicate_events_rejected: int
    queue_rejections: int
    current_queue_size: int
    queue_capacity: int
    queue_high_watermark: int
    active_workers: int
    worker_crashes: int
    retries_scheduled: int
    dead_letter_events: int
    avg_processing_latency_ms: float
    p95_processing_latency_ms: float
    p99_processing_latency_ms: float
    messages_per_second: float
    overall_messages_per_second: float
    avg_search_execution_time_ms: float
    p95_search_execution_time_ms: float
    cache_hits: int
    cache_misses: int
    cache_errors: int
    cache_hit_ratio: float
    avg_database_write_latency_ms: float
    p95_database_write_latency_ms: float


class MetricsRegistry:
    """Thread-safe metrics collector using monotonic high-resolution timers."""

    def __init__(self, max_samples: int = 10_000, throughput_window_seconds: float = 10.0) -> None:
        self._lock = threading.Lock()
        self._start_monotonic = time.monotonic()
        self._max_samples = max_samples
        self._throughput_window = throughput_window_seconds

        self.total_logs_received = 0
        self.total_logs_processed = 0
        self.failed_processing_attempts = 0
        self.duplicate_events_rejected = 0
        self.queue_rejections = 0
        self.queue_high_watermark = 0
        self.active_workers = 0
        self.worker_crashes = 0
        self.retries_scheduled = 0
        self.dead_letter_events = 0

        self.cache_hits = 0
        self.cache_misses = 0
        self.cache_errors = 0

        self._processing_latencies: deque[float] = deque(maxlen=max_samples)
        self._search_latencies: deque[float] = deque(maxlen=max_samples)
        self._db_write_latencies: deque[float] = deque(maxlen=max_samples)
        # Recent throughput samples: (monotonic_ts, processed_count)
        self._throughput_events: deque[tuple[float, int]] = deque()

    def record_received(self, count: int = 1) -> None:
        with self._lock:
            self.total_logs_received += count

    def record_duplicate_rejected(self, count: int = 1) -> None:
        with self._lock:
            self.duplicate_events_rejected += count

    def record_queue_rejection(self, count: int = 1) -> None:
        with self._lock:
            self.queue_rejections += count

    def observe_queue_size(self, size: int) -> None:
        with self._lock:
            if size > self.queue_high_watermark:
                self.queue_high_watermark = size

    def record_processed(self, count: int, latencies_ms: list[float]) -> None:
        now = time.monotonic()
        with self._lock:
            self.total_logs_processed += count
            self._processing_latencies.extend(latencies_ms)
            self._throughput_events.append((now, count))
            cutoff = now - self._throughput_window
            while self._throughput_events and self._throughput_events[0][0] < cutoff:
                self._throughput_events.popleft()

    def record_failed_attempt(self, count: int = 1) -> None:
        with self._lock:
            self.failed_processing_attempts += count

    def record_retry_scheduled(self, count: int = 1) -> None:
        with self._lock:
            self.retries_scheduled += count

    def record_dead_letter(self, count: int = 1) -> None:
        with self._lock:
            self.dead_letter_events += count

    def record_worker_crash(self) -> None:
        with self._lock:
            self.worker_crashes += 1

    def set_active_workers(self, count: int) -> None:
        with self._lock:
            self.active_workers = count

    def record_db_write_latency(self, duration_ms: float) -> None:
        with self._lock:
            self._db_write_latencies.append(duration_ms)

    def record_search_execution(self, duration_ms: float, cache_hit: bool | None) -> None:
        with self._lock:
            self._search_latencies.append(duration_ms)
            if cache_hit is True:
                self.cache_hits += 1
            elif cache_hit is False:
                self.cache_misses += 1

    def record_cache_error(self) -> None:
        with self._lock:
            self.cache_errors += 1

    def snapshot(self, current_queue_size: int = 0, queue_capacity: int = 0) -> MetricsSnapshot:
        now = time.monotonic()
        with self._lock:
            uptime = max(1e-6, now - self._start_monotonic)

            cutoff = now - self._throughput_window
            while self._throughput_events and self._throughput_events[0][0] < cutoff:
                self._throughput_events.popleft()
            window_count = sum(c for _, c in self._throughput_events)
            window_span = min(uptime, self._throughput_window)
            recent_mps = window_count / max(1e-6, window_span) if window_count > 0 else 0.0
            overall_mps = self.total_logs_processed / uptime

            proc_sorted = sorted(self._processing_latencies)
            search_sorted = sorted(self._search_latencies)
            db_sorted = sorted(self._db_write_latencies)

            proc_avg = sum(proc_sorted) / len(proc_sorted) if proc_sorted else 0.0
            search_avg = sum(search_sorted) / len(search_sorted) if search_sorted else 0.0
            db_avg = sum(db_sorted) / len(db_sorted) if db_sorted else 0.0

            cache_total = self.cache_hits + self.cache_misses
            hit_ratio = (self.cache_hits / cache_total) if cache_total > 0 else 0.0

            return MetricsSnapshot(
                uptime_seconds=round(uptime, 3),
                total_logs_received=self.total_logs_received,
                total_logs_processed=self.total_logs_processed,
                failed_processing_attempts=self.failed_processing_attempts,
                duplicate_events_rejected=self.duplicate_events_rejected,
                queue_rejections=self.queue_rejections,
                current_queue_size=current_queue_size,
                queue_capacity=queue_capacity,
                queue_high_watermark=self.queue_high_watermark,
                active_workers=self.active_workers,
                worker_crashes=self.worker_crashes,
                retries_scheduled=self.retries_scheduled,
                dead_letter_events=self.dead_letter_events,
                avg_processing_latency_ms=round(proc_avg, 4),
                p95_processing_latency_ms=round(_percentile(proc_sorted, 95.0), 4),
                p99_processing_latency_ms=round(_percentile(proc_sorted, 99.0), 4),
                messages_per_second=round(recent_mps, 2),
                overall_messages_per_second=round(overall_mps, 2),
                avg_search_execution_time_ms=round(search_avg, 4),
                p95_search_execution_time_ms=round(_percentile(search_sorted, 95.0), 4),
                cache_hits=self.cache_hits,
                cache_misses=self.cache_misses,
                cache_errors=self.cache_errors,
                cache_hit_ratio=round(hit_ratio, 4),
                avg_database_write_latency_ms=round(db_avg, 4),
                p95_database_write_latency_ms=round(_percentile(db_sorted, 95.0), 4),
            )

"""Common health, stats, metrics, and error response schemas."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ErrorResponse(BaseModel):
    detail: str
    error_type: str | None = None
    context: dict[str, Any] | None = None


class ComponentHealth(BaseModel):
    status: str
    latency_ms: float | None = None
    detail: str | None = None


class HealthResponse(BaseModel):
    status: str = Field(description="healthy, degraded, or unhealthy")
    uptime_seconds: float
    components: dict[str, ComponentHealth]


class StatsResponse(BaseModel):
    total_logs: int
    pending: int
    processing: int
    indexed: int
    retrying: int
    dead_letter: int
    failed_events_open: int
    indexed_documents: int
    unique_terms: int
    total_postings: int
    index_segments: int
    index_generation: int
    queue_size: int
    queue_capacity: int
    active_workers: int


class MetricsResponse(BaseModel):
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

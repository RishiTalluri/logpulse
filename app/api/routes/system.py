"""System health, services, statistics, and performance metrics endpoints."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.responses import JSONResponse

from app.api.dependencies import EngineContainer, get_engine
from app.api.schemas.common import ComponentHealth, HealthResponse, MetricsResponse, StatsResponse
from app.api.schemas.logs import ServiceInfoOut, ServicesResponse
from app.storage.database import DatabaseUnavailableError

router = APIRouter()


@router.get("/services", response_model=ServicesResponse, summary="List registered services")
async def list_services(engine: EngineContainer = Depends(get_engine)) -> ServicesResponse:
    try:
        rows = await engine.repository.list_services()
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    services = [
        ServiceInfoOut(
            name=r["name"],
            first_seen_at=r["first_seen_at"],
            last_seen_at=r["last_seen_at"],
            log_count=int(r["log_count"]),
        )
        for r in rows
    ]
    return ServicesResponse(services=services, total=len(services))


@router.get("/stats", response_model=StatsResponse, summary="Processing and index statistics")
async def get_stats(engine: EngineContainer = Depends(get_engine)) -> StatsResponse:
    try:
        db_stats = await engine.repository.get_storage_stats()
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    snap = engine.metrics.snapshot(
        current_queue_size=engine.queue.qsize(),
        queue_capacity=engine.queue.maxsize,
    )
    return StatsResponse(
        total_logs=db_stats["total_logs"],
        pending=db_stats["pending"],
        processing=db_stats["processing"],
        indexed=db_stats["indexed"],
        retrying=db_stats["retrying"],
        dead_letter=db_stats["dead_letter"],
        failed_events_open=db_stats["failed_events_open"],
        indexed_documents=engine.index.document_count,
        unique_terms=engine.index.term_count,
        total_postings=engine.index.total_postings,
        index_segments=db_stats["index_segments"],
        index_generation=db_stats["index_generation"],
        queue_size=engine.queue.qsize(),
        queue_capacity=engine.queue.maxsize,
        active_workers=snap.active_workers,
    )


@router.get("/health", response_model=HealthResponse, summary="Application health probe")
async def health_check(
    engine: EngineContainer = Depends(get_engine),
) -> HealthResponse | JSONResponse:
    db_ok, db_ms, db_err = await asyncio.to_thread(engine.db.check_health_sync)
    redis_ok, redis_ms, redis_err = await engine.cache.check_health()

    snap = engine.metrics.snapshot(
        current_queue_size=engine.queue.qsize(),
        queue_capacity=engine.queue.maxsize,
    )
    pipeline_ok = engine.collector.accepting and snap.active_workers > 0

    overall = "healthy"
    http_status = status.HTTP_200_OK
    if not db_ok or not pipeline_ok:
        overall = "unhealthy"
        http_status = status.HTTP_503_SERVICE_UNAVAILABLE
    elif not redis_ok and engine.settings.redis_enabled:
        overall = "degraded"

    body = HealthResponse(
        status=overall,
        uptime_seconds=snap.uptime_seconds,
        components={
            "database": ComponentHealth(
                status="up" if db_ok else "down",
                latency_ms=round(db_ms, 3),
                detail=db_err,
            ),
            "redis": ComponentHealth(
                status="up"
                if redis_ok
                else ("disabled" if not engine.settings.redis_enabled else "down"),
                latency_ms=round(redis_ms, 3) if redis_ok else None,
                detail=redis_err,
            ),
            "pipeline": ComponentHealth(
                status="up" if pipeline_ok else "down",
                detail=(
                    f"active_workers={snap.active_workers}, "
                    f"queue={snap.current_queue_size}/{snap.queue_capacity}"
                ),
            ),
        },
    )
    if http_status != status.HTTP_200_OK:
        return JSONResponse(status_code=http_status, content=body.model_dump())
    return body


@router.get("/metrics", response_model=MetricsResponse, summary="Engine performance metrics")
async def get_metrics(engine: EngineContainer = Depends(get_engine)) -> MetricsResponse:
    snap = engine.metrics.snapshot(
        current_queue_size=engine.queue.qsize(),
        queue_capacity=engine.queue.maxsize,
    )
    return MetricsResponse(
        uptime_seconds=snap.uptime_seconds,
        total_logs_received=snap.total_logs_received,
        total_logs_processed=snap.total_logs_processed,
        failed_processing_attempts=snap.failed_processing_attempts,
        duplicate_events_rejected=snap.duplicate_events_rejected,
        queue_rejections=snap.queue_rejections,
        current_queue_size=snap.current_queue_size,
        queue_capacity=snap.queue_capacity,
        queue_high_watermark=snap.queue_high_watermark,
        active_workers=snap.active_workers,
        worker_crashes=snap.worker_crashes,
        retries_scheduled=snap.retries_scheduled,
        dead_letter_events=snap.dead_letter_events,
        avg_processing_latency_ms=snap.avg_processing_latency_ms,
        p95_processing_latency_ms=snap.p95_processing_latency_ms,
        p99_processing_latency_ms=snap.p99_processing_latency_ms,
        messages_per_second=snap.messages_per_second,
        overall_messages_per_second=snap.overall_messages_per_second,
        avg_search_execution_time_ms=snap.avg_search_execution_time_ms,
        p95_search_execution_time_ms=snap.p95_search_execution_time_ms,
        cache_hits=snap.cache_hits,
        cache_misses=snap.cache_misses,
        cache_errors=snap.cache_errors,
        cache_hit_ratio=snap.cache_hit_ratio,
        avg_database_write_latency_ms=snap.avg_database_write_latency_ms,
        p95_database_write_latency_ms=snap.p95_database_write_latency_ms,
    )

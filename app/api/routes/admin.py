"""Administrative endpoints for index rebuilding, failed event inspection, and retries."""

from __future__ import annotations

import time
from concurrent.futures import ProcessPoolExecutor

from fastapi import APIRouter, Body, Depends, HTTPException, Query, status

from app.api.dependencies import EngineContainer, get_engine, require_admin_api_key
from app.api.schemas.admin import (
    FailedEventOut,
    FailedEventsResponse,
    ReindexResponse,
    RetryFailedRequest,
    RetryFailedResponse,
)
from app.indexing.tokenizer import tokenize_batch_worker
from app.storage.database import DatabaseUnavailableError

router = APIRouter(prefix="/admin", dependencies=[Depends(require_admin_api_key)])


def _parallel_tokenize(
    rows: list[tuple[int, str]], pool: ProcessPoolExecutor, chunk_size: int = 1000
) -> list[tuple[int, str, dict[str, list[int]]]]:
    chunks = [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]
    merged: list[tuple[int, str, dict[str, list[int]]]] = []
    for res in pool.map(tokenize_batch_worker, chunks):
        merged.extend(res)
    return merged


@router.post("/reindex", response_model=ReindexResponse, summary="Rebuild inverted index from DB")
async def trigger_reindex(engine: EngineContainer = Depends(get_engine)) -> ReindexResponse:
    """Rebuild both persisted and in-memory inverted index from stored INDEXED logs."""
    t0 = time.perf_counter()

    pool = engine.pipeline.get_process_pool()
    threshold = engine.settings.use_process_pool_threshold

    def _tokenize_fn(
        rows: list[tuple[int, str]],
    ) -> list[tuple[int, str, dict[str, list[int]]]]:
        if pool is not None and threshold > 0 and len(rows) >= threshold:
            return _parallel_tokenize(rows, pool)
        return tokenize_batch_worker(rows)

    try:
        docs_count, term_count, new_gen = await engine.repository.rebuild_index_from_logs(
            engine.index,
            parallel_tokenize_fn=_tokenize_fn,
        )
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    engine.cache.set_generation(new_gen)
    duration_ms = (time.perf_counter() - t0) * 1000.0
    return ReindexResponse(
        status="completed",
        documents_indexed=docs_count,
        unique_terms=term_count,
        index_generation=new_gen,
        duration_ms=round(duration_ms, 3),
    )


@router.get("/failed", response_model=FailedEventsResponse, summary="Inspect dead-lettered events")
async def list_failed_events(
    status_filter: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=50, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    engine: EngineContainer = Depends(get_engine),
) -> FailedEventsResponse:
    try:
        total, records = await engine.repository.list_failed_events(
            status=status_filter, limit=limit, offset=offset
        )
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    items = [
        FailedEventOut(
            id=r.id,
            event_id=r.event_id,
            raw_payload=r.raw_payload,
            error_type=r.error_type,
            error_message=r.error_message,
            retry_count=r.retry_count,
            status=r.status,
            created_at=r.created_at,
            last_failed_at=r.last_failed_at,
            log_id=r.log_id,
        )
        for r in records
    ]
    return FailedEventsResponse(
        total=total, count=len(items), limit=limit, offset=offset, items=items
    )


@router.post("/retry", response_model=RetryFailedResponse, summary="Retry dead-lettered events")
async def retry_failed_events(
    body: RetryFailedRequest | None = Body(default=None),
    engine: EngineContainer = Depends(get_engine),
) -> RetryFailedResponse:
    req = body or RetryFailedRequest()
    try:
        entries = await engine.repository.prepare_failed_events_for_retry(
            event_ids=req.event_ids,
            failed_ids=req.failed_ids,
            limit=req.limit,
        )
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    requeued = await engine.pipeline.enqueue_dead_letter_retries(entries)
    return RetryFailedResponse(selected=len(entries), requeued=requeued)

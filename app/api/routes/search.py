"""Log search endpoint combining inverted index lookups, filters, and Redis caching."""

from __future__ import annotations

import asyncio
import time
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.api.dependencies import EngineContainer, get_engine
from app.api.routes.logs import record_to_schema
from app.api.schemas.search import SearchResponse
from app.cache.redis_cache import build_cache_key
from app.indexing.query_engine import QuerySyntaxError
from app.ingestion.validator import VALID_LEVELS, EventValidationError, parse_iso_timestamp
from app.storage.database import DatabaseUnavailableError
from app.storage.repository import SearchFilters, decode_cursor

router = APIRouter()


def _expand_csv_params(values: list[str] | None) -> tuple[str, ...]:
    if not values:
        return ()
    out: list[str] = []
    for raw in values:
        for part in raw.split(","):
            cleaned = part.strip()
            if cleaned:
                out.append(cleaned)
    return tuple(dict.fromkeys(out))


@router.get(
    "/search",
    response_model=SearchResponse,
    summary="Search logs using inverted index, boolean/phrase queries, and structured filters",
)
async def search_logs(
    q: str | None = Query(default=None, description="Keyword or boolean query (AND/OR/NOT)"),
    phrase: str | None = Query(default=None, description="Exact phrase sequence to match"),
    operator: str = Query(default="AND", description="Default boolean operator: AND or OR"),
    level: list[str] | None = Query(
        default=None, description="Severity filter (repeatable or comma-separated)"
    ),
    service: list[str] | None = Query(
        default=None, description="Service filter (repeatable or comma-separated)"
    ),
    start_time: str | None = Query(
        default=None, description="ISO-8601 start timestamp (inclusive)"
    ),
    end_time: str | None = Query(default=None, description="ISO-8601 end timestamp (inclusive)"),
    limit: int = Query(default=50, ge=1, description="Page size"),
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    cursor: str | None = Query(default=None, description="Opaque keyset pagination cursor"),
    sort: str = Query(default="desc", description="Chronological sort order: asc or desc"),
    engine: EngineContainer = Depends(get_engine),
) -> SearchResponse:
    """Execute indexed keyword/boolean/phrase search combined with structured SQLite filters."""
    t0 = time.perf_counter()

    op_norm = operator.strip().upper()
    if op_norm not in {"AND", "OR"}:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="operator must be 'AND' or 'OR'",
        )
    typed_op: Literal["AND", "OR"] = op_norm  # type: ignore[assignment]

    sort_norm = sort.strip().lower()
    if sort_norm not in {"asc", "desc"}:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="sort must be 'asc' or 'desc'",
        )
    typed_sort: Literal["asc", "desc"] = sort_norm  # type: ignore[assignment]

    if limit > engine.settings.max_search_limit:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"limit cannot exceed {engine.settings.max_search_limit}",
        )

    levels_raw = _expand_csv_params(level)
    levels_norm: list[str] = []
    for lvl in levels_raw:
        up = lvl.upper()
        if up not in VALID_LEVELS:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Invalid level {lvl!r}; must be one of {sorted(VALID_LEVELS)}",
            )
        levels_norm.append(up)
    levels_tuple = tuple(dict.fromkeys(levels_norm))
    services_tuple = _expand_csv_params(service)

    start_ns: int | None = None
    end_ns: int | None = None
    try:
        if start_time is not None:
            _, start_ns = parse_iso_timestamp(start_time)
        if end_time is not None:
            _, end_ns = parse_iso_timestamp(end_time)
    except EventValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc

    if start_ns is not None and end_ns is not None and start_ns > end_ns:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="start_time must be less than or equal to end_time",
        )

    if cursor is not None:
        try:
            decode_cursor(cursor)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
            ) from exc

    cache_key = build_cache_key(
        index_generation=engine.cache.current_generation,
        q=q,
        phrase=phrase,
        operator=typed_op,
        services=services_tuple,
        levels=levels_tuple,
        start_time_ns=start_ns,
        end_time_ns=end_ns,
        limit=limit,
        offset=offset,
        cursor=cursor,
        sort=typed_sort,
    )

    cached = await engine.cache.get(cache_key)
    if cached is not None:
        exec_ms = (time.perf_counter() - t0) * 1000.0
        engine.metrics.record_search_execution(exec_ms, cache_hit=True)
        cached["execution_time_ms"] = round(exec_ms, 4)
        cached["cache_hit"] = True
        return SearchResponse(**cached)

    try:
        candidate_ids = await asyncio.to_thread(
            engine.query_engine.execute, q=q, phrase=phrase, operator=typed_op
        )
    except QuerySyntaxError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc

    filters = SearchFilters(
        services=services_tuple,
        levels=levels_tuple,
        start_time_ns=start_ns,
        end_time_ns=end_ns,
        limit=limit,
        offset=offset,
        cursor=cursor,
        sort=typed_sort,
    )

    try:
        total, records, next_cursor = await engine.repository.search_logs(candidate_ids, filters)
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc

    exec_ms = (time.perf_counter() - t0) * 1000.0
    engine.metrics.record_search_execution(exec_ms, cache_hit=False)

    items_out = [record_to_schema(r).model_dump() for r in records]
    response_payload = {
        "total": total,
        "count": len(items_out),
        "limit": limit,
        "offset": offset,
        "next_cursor": next_cursor,
        "execution_time_ms": round(exec_ms, 4),
        "cache_hit": False,
        "query_info": {
            "q": q,
            "phrase": phrase,
            "operator": typed_op,
            "levels": list(levels_tuple),
            "services": list(services_tuple),
            "sort": typed_sort,
            "index_candidates": len(candidate_ids) if candidate_ids is not None else None,
        },
        "items": items_out,
    }
    await engine.cache.set(cache_key, response_payload)
    return SearchResponse(**response_payload)

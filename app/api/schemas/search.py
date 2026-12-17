"""Search API response schemas."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from app.api.schemas.logs import LogRecordOut


class SearchResponse(BaseModel):
    total: int
    count: int
    limit: int
    offset: int
    next_cursor: str | None = None
    execution_time_ms: float
    cache_hit: bool
    query_info: dict[str, Any]
    items: list[LogRecordOut]

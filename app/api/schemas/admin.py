"""Administrative endpoint schemas (reindex, failed inspection, retries)."""

from __future__ import annotations

from pydantic import BaseModel, Field


class ReindexResponse(BaseModel):
    status: str
    documents_indexed: int
    unique_terms: int
    index_generation: int
    duration_ms: float


class FailedEventOut(BaseModel):
    id: int
    event_id: str | None = None
    raw_payload: str
    error_type: str
    error_message: str
    retry_count: int
    status: str
    created_at: str
    last_failed_at: str
    log_id: int | None = None


class FailedEventsResponse(BaseModel):
    total: int
    count: int
    limit: int
    offset: int
    items: list[FailedEventOut]


class RetryFailedRequest(BaseModel):
    event_ids: list[str] | None = Field(default=None)
    failed_ids: list[int] | None = Field(default=None)
    limit: int = Field(default=100, ge=1, le=5000)


class RetryFailedResponse(BaseModel):
    selected: int
    requeued: int

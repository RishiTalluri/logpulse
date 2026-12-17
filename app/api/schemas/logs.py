"""Log ingestion and retrieval Pydantic schemas."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class LogEventIn(BaseModel):
    """Schema documenting an incoming log event."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "event_id": "evt_1001",
                "timestamp": "2026-12-17T10:30:00Z",
                "service": "payment-service",
                "level": "ERROR",
                "message": "Payment gateway connection timeout",
                "source": "payment_gateway",
                "metadata": {"transaction_id": "TXN1024", "retry_count": 3},
            }
        }
    )

    event_id: str | None = Field(default=None, description="Unique event identifier")
    timestamp: datetime | str | None = Field(
        default=None, description="ISO-8601 event creation timestamp"
    )
    service: str = Field(..., min_length=1, max_length=128, description="Originating service")
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        ..., description="Severity level"
    )
    message: str = Field(..., description="Log message text")
    source: str | None = Field(default="", description="Originating component or module")
    metadata: dict[str, Any] | None = Field(default=None, description="Optional structured JSON")


class BulkLogRequest(BaseModel):
    """Schema documenting a bulk log ingestion request."""

    events: list[dict[str, Any]] = Field(..., min_length=1)


class LogAcceptedResponse(BaseModel):
    event_id: str
    status: str
    received_at: str


class BulkErrorItem(BaseModel):
    index: int
    event_id: str | None = None
    reason: str
    error_type: str


class BulkLogAcceptedResponse(BaseModel):
    accepted: int
    duplicates_rejected: int
    malformed_rejected: int
    queue_rejected: int
    accepted_event_ids: list[str]
    duplicate_event_ids: list[str]
    errors: list[BulkErrorItem]


class LogRecordOut(BaseModel):
    event_id: str
    timestamp: str
    received_at: str
    service: str
    level: str
    message: str
    normalized_message: str | None = None
    source: str
    metadata: dict[str, Any] | None = None
    extracted_metadata: dict[str, Any] | None = None
    status: str
    retry_count: int
    last_error: str | None = None
    processed_at: str | None = None


class ServiceInfoOut(BaseModel):
    name: str
    first_seen_at: str
    last_seen_at: str
    log_count: int


class ServicesResponse(BaseModel):
    services: list[ServiceInfoOut]
    total: int

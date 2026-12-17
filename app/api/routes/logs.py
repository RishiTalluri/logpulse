"""Log ingestion and retrieval endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException, status
from fastapi.responses import JSONResponse

from app.api.dependencies import EngineContainer, get_engine
from app.api.schemas.logs import (
    BulkErrorItem,
    BulkLogAcceptedResponse,
    BulkLogRequest,
    LogAcceptedResponse,
    LogEventIn,
    LogRecordOut,
)
from app.ingestion.collector import (
    DuplicateEventError,
    QueueFullError,
    ServiceShuttingDownError,
)
from app.ingestion.validator import EventValidationError
from app.storage.database import DatabaseUnavailableError
from app.storage.repository import LogRecord

router = APIRouter()


def record_to_schema(rec: LogRecord) -> LogRecordOut:
    return LogRecordOut(
        event_id=rec.event_id,
        timestamp=rec.timestamp,
        received_at=rec.received_at,
        service=rec.service,
        level=rec.level,
        message=rec.message,
        normalized_message=rec.normalized_message,
        source=rec.source,
        metadata=rec.metadata,
        extracted_metadata=rec.extracted_metadata,
        status=rec.status,
        retry_count=rec.retry_count,
        last_error=rec.last_error,
        processed_at=rec.processed_at,
    )


@router.post(
    "/logs",
    response_model=LogAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a single log event",
)
async def submit_log(
    payload: LogEventIn,
    engine: EngineContainer = Depends(get_engine),
) -> LogAcceptedResponse | JSONResponse:
    """Validate, durably stage, and enqueue a single log event for async indexing."""
    try:
        res = await engine.collector.ingest_single(payload.model_dump(exclude_unset=True))
        return LogAcceptedResponse(
            event_id=res.event_id,
            status=res.status,
            received_at=res.received_at,
        )
    except ServiceShuttingDownError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc
    except EventValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    except DuplicateEventError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except QueueFullError as exc:
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={"detail": str(exc), "error_type": "queue_full"},
            headers={"Retry-After": "1"},
        )
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc


@router.post(
    "/logs/bulk",
    response_model=BulkLogAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit multiple log events in bulk",
)
async def submit_logs_bulk(
    body: BulkLogRequest | list[Any] = Body(...),
    engine: EngineContainer = Depends(get_engine),
) -> BulkLogAcceptedResponse | JSONResponse:
    """Ingest a batch of logs; isolates malformed or duplicate items per event."""
    raw_events = body if isinstance(body, list) else body.events
    if not raw_events:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Bulk payload must contain at least one event",
        )

    try:
        res = await engine.collector.ingest_bulk(raw_events)
        return BulkLogAcceptedResponse(
            accepted=res.accepted,
            duplicates_rejected=res.duplicates_rejected,
            malformed_rejected=res.malformed_rejected,
            queue_rejected=res.queue_rejected,
            accepted_event_ids=res.accepted_event_ids,
            duplicate_event_ids=res.duplicate_event_ids,
            errors=[
                BulkErrorItem(
                    index=e.index,
                    event_id=e.event_id,
                    reason=e.reason,
                    error_type=e.error_type,
                )
                for e in res.errors
            ],
        )
    except ServiceShuttingDownError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc
    except EventValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    except QueueFullError as exc:
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={"detail": str(exc), "error_type": "queue_full"},
            headers={"Retry-After": "1"},
        )
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc


@router.get(
    "/logs/{event_id}",
    response_model=LogRecordOut,
    summary="Retrieve a specific log by event_id",
)
async def get_log(
    event_id: str,
    engine: EngineContainer = Depends(get_engine),
) -> LogRecordOut:
    try:
        rec = await engine.repository.get_log_by_event_id(event_id)
    except DatabaseUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc
    if rec is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=f"Log {event_id!r} not found"
        )
    return record_to_schema(rec)

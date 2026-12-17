"""Event validation, timestamp normalization, and metadata extraction."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from app.storage.repository import StagedLogInput

VALID_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
_UTC_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class EventValidationError(ValueError):
    """Raised when an incoming or queued log payload is malformed."""


def datetime_to_ns(dt: datetime) -> tuple[str, int]:
    """Normalize a datetime to UTC ISO-8601 string and exact epoch nanoseconds."""
    utc_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    delta = utc_dt - _UTC_EPOCH
    ns = (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000
    return utc_dt.isoformat().replace("+00:00", "Z"), ns


def parse_iso_timestamp(value: str | datetime) -> tuple[str, int]:
    """Parse an ISO-8601 timestamp string or datetime into UTC ISO string and epoch ns."""
    if isinstance(value, datetime):
        return datetime_to_ns(value)
    if not isinstance(value, str):
        raise EventValidationError("timestamp must be an ISO-8601 string")
    raw = value.strip()
    if not raw:
        raise EventValidationError("timestamp must not be empty")
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise EventValidationError(f"Invalid ISO-8601 timestamp: {value!r}") from exc
    return datetime_to_ns(dt)


def validate_raw_event(payload: Any) -> StagedLogInput:
    """Validate and normalize a raw log event dictionary into a StagedLogInput."""
    if not isinstance(payload, dict):
        raise EventValidationError("Event payload must be a JSON object")

    now_iso, now_ns = datetime_to_ns(datetime.now(UTC))

    # event_id: auto-generate when omitted or None; reject invalid types or blank strings.
    raw_eid = payload.get("event_id")
    if raw_eid is None:
        event_id = f"evt_{uuid.uuid4().hex}"
    elif isinstance(raw_eid, str):
        event_id = raw_eid.strip()
        if not event_id or len(event_id) > 128:
            raise EventValidationError("event_id must be 1..128 non-whitespace characters")
    else:
        raise EventValidationError("event_id must be a string")

    # timestamp: optional (defaults to ingestion time), but must parse cleanly if present.
    if "timestamp" in payload and payload["timestamp"] is not None:
        ts_iso, ts_ns = parse_iso_timestamp(payload["timestamp"])
    elif "timestamp" in payload and payload["timestamp"] is None:
        raise EventValidationError("timestamp cannot be null")
    else:
        ts_iso, ts_ns = now_iso, now_ns

    # service: required non-empty string.
    raw_service = payload.get("service")
    if not isinstance(raw_service, str) or not raw_service.strip():
        raise EventValidationError("service must be a non-empty string")
    service = raw_service.strip()
    if len(service) > 128:
        raise EventValidationError("service must be <= 128 characters")

    # level: required severity enum.
    raw_level = payload.get("level")
    if not isinstance(raw_level, str) or not raw_level.strip():
        raise EventValidationError("level must be a valid log severity string")
    level = raw_level.strip().upper()
    if level not in VALID_LEVELS:
        raise EventValidationError(
            f"level must be one of {sorted(VALID_LEVELS)}, got {raw_level!r}"
        )

    # message: required string.
    raw_message = payload.get("message")
    if not isinstance(raw_message, str):
        raise EventValidationError("message must be a string")

    # source: optional string.
    raw_source = payload.get("source")
    if raw_source is None:
        source = ""
    elif isinstance(raw_source, str):
        source = raw_source.strip()
        if len(source) > 256:
            raise EventValidationError("source must be <= 256 characters")
    else:
        raise EventValidationError("source must be a string")

    # metadata: optional JSON object dict.
    raw_metadata = payload.get("metadata")
    metadata_json: str | None = None
    if raw_metadata is not None:
        if not isinstance(raw_metadata, dict):
            raise EventValidationError("metadata must be a JSON object")
        try:
            metadata_json = json.dumps(
                raw_metadata, separators=(",", ":"), sort_keys=True, allow_nan=False
            )
        except (TypeError, ValueError) as exc:
            raise EventValidationError(f"metadata is not valid strict JSON: {exc}") from exc

    return StagedLogInput(
        event_id=event_id,
        timestamp=ts_iso,
        timestamp_ns=ts_ns,
        received_at=now_iso,
        received_at_ns=now_ns,
        service=service,
        level=level,
        message=raw_message,
        source=source,
        metadata_json=metadata_json,
    )


def extract_metadata(metadata: dict[str, Any] | None, max_depth: int = 3) -> dict[str, Any] | None:
    """Extract normalized key names and scalar attributes from structured log metadata."""
    if not metadata:
        return None

    flattened: dict[str, Any] = {}

    def _walk(prefix: str, obj: dict[str, Any], depth: int) -> None:
        for k, v in obj.items():
            key_name = f"{prefix}.{k}" if prefix else str(k)
            if isinstance(v, dict) and depth < max_depth:
                _walk(key_name, v, depth + 1)
            elif isinstance(v, str | int | float | bool) or v is None:
                flattened[key_name] = v
            elif isinstance(v, list):
                flattened[key_name] = len(v)

    _walk("", metadata, 1)
    return {
        "keys": sorted(flattened.keys()),
        "key_count": len(flattened),
        "fields": flattened,
    }

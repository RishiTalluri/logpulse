"""Unit tests for event validation, timestamps, and metadata extraction."""

import pytest

from app.ingestion.validator import (
    EventValidationError,
    extract_metadata,
    parse_iso_timestamp,
    validate_raw_event,
)


def test_validate_raw_event_valid_and_auto_id() -> None:
    staged = validate_raw_event(
        {
            "service": "payment-service",
            "level": "error",
            "message": "Gateway timeout",
            "timestamp": "2026-12-17T10:30:00Z",
            "source": "gateway",
            "metadata": {"transaction_id": "TXN1024", "retry_count": 3},
        }
    )
    assert staged.event_id.startswith("evt_")
    assert staged.level == "ERROR"
    assert staged.service == "payment-service"
    assert staged.timestamp == "2026-12-17T10:30:00Z"


def test_parse_iso_timestamp_normalizes_timezone() -> None:
    iso, ns_ist = parse_iso_timestamp("2026-12-17T16:00:00+05:30")
    iso_utc, ns_utc = parse_iso_timestamp("2026-12-17T10:30:00Z")
    assert iso == iso_utc == "2026-12-17T10:30:00Z"
    assert ns_ist == ns_utc


@pytest.mark.parametrize(
    "bad_payload",
    [
        "not-a-dict",
        {"level": "INFO", "message": "ok"},
        {"service": "   ", "level": "INFO", "message": "ok"},
        {"service": "auth", "level": "TRACE", "message": "ok"},
        {"service": "auth", "level": "INFO", "message": None},
        {"service": "auth", "level": "INFO", "message": "ok", "timestamp": "bad-date"},
        {"service": "auth", "level": "INFO", "message": "ok", "event_id": ""},
        {"service": "auth", "level": "INFO", "message": "ok", "metadata": ["not", "dict"]},
        {"service": "auth", "level": "INFO", "message": "ok", "metadata": {"x": float("nan")}},
    ],
)
def test_validate_raw_event_rejects_malformed(bad_payload) -> None:
    with pytest.raises(EventValidationError):
        validate_raw_event(bad_payload)


def test_extract_metadata_flattens_nested_fields() -> None:
    extracted = extract_metadata({"txn": "T1", "nested": {"retries": 2}, "tags": ["a", "b"]})
    assert extracted is not None
    assert extracted["key_count"] == 3
    assert extracted["fields"]["txn"] == "T1"
    assert extracted["fields"]["nested.retries"] == 2
    assert extracted["fields"]["tags"] == 2

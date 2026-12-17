"""Integration tests for restart persistence, pending recovery, shutdown, and generator."""

from __future__ import annotations

import asyncio

import pytest

from app.ingestion.producer import GeneratorConfig, run_log_generator
from app.ingestion.validator import validate_raw_event


@pytest.mark.asyncio
async def test_restart_preserves_index_and_recovers_pending_events(make_harness) -> None:
    # Phase 1: ingest and commit evt_p1, then also stage evt_p2 directly as PENDING
    # (simulating an ungraceful process crash right after durable write before indexing).
    h1 = await make_harness(db_name="restart_test.db")
    r = await h1.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_p1",
            "timestamp": "2026-12-17T09:00:00Z",
            "service": "billing",
            "level": "INFO",
            "message": "Invoice generated cleanly",
        },
    )
    assert r.status_code == 202
    assert await h1.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Stop workers first, then insert an unprocessed PENDING row directly into SQLite
    # to simulate an acknowledged event left in storage before crash.
    await h1.engine.pipeline.stop()
    staged_pending = validate_raw_event(
        {
            "event_id": "evt_p2",
            "timestamp": "2026-12-17T09:05:00Z",
            "service": "billing",
            "level": "ERROR",
            "message": "Recovered pending invoice failure",
        }
    )
    await h1.engine.repository.stage_single_event(staged_pending)

    # Phase 2: fresh app instance opening the exact same SQLite DB!
    h2 = await make_harness(db_name="restart_test.db")
    assert await h2.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Persisted segment for evt_p1 AND recovered evt_p2 should both be searchable.
    s1 = await h2.client.get("/api/v1/search", params={"q": "invoice", "sort": "asc"})
    assert s1.status_code == 200
    assert [i["event_id"] for i in s1.json()["items"]] == ["evt_p1", "evt_p2"]


@pytest.mark.asyncio
async def test_graceful_shutdown_drains_in_flight_logs(make_harness) -> None:
    h = await make_harness(db_name="shutdown_drain.db", batch_size=25)
    events = [
        {
            "event_id": f"evt_sd_{i}",
            "timestamp": "2026-12-17T10:00:00Z",
            "service": "checkout",
            "level": "INFO",
            "message": f"Checkout step {i} completed",
        }
        for i in range(60)
    ]
    res = await h.client.post("/api/v1/logs/bulk", json={"events": events})
    assert res.status_code == 202

    # Trigger shutdown immediately without explicit wait_until_idle
    h.engine.collector.accepting = False
    await h.engine.pipeline.stop()

    stats = await h.engine.repository.get_storage_stats()
    assert stats["indexed"] == 60
    assert stats["pending"] == 0


@pytest.mark.asyncio
async def test_synthetic_multi_service_generator(harness) -> None:
    cfg = GeneratorConfig(
        total_events=250,
        services=["auth-service", "payment-service", "order-service"],
        error_frequency=0.25,
        batch_size=25,
        out_of_order_ratio=0.2,
        duplicate_ratio=0.05,
        malformed_ratio=0.04,
        seed=123,
    )
    report = await run_log_generator(harness.client, cfg)
    assert report.total_sent == 250
    assert report.accepted > 200
    assert report.http_errors == 0
    assert await harness.engine.pipeline.wait_until_idle(timeout_seconds=10.0)

    stats = (await harness.client.get("/api/v1/stats")).json()
    assert stats["indexed"] == report.accepted
    await asyncio.sleep(0)

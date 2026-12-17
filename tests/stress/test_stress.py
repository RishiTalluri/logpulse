"""Stress tests covering concurrent ingestion, queue saturation, and high-volume search."""

from __future__ import annotations

import asyncio

import pytest

from app.ingestion.producer import GeneratorConfig, run_log_generator


@pytest.mark.stress
@pytest.mark.asyncio
async def test_concurrent_producers_multiple_workers_and_high_volume_search(make_harness) -> None:
    h = await make_harness(
        db_name="stress_5k.db",
        queue_capacity=5000,
        worker_count=4,
        batch_size=200,
        batch_flush_interval_seconds=0.02,
    )

    report = await run_log_generator(
        h.client,
        GeneratorConfig(
            total_events=5000,
            services=["auth-service", "payment-service", "order-service", "inventory-service"],
            error_frequency=0.2,
            batch_size=100,
            out_of_order_ratio=0.15,
            duplicate_ratio=0.02,
            malformed_ratio=0.01,
            seed=42,
        ),
    )
    assert report.http_errors == 0
    assert report.accepted > 4500
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=20.0)

    stats = (await h.client.get("/api/v1/stats")).json()
    assert stats["indexed"] == report.accepted
    assert stats["pending"] == 0

    # Concurrent search storm (100 concurrent queries across workers)
    queries = [
        {"q": "payment timeout", "limit": 50},
        {"phrase": "login successful", "limit": 50},
        {"q": "database OR retry", "operator": "OR", "level": "ERROR,CRITICAL", "limit": 50},
        {"service": "payment-service", "sort": "desc", "limit": 50},
    ]

    async def _query_task(idx: int) -> int:
        r = await h.client.get("/api/v1/search", params=queries[idx % len(queries)])
        return r.status_code

    # Concurrent search storm across two waves: cold-cache misses then warm-cache hits
    codes_wave1 = await asyncio.gather(*(_query_task(i) for i in range(50)))
    codes_wave2 = await asyncio.gather(*(_query_task(i) for i in range(50)))
    assert all(c == 200 for c in codes_wave1 + codes_wave2)

    metrics = (await h.client.get("/api/v1/metrics")).json()
    assert metrics["cache_hits"] > 0
    assert metrics["total_logs_processed"] == report.accepted


@pytest.mark.stress
@pytest.mark.asyncio
async def test_queue_saturation_under_concurrent_burst(make_harness) -> None:
    h = await make_harness(
        db_name="stress_sat.db",
        queue_capacity=20,
        worker_count=2,
        batch_size=10,
        enqueue_timeout_seconds=0.005,
    )

    async def _burst_sender(idx: int) -> int:
        resp = await h.client.post(
            "/api/v1/logs",
            json={
                "event_id": f"evt_burst_{idx}",
                "timestamp": "2026-12-17T10:30:00Z",
                "service": "burst-svc",
                "level": "INFO",
                "message": f"Burst event {idx}",
            },
        )
        return resp.status_code

    codes = await asyncio.gather(*(_burst_sender(i) for i in range(80)))
    assert all(c in (202, 429) for c in codes)
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=10.0)

    accepted = codes.count(202)
    stats = (await h.client.get("/api/v1/stats")).json()
    assert stats["indexed"] == accepted
    assert stats["total_logs"] == accepted

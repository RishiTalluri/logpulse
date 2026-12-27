"""Fault-tolerance and reliability tests covering all Module G failure scenarios."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.processing.queue import QueueItem


@pytest.mark.asyncio
async def test_worker_crash_triggers_supervisor_recovery_without_data_loss(make_harness) -> None:
    h = await make_harness(
        db_name="worker_crash.db",
        worker_count=1,
        batch_size=10,
        max_retries=2,
        retry_base_delay_seconds=0.02,
    )
    crashed_once = False

    def _crash_first_batch(worker_id: int, batch: list[QueueItem]) -> None:
        nonlocal crashed_once
        if not crashed_once:
            crashed_once = True
            raise RuntimeError("Simulated worker fatal crash")

    h.engine.pipeline.set_worker_fault_hook(_crash_first_batch)

    resp = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_crash_survive",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "worker-test",
            "level": "ERROR",
            "message": "Survived worker crash",
        },
    )
    assert resp.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    rec = await h.client.get("/api/v1/logs/evt_crash_survive")
    assert rec.status_code == 200
    assert rec.json()["status"] == "INDEXED"

    metrics = (await h.client.get("/api/v1/metrics")).json()
    assert metrics["worker_crashes"] == 1
    assert metrics["active_workers"] == 1


@pytest.mark.asyncio
async def test_malformed_queued_message_isolated_to_dead_letter(make_harness) -> None:
    h = await make_harness(db_name="malformed_queue.db", worker_count=2)

    # Inject a malformed payload directly into the queue alongside a valid event.
    h.engine.queue.enqueue_nowait_unbounded_bypass(
        QueueItem(doc_id=None, payload={"bad_field": 123}, enqueued_monotonic=time.monotonic())
    )
    ok_resp = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_good_neighbor",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "api",
            "level": "INFO",
            "message": "Good neighbor event",
        },
    )
    assert ok_resp.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Valid event succeeded and workers survived.
    assert (await h.client.get("/api/v1/logs/evt_good_neighbor")).json()["status"] == "INDEXED"

    # Malformed queued item is inspectable via /admin/failed.
    failed = (await h.client.get("/api/v1/admin/failed", headers=h.admin_headers)).json()
    assert failed["total"] == 1
    assert failed["items"][0]["status"] == "DEAD_LETTER"
    assert failed["items"][0]["error_type"] == "EventValidationError"


@pytest.mark.asyncio
async def test_database_unavailable_backoff_retry_and_dlq_recovery(make_harness) -> None:
    h = await make_harness(
        db_name="db_outage.db",
        worker_count=1,
        max_retries=2,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=0.1,
    )

    # Stage an event while DB is healthy, then immediately break DB before commit
    # (pause workers briefly or disable DB right after staging).
    # First test ingestion rejection when DB is down:
    h.engine.db.simulated_unavailable = True
    down_resp = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_db_down",
            "service": "db-svc",
            "level": "ERROR",
            "message": "Should get 503",
        },
    )
    assert down_resp.status_code == 503
    health_down = await h.client.get("/api/v1/health")
    assert health_down.status_code == 503
    assert health_down.json()["status"] == "unhealthy"
    h.engine.db.simulated_unavailable = False

    # Now test transient DB failure during worker processing -> exponential backoff retry!
    # Intercept commit_indexed_batch once to simulate temporary DB outage during processing.
    orig_commit = h.engine.repository.commit_indexed_batch
    fail_calls = 0

    async def _flaky_commit(items, **kwargs):
        nonlocal fail_calls
        fail_calls += 1
        if fail_calls == 1:
            from app.storage.database import DatabaseUnavailableError

            raise DatabaseUnavailableError("Transient DB lock outage")
        return await orig_commit(items, **kwargs)

    h.engine.repository.commit_indexed_batch = _flaky_commit  # type: ignore[method-assign]
    r2 = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_transient_db",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "db-svc",
            "level": "ERROR",
            "message": "Transient recovery test",
        },
    )
    assert r2.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)
    assert (await h.client.get("/api/v1/logs/evt_transient_db")).json()["status"] == "INDEXED"
    assert (await h.client.get("/api/v1/metrics")).json()["retries_scheduled"] >= 1

    # Exhaust max_retries -> DEAD_LETTER, inspect via /admin/failed, retry via /admin/retry
    h.engine.repository.commit_indexed_batch = orig_commit  # type: ignore[method-assign]
    always_fail_calls = 0

    async def _always_fail(items, **kwargs):
        nonlocal always_fail_calls
        always_fail_calls += 1
        from app.storage.database import DatabaseUnavailableError

        raise DatabaseUnavailableError("Persistent DB failure")

    h.engine.repository.commit_indexed_batch = _always_fail  # type: ignore[method-assign]
    r3 = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_dlq_1",
            "timestamp": "2026-12-17T10:31:00Z",
            "service": "db-svc",
            "level": "CRITICAL",
            "message": "Exhaust retries into dead letter",
        },
    )
    assert r3.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)
    assert always_fail_calls == 3  # initial attempt + 2 retries

    dlq = (
        await h.client.get(
            "/api/v1/admin/failed",
            params={"status": "DEAD_LETTER"},
            headers=h.admin_headers,
        )
    ).json()
    assert dlq["total"] == 1
    assert dlq["items"][0]["event_id"] == "evt_dlq_1"

    # Fix DB and trigger /api/v1/admin/retry!
    h.engine.repository.commit_indexed_batch = orig_commit  # type: ignore[method-assign]
    retry_resp = await h.client.post(
        "/api/v1/admin/retry",
        json={"event_ids": ["evt_dlq_1"]},
        headers=h.admin_headers,
    )
    assert retry_resp.status_code == 200
    assert retry_resp.json()["requeued"] == 1
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    assert (await h.client.get("/api/v1/logs/evt_dlq_1")).json()["status"] == "INDEXED"


@pytest.mark.asyncio
async def test_redis_unavailable_graceful_degradation(make_harness) -> None:
    h = await make_harness(db_name="redis_down.db")
    await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_r1",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "cache-test",
            "level": "INFO",
            "message": "Redis outage resilience",
        },
    )
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    h.engine.cache.simulated_unavailable = True
    health = await h.client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json()["status"] == "degraded"
    assert health.json()["components"]["redis"]["status"] == "down"

    search = await h.client.get("/api/v1/search", params={"q": "resilience"})
    assert search.status_code == 200
    assert search.json()["cache_hit"] is False
    assert search.json()["total"] == 1


@pytest.mark.asyncio
async def test_real_unreachable_redis_url_trips_circuit_gracefully(tmp_path) -> None:
    import httpx

    from app.config import Settings
    from app.main import create_app

    cfg = Settings(
        db_path=str(tmp_path / "unreachable_redis.db"),
        redis_enabled=True,
        redis_url="redis://127.0.0.1:59999/0",
        redis_socket_timeout=0.05,
        redis_circuit_cooldown_seconds=5.0,
        use_process_pool_threshold=0,
    )
    app = create_app(settings=cfg, redis_client=None)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client,
    ):
        r = await client.post(
            "/api/v1/logs",
            json={
                "event_id": "evt_real_redis_down",
                "timestamp": "2026-12-17T10:30:00Z",
                "service": "edge",
                "level": "INFO",
                "message": "Works without live redis daemon",
            },
        )
        assert r.status_code == 202
        assert await app.state.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

        s = await client.get("/api/v1/search", params={"q": "daemon"})
        assert s.status_code == 200
        assert s.json()["total"] == 1
        assert s.json()["cache_hit"] is False
        assert (await client.get("/api/v1/health")).json()["status"] == "degraded"


@pytest.mark.asyncio
async def test_process_pool_offload_on_large_batch_and_reindex(make_harness) -> None:
    h = await make_harness(
        db_name="proc_pool.db",
        queue_capacity=500,
        worker_count=2,
        batch_size=100,
        use_process_pool_threshold=50,
    )
    events = [
        {
            "event_id": f"evt_pp_{i}",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "compute-svc",
            "level": "INFO",
            "message": f"Parallel tokenization workload item {i}",
        }
        for i in range(80)
    ]
    res = await h.client.post("/api/v1/logs/bulk", json={"events": events})
    assert res.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=15.0)

    reindex = await h.client.post("/api/v1/admin/reindex", headers=h.admin_headers)
    assert reindex.status_code == 200
    assert reindex.json()["documents_indexed"] == 80
    assert (await h.client.get("/api/v1/search", params={"q": "workload"})).json()["total"] == 80


@pytest.mark.asyncio
async def test_queue_full_backpressure_returns_429_without_orphans(make_harness) -> None:
    h = await make_harness(
        db_name="queue_full.db",
        queue_capacity=3,
        worker_count=1,
        enqueue_timeout_seconds=0.01,
    )

    gate = asyncio.Event()

    async def _stall_worker(worker_id: int, batch: list[QueueItem]) -> None:
        await gate.wait()

    h.engine.pipeline.set_worker_fault_hook(_stall_worker)

    # First request is dequeued by the single worker and stalls at gate.wait().
    # Next 3 fill queue_capacity=3; remaining requests get 429!
    statuses: list[int] = []
    first = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_qf_0",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "bp",
            "level": "INFO",
            "message": "Backpressure item 0",
        },
    )
    statuses.append(first.status_code)
    await asyncio.sleep(0.03)

    for i in range(1, 10):
        r = await h.client.post(
            "/api/v1/logs",
            json={
                "event_id": f"evt_qf_{i}",
                "timestamp": "2026-12-17T10:30:00Z",
                "service": "bp",
                "level": "INFO",
                "message": f"Backpressure item {i}",
            },
        )
        statuses.append(r.status_code)

    gate.set()
    assert 429 in statuses
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Every accepted event (202) was persisted & indexed; rejected 429s left NO orphaned rows.
    accepted_count = sum(1 for s in statuses if s == 202)
    stats = (await h.client.get("/api/v1/stats")).json()
    assert stats["total_logs"] == accepted_count
    assert stats["indexed"] == accepted_count
    assert (await h.client.get("/api/v1/metrics")).json()["queue_rejections"] == statuses.count(429)

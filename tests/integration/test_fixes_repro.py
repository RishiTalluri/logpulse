"""Repro and regression tests for Fixes 1-4."""

from __future__ import annotations

import asyncio
import json
import time

import httpx
import pytest

from app.config import Settings
from app.ingestion.producer import GeneratorConfig, run_log_generator
from app.ingestion.validator import validate_raw_event
from app.processing.queue import QueueItem


@pytest.mark.asyncio
async def test_fix1_reindex_during_concurrent_ingestion_does_not_lose_logs(make_harness) -> None:
    h = await make_harness(db_name="fix1_reindex.db", worker_count=2, batch_size=10)

    initial = [
        {
            "event_id": f"evt_init_{i}",
            "timestamp": "2026-12-17T10:00:00Z",
            "service": "orders",
            "level": "INFO",
            "message": f"Initial order event {i}",
        }
        for i in range(40)
    ]
    r0 = await h.client.post("/api/v1/logs/bulk", json={"events": initial})
    assert r0.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Intercept rebuild_index_from_logs snapshot read so we deterministically commit
    # new logs right between the snapshot read and the segment swap.
    injected = asyncio.Event()
    orig_run_read = h.engine.db.run_read
    snapshot_seen = False

    async def _hooked_run_read(fn):
        nonlocal snapshot_seen
        res = await orig_run_read(fn)
        if not snapshot_seen and isinstance(res, list) and len(res) == 40:
            snapshot_seen = True
            during = [
                {
                    "event_id": f"evt_during_{i}",
                    "timestamp": "2026-12-17T10:01:00Z",
                    "service": "orders",
                    "level": "ERROR",
                    "message": f"Concurrent ingestion during reindex {i}",
                }
                for i in range(20)
            ]
            r1 = await h.client.post("/api/v1/logs/bulk", json={"events": during})
            assert r1.status_code == 202
            assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)
            injected.set()
        return res

    h.engine.db.run_read = _hooked_run_read  # type: ignore[method-assign]
    try:
        headers = (
            {"X-API-Key": h.settings.admin_api_key}
            if getattr(h.settings, "admin_api_key", None)
            else {}
        )
        reindex_resp = await h.client.post("/api/v1/admin/reindex", headers=headers)
        assert reindex_resp.status_code == 200
        assert injected.is_set()
    finally:
        h.engine.db.run_read = orig_run_read  # type: ignore[method-assign]

    stats = (await h.client.get("/api/v1/stats")).json()
    assert stats["indexed"] == 60
    assert stats["indexed_documents"] == 60

    search_during = (await h.client.get("/api/v1/search", params={"q": "concurrent"})).json()
    assert search_during["total"] == 20

    # Verify disk index_segments did not lose the 20 logs across restart either.
    h2 = await make_harness(db_name="fix1_reindex.db")
    search_after_restart = (
        await h2.client.get("/api/v1/search", params={"q": "concurrent"})
    ).json()
    assert search_after_restart["total"] == 20


@pytest.mark.asyncio
async def test_fix2_retrying_log_after_restart_is_picked_up_periodically(make_harness) -> None:
    # Phase 1: stage a log and mark it RETRYING with a future next_retry_at_ns.
    h1 = await make_harness(db_name="fix2_retrying.db")
    await h1.engine.pipeline.stop()

    staged = validate_raw_event(
        {
            "event_id": "evt_retrying_restart",
            "timestamp": "2026-12-17T10:00:00Z",
            "service": "billing",
            "level": "ERROR",
            "message": "Future retrying log after restart",
        }
    )
    doc_id, inserted = await h1.engine.repository.stage_single_event(staged)
    assert inserted is True
    future_ns = time.time_ns() + 200_000_000  # 200ms after startup
    await h1.engine.repository.mark_events_retrying(
        [(doc_id, 1, future_ns, "Simulated DB outage before restart")]
    )

    # Phase 2: restart before next_retry_at_ns is due, then wait past due time.
    h2 = await make_harness(db_name="fix2_retrying.db")
    await asyncio.sleep(0.5)

    rec = await h2.client.get("/api/v1/logs/evt_retrying_restart")
    assert rec.status_code == 200
    assert rec.json()["status"] == "INDEXED"

    # Also verify periodic recovery does not duplicate-enqueue an item already being processed.
    gate = asyncio.Event()
    calls = 0

    async def _slow_once(worker_id: int, batch: list[QueueItem]) -> None:
        nonlocal calls
        calls += 1
        await gate.wait()

    h2.engine.pipeline.set_worker_fault_hook(_slow_once)
    staged2 = validate_raw_event(
        {
            "event_id": "evt_no_double_queue",
            "timestamp": "2026-12-17T10:05:00Z",
            "service": "billing",
            "level": "INFO",
            "message": "Busy worker item",
        }
    )
    doc_id2, _ = await h2.engine.repository.stage_single_event(staged2)
    await h2.engine.repository.mark_events_retrying([(doc_id2, 1, time.time_ns() - 1_000_000, "x")])
    await asyncio.sleep(0.35)
    assert h2.engine.queue.qsize() == 0
    assert calls == 1
    gate.set()
    assert await h2.engine.pipeline.wait_until_idle(timeout_seconds=5.0)
    assert (await h2.client.get("/api/v1/logs/evt_no_double_queue")).json()["status"] == "INDEXED"


@pytest.mark.asyncio
async def test_fix3_producer_retries_429_503_and_resends_only_rejected() -> None:
    # 1. Single event mode: 429 (Retry-After) -> 503 -> 202, same event_id reused.
    seen_single_ids: list[str] = []
    single_attempts = 0

    async def _single_handler(request: httpx.Request) -> httpx.Response:
        nonlocal single_attempts
        single_attempts += 1
        body = json.loads(request.content.decode())
        seen_single_ids.append(body["event_id"])
        if single_attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0.02"}, json={"detail": "full"})
        if single_attempts == 2:
            return httpx.Response(503, json={"detail": "db down"})
        return httpx.Response(
            202,
            json={"event_id": body["event_id"], "status": "PENDING", "received_at": "2026Z"},
        )

    t0 = time.perf_counter()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_single_handler), base_url="http://mock"
    ) as client:
        rep_single = await run_log_generator(
            client,
            GeneratorConfig(
                total_events=1,
                batch_size=1,
                duplicate_ratio=0.0,
                malformed_ratio=0.0,
                max_retries=3,
                retry_base_delay_seconds=0.01,
                retry_max_delay_seconds=0.05,
                seed=7,
            ),
        )
    elapsed = time.perf_counter() - t0
    assert single_attempts == 3
    assert len(set(seen_single_ids)) == 1
    assert elapsed >= 0.02
    assert rep_single.accepted == 1
    assert rep_single.http_errors == 0

    # 2. Bulk partial rejection: resend ONLY rejected events (same event_id).
    bulk_batches_sent: list[list[str]] = []

    async def _bulk_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode())
        eids = [ev["event_id"] for ev in body["events"]]
        bulk_batches_sent.append(eids)
        if len(bulk_batches_sent) == 1:
            # Accept first 2, reject last 2 with queue_full
            return httpx.Response(
                202,
                json={
                    "accepted": 2,
                    "duplicates_rejected": 0,
                    "malformed_rejected": 0,
                    "queue_rejected": 2,
                    "accepted_event_ids": eids[:2],
                    "duplicate_event_ids": [],
                    "errors": [
                        {
                            "index": 2,
                            "event_id": eids[2],
                            "reason": "full",
                            "error_type": "queue_full",
                        },
                        {
                            "index": 3,
                            "event_id": eids[3],
                            "reason": "full",
                            "error_type": "queue_full",
                        },
                    ],
                },
            )
        if len(bulk_batches_sent) == 2:
            return httpx.Response(503, json={"detail": "db down"})
        return httpx.Response(
            202,
            json={
                "accepted": len(eids),
                "duplicates_rejected": 0,
                "malformed_rejected": 0,
                "queue_rejected": 0,
                "accepted_event_ids": eids,
                "duplicate_event_ids": [],
                "errors": [],
            },
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_bulk_handler), base_url="http://mock"
    ) as client:
        rep_bulk = await run_log_generator(
            client,
            GeneratorConfig(
                total_events=4,
                services=["svc-a"],
                batch_size=4,
                duplicate_ratio=0.0,
                malformed_ratio=0.0,
                max_retries=3,
                retry_base_delay_seconds=0.01,
                retry_max_delay_seconds=0.05,
                seed=9,
            ),
        )
    assert len(bulk_batches_sent) == 3
    assert len(bulk_batches_sent[0]) == 4
    assert bulk_batches_sent[1] == bulk_batches_sent[0][2:]
    assert bulk_batches_sent[2] == bulk_batches_sent[0][2:]
    assert rep_bulk.accepted == 4
    assert rep_bulk.queue_rejected == 0
    assert rep_bulk.http_errors == 0

    # 3. Retry cap: stop after max_retries when server keeps returning 429.
    capped_calls = 0

    async def _always_429(request: httpx.Request) -> httpx.Response:
        nonlocal capped_calls
        capped_calls += 1
        return httpx.Response(429, headers={"Retry-After": "0.005"}, json={"detail": "full"})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_always_429), base_url="http://mock"
    ) as client:
        rep_cap = await run_log_generator(
            client,
            GeneratorConfig(
                total_events=1,
                batch_size=1,
                duplicate_ratio=0.0,
                malformed_ratio=0.0,
                max_retries=2,
                retry_base_delay_seconds=0.005,
                retry_max_delay_seconds=0.01,
            ),
        )
    assert capped_calls == 3  # 1 initial + 2 retries
    assert rep_cap.accepted == 0
    assert rep_cap.queue_rejected == 1


@pytest.mark.asyncio
async def test_fix4_admin_endpoints_require_configured_api_key(tmp_path, monkeypatch) -> None:
    from app.main import create_app

    # 1. No key configured -> reject all /api/v1/admin endpoints.
    monkeypatch.delenv("LOG_ENGINE_ADMIN_API_KEY", raising=False)
    cfg_none = Settings(db_path=str(tmp_path / "no_key.db"), redis_enabled=False)
    app_none = create_app(settings=cfg_none)
    async with (
        app_none.router.lifespan_context(app_none),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_none), base_url="http://testserver"
        ) as client,
    ):
        for method, path in [
            ("GET", "/api/v1/admin/failed"),
            ("POST", "/api/v1/admin/reindex"),
            ("POST", "/api/v1/admin/retry"),
        ]:
            resp = await client.request(method, path, headers={"X-API-Key": "anything"})
            assert resp.status_code in (401, 403, 503)

    # 2. Key configured via env var -> reject missing/wrong key, accept valid key.
    monkeypatch.setenv("LOG_ENGINE_ADMIN_API_KEY", "secret-admin-123")
    monkeypatch.setenv("LOG_ENGINE_DB_PATH", str(tmp_path / "with_key.db"))
    monkeypatch.setenv("LOG_ENGINE_REDIS_ENABLED", "false")
    cfg_env = Settings.from_env()
    assert cfg_env.admin_api_key == "secret-admin-123"
    app_key = create_app(settings=cfg_env)
    async with (
        app_key.router.lifespan_context(app_key),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_key), base_url="http://testserver"
        ) as client,
    ):
        assert (await client.get("/api/v1/admin/failed")).status_code == 401
        assert (
            await client.get("/api/v1/admin/failed", headers={"X-API-Key": "wrong"})
        ).status_code == 403
        assert (
            await client.get("/api/v1/admin/failed", headers={"X-API-Key": "secret-admin-123"})
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/admin/reindex",
                headers={"Authorization": "Bearer secret-admin-123"},
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/admin/retry",
                headers={"X-API-Key": "secret-admin-123"},
            )
        ).status_code == 200

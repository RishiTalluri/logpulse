"""End-to-end integration tests for ingestion, indexing, search, filters, and Redis caching."""

from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_single_bulk_and_search_end_to_end(make_harness) -> None:
    h = await make_harness(batch_size=10, batch_flush_interval_seconds=0.01)

    # 1. Single log submission
    resp = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_1001",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "payment-service",
            "level": "ERROR",
            "message": "Payment gateway connection timeout",
            "source": "payment_gateway",
            "metadata": {"transaction_id": "TXN1024", "retry_count": 3},
        },
    )
    assert resp.status_code == 202
    assert resp.json()["event_id"] == "evt_1001"

    # Duplicate single event rejected with 409
    dup = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_1001",
            "timestamp": "2026-12-17T10:30:00Z",
            "service": "payment-service",
            "level": "ERROR",
            "message": "Duplicate",
        },
    )
    assert dup.status_code == 409

    # 2. Bulk submission with out-of-order timestamps, duplicate, and malformed event
    bulk = await h.client.post(
        "/api/v1/logs/bulk",
        json={
            "events": [
                {
                    "event_id": "evt_1002",
                    "timestamp": "2026-12-17T10:25:00Z",  # earlier than evt_1001!
                    "service": "auth-service",
                    "level": "INFO",
                    "message": "User login successful",
                },
                {
                    "event_id": "evt_1003",
                    "timestamp": "2026-12-17T10:35:00Z",
                    "service": "payment-service",
                    "level": "CRITICAL",
                    "message": "Payment gateway connection refused after timeout",
                },
                {
                    "event_id": "evt_1001",  # already exists in DB
                    "service": "payment-service",
                    "level": "ERROR",
                    "message": "Duplicate of 1001",
                },
                {
                    "service": "auth-service",
                    "level": "INVALID_LEVEL",
                    "message": "Malformed event",
                },
            ]
        },
    )
    assert bulk.status_code == 202
    bdata = bulk.json()
    assert bdata["accepted"] == 2
    assert bdata["duplicates_rejected"] == 1
    assert bdata["malformed_rejected"] == 1

    # Also support bare list payload on /logs/bulk
    bare_bulk = await h.client.post(
        "/api/v1/logs/bulk",
        json=[
            {
                "event_id": "evt_1004",
                "timestamp": "2026-12-17T10:40:00Z",
                "service": "order-service",
                "level": "WARNING",
                "message": "Slow payment response from gateway",
            }
        ],
    )
    assert bare_bulk.status_code == 202
    assert bare_bulk.json()["accepted"] == 1

    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Retrieve single log
    get_res = await h.client.get("/api/v1/logs/evt_1001")
    assert get_res.status_code == 200
    rec = get_res.json()
    assert rec["status"] == "INDEXED"
    assert rec["extracted_metadata"]["fields"]["transaction_id"] == "TXN1024"

    missing = await h.client.get("/api/v1/logs/nonexistent_id")
    assert missing.status_code == 404

    # Keyword + AND + chronological sorting (desc vs asc)
    s1 = await h.client.get("/api/v1/search", params={"q": "payment timeout", "sort": "asc"})
    assert s1.status_code == 200
    d1 = s1.json()
    assert d1["cache_hit"] is False
    assert [item["event_id"] for item in d1["items"]] == ["evt_1001", "evt_1003"]

    # Second identical search hits Redis cache!
    s1_cached = await h.client.get("/api/v1/search", params={"q": "payment timeout", "sort": "asc"})
    assert s1_cached.status_code == 200
    assert s1_cached.json()["cache_hit"] is True

    # Exact phrase search
    s_phrase = await h.client.get("/api/v1/search", params={"phrase": "gateway connection timeout"})
    assert s_phrase.status_code == 200
    assert [item["event_id"] for item in s_phrase.json()["items"]] == ["evt_1001"]

    # OR boolean + level + service + time range filtering
    s_filtered = await h.client.get(
        "/api/v1/search",
        params={
            "q": "login timeout",
            "operator": "OR",
            "level": "ERROR,CRITICAL",
            "start_time": "2026-12-17T10:29:00Z",
            "end_time": "2026-12-17T10:36:00Z",
            "sort": "desc",
        },
    )
    assert s_filtered.status_code == 200
    assert [item["event_id"] for item in s_filtered.json()["items"]] == ["evt_1003", "evt_1001"]

    # Pagination (limit/offset and cursor)
    p1 = await h.client.get("/api/v1/search", params={"sort": "asc", "limit": 2, "offset": 0})
    assert p1.status_code == 200
    p1_data = p1.json()
    assert p1_data["total"] == 4
    assert [i["event_id"] for i in p1_data["items"]] == ["evt_1002", "evt_1001"]
    assert p1_data["next_cursor"] is not None

    p2 = await h.client.get(
        "/api/v1/search", params={"sort": "asc", "limit": 2, "cursor": p1_data["next_cursor"]}
    )
    assert [i["event_id"] for i in p2.json()["items"]] == ["evt_1003", "evt_1004"]

    # Cache invalidation on new log ingestion (prevents stale cached results)
    new_post = await h.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_1005",
            "timestamp": "2026-12-17T10:45:00Z",
            "service": "payment-service",
            "level": "ERROR",
            "message": "Another payment timeout occurred",
        },
    )
    assert new_post.status_code == 202
    assert await h.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    s1_after = await h.client.get("/api/v1/search", params={"q": "payment timeout", "sort": "asc"})
    assert s1_after.json()["cache_hit"] is False
    assert [item["event_id"] for item in s1_after.json()["items"]] == [
        "evt_1001",
        "evt_1003",
        "evt_1005",
    ]

    # Services, stats, health, metrics
    svcs = await h.client.get("/api/v1/services")
    assert svcs.status_code == 200
    assert {s["name"] for s in svcs.json()["services"]} == {
        "auth-service",
        "order-service",
        "payment-service",
    }

    stats = (await h.client.get("/api/v1/stats")).json()
    assert stats["indexed"] == 5
    assert stats["indexed_documents"] == 5

    health = await h.client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json()["status"] == "healthy"

    metrics = (await h.client.get("/api/v1/metrics")).json()
    assert metrics["total_logs_processed"] == 5
    assert metrics["duplicate_events_rejected"] == 2
    assert metrics["cache_hits"] >= 1
    assert metrics["cache_misses"] >= 1
    assert metrics["cache_hit_ratio"] > 0.0


@pytest.mark.asyncio
async def test_empty_queries_invalid_filters_and_update_delete(harness) -> None:
    await harness.client.post(
        "/api/v1/logs",
        json={
            "event_id": "evt_u1",
            "timestamp": "2026-12-17T11:00:00Z",
            "service": "auth",
            "level": "INFO",
            "message": "Alpha beta gamma",
        },
    )
    assert await harness.engine.pipeline.wait_until_idle(timeout_seconds=5.0)

    # Empty query handled gracefully without crashing or dumping DB
    empty_q = await harness.client.get("/api/v1/search", params={"q": "   "})
    assert empty_q.status_code == 200
    assert empty_q.json()["total"] == 0

    # Invalid filters rejected cleanly with 422
    assert (
        await harness.client.get("/api/v1/search", params={"level": "BOGUS"})
    ).status_code == 422
    assert (
        await harness.client.get("/api/v1/search", params={"sort": "sideways"})
    ).status_code == 422
    assert (
        await harness.client.get("/api/v1/search", params={"operator": "XOR"})
    ).status_code == 422
    assert (
        await harness.client.get(
            "/api/v1/search",
            params={"start_time": "2026-12-17T12:00:00Z", "end_time": "2026-12-17T10:00:00Z"},
        )
    ).status_code == 422
    assert (
        await harness.client.get("/api/v1/search", params={"cursor": "bad!!!"})
    ).status_code == 422

    # Repository update & delete leave zero stale index entries
    updated = await harness.engine.repository.update_log_message(
        "evt_u1", "Delta epsilon", harness.engine.index
    )
    assert updated is True
    await harness.engine.cache.invalidate_all()

    assert (await harness.client.get("/api/v1/search", params={"q": "alpha"})).json()["total"] == 0
    assert (await harness.client.get("/api/v1/search", params={"q": "delta"})).json()["total"] == 1

    deleted = await harness.engine.repository.delete_log("evt_u1", harness.engine.index)
    assert deleted is True
    await harness.engine.cache.invalidate_all()
    assert (await harness.client.get("/api/v1/search", params={"q": "delta"})).json()["total"] == 0

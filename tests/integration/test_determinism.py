"""Deterministic correctness tests: arrival order invariance and reindex equivalence."""

from __future__ import annotations

import random

import pytest


def _build_dataset(n: int = 200) -> list[dict]:
    rng = random.Random(2026)
    services = ["auth-service", "payment-service", "order-service"]
    levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    phrases = [
        "User login successful from gateway",
        "Payment gateway connection timeout retry",
        "Order payment authorized cleanly",
        "Database connection pool timeout",
        "User payment failed retry retry",
    ]
    events = []
    for i in range(n):
        # Intentionally assign repeated shared timestamps to test deterministic tie-breaking.
        sec = (i // 4) % 50
        events.append(
            {
                "event_id": f"evt_{i:04d}",
                "timestamp": f"2026-12-17T10:00:{sec:02d}Z",
                "service": rng.choice(services),
                "level": rng.choice(levels),
                "message": rng.choice(phrases),
                "source": "sim",
            }
        )
    return events


async def _logical_index_snapshot(engine) -> dict[str, dict[str, list[int]]]:
    """Map term -> {event_id: [positions...]} independent of internal doc_id order."""
    raw_pos = engine.index.get_positional_map()

    def _id_to_eid(conn):
        return {
            int(r[0]): str(r[1])
            for r in conn.execute(
                "SELECT id, event_id FROM logs WHERE status = 'INDEXED'"
            ).fetchall()
        }

    doc_map = await engine.db.run_read(_id_to_eid)
    return {
        term: {doc_map[doc_id]: positions for doc_id, positions in sorted(postings.items())}
        for term, postings in raw_pos.items()
    }


@pytest.mark.asyncio
async def test_arrival_order_and_reindex_determinism(make_harness) -> None:
    dataset = _build_dataset(200)
    shuffled = list(dataset)
    random.Random(999).shuffle(shuffled)

    h_seq = await make_harness(db_name="det_seq.db", worker_count=1, batch_size=50)
    h_par = await make_harness(db_name="det_par.db", worker_count=4, batch_size=13)

    assert (
        await h_seq.client.post("/api/v1/logs/bulk", json={"events": dataset})
    ).status_code == 202
    assert (
        await h_par.client.post("/api/v1/logs/bulk", json={"events": shuffled})
    ).status_code == 202

    assert await h_seq.engine.pipeline.wait_until_idle(timeout_seconds=10.0)
    assert await h_par.engine.pipeline.wait_until_idle(timeout_seconds=10.0)

    # 1. Identical logical inverted index regardless of arrival order or worker count.
    logical_seq = await _logical_index_snapshot(h_seq.engine)
    logical_par = await _logical_index_snapshot(h_par.engine)
    assert logical_seq == logical_par

    # 2. Identical search results across keyword, boolean, phrase, filtered, and sorted queries.
    queries = [
        {"q": "payment timeout", "sort": "asc", "limit": 500},
        {"q": "payment OR login", "operator": "OR", "sort": "desc", "limit": 500},
        {"phrase": "gateway connection timeout", "sort": "asc", "limit": 500},
        {"q": "retry", "level": "ERROR,CRITICAL", "service": "payment-service", "sort": "asc"},
        {"phrase": "retry retry", "sort": "desc", "limit": 500},
    ]
    for params in queries:
        r_seq = (await h_seq.client.get("/api/v1/search", params=params)).json()
        r_par = (await h_par.client.get("/api/v1/search", params=params)).json()
        assert [i["event_id"] for i in r_seq["items"]] == [i["event_id"] for i in r_par["items"]]
        assert r_seq["total"] == r_par["total"]

    # 3. Rebuilding the index produces the exact same logical index as incremental indexing.
    reindex_resp = await h_par.client.post("/api/v1/admin/reindex", headers=h_par.admin_headers)
    assert reindex_resp.status_code == 200
    assert reindex_resp.json()["documents_indexed"] == 200
    logical_rebuilt = await _logical_index_snapshot(h_par.engine)
    assert logical_rebuilt == logical_seq

    for params in queries:
        r_after = (await h_par.client.get("/api/v1/search", params=params)).json()
        r_seq = (await h_seq.client.get("/api/v1/search", params=params)).json()
        assert [i["event_id"] for i in r_after["items"]] == [i["event_id"] for i in r_seq["items"]]

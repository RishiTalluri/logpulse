"""Unit tests for deterministic cache keys and Redis graceful fallback."""

import fakeredis.aioredis
import pytest

from app.cache.redis_cache import SearchCache, build_cache_key, normalize_query_for_cache
from app.monitoring.metrics import MetricsRegistry


def test_cache_key_determinism_and_normalization() -> None:
    assert normalize_query_for_cache("  Payment   AND   Timeout ") == "payment AND timeout"

    k1 = build_cache_key(
        index_generation=3,
        q="  Payment   Timeout ",
        operator="and",
        services=["order-service", "auth-service"],
        levels=["error", "CRITICAL"],
        limit=50,
        offset=0,
        sort="DESC",
    )
    k2 = build_cache_key(
        index_generation=3,
        q="payment timeout",
        operator="AND",
        services=["auth-service", "order-service", "auth-service"],
        levels=["CRITICAL", "ERROR"],
        limit=50,
        offset=0,
        sort="desc",
    )
    k3 = build_cache_key(
        index_generation=4,
        q="payment timeout",
        operator="AND",
        services=["auth-service", "order-service"],
        levels=["CRITICAL", "ERROR"],
    )
    assert k1 == k2
    assert k1 != k3


@pytest.mark.asyncio
async def test_search_cache_hit_miss_and_unavailable_graceful_degradation() -> None:
    fr = fakeredis.aioredis.FakeRedis(decode_responses=True)
    metrics = MetricsRegistry()
    cache = SearchCache(metrics=metrics, client=fr, ttl_seconds=30, cooldown_seconds=0.1)
    await cache.initialize(initial_generation=1)

    key = build_cache_key(index_generation=1, q="timeout")
    assert await cache.get(key) is None

    payload = {"total": 2, "items": [{"event_id": "e1"}]}
    assert await cache.set(key, payload) is True
    assert await cache.get(key) == payload

    # Simulate Redis failure.
    cache.simulated_unavailable = True
    assert await cache.get(key) is None
    assert await cache.set(key, payload) is False
    ok, _, err = await cache.check_health()
    assert ok is False
    assert err is not None

    # Restore Redis and bump generation -> old key is bypassed cleanly.
    cache.simulated_unavailable = False
    new_gen = await cache.invalidate_all()
    assert new_gen == 2
    assert await cache.get(build_cache_key(index_generation=new_gen, q="timeout")) is None
    await fr.aclose()

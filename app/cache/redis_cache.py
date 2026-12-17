"""Redis search cache with deterministic key normalization and graceful degradation."""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import re
import time
from collections.abc import Sequence
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from app.monitoring.metrics import MetricsRegistry

logger = logging.getLogger(__name__)
_SPACE_RE = re.compile(r"\s+")
_QUOTED_OR_WORD_RE = re.compile(r'"[^"]*"|[^\s()]+|[()]')


def normalize_query_for_cache(q: str | None) -> str | None:
    """Normalize query text deterministically while preserving boolean operators."""
    if q is None:
        return None
    stripped = _SPACE_RE.sub(" ", q.strip())
    if not stripped:
        return ""
    tokens = _QUOTED_OR_WORD_RE.findall(stripped)
    norm_tokens: list[str] = []
    for tok in tokens:
        if tok in {"AND", "OR", "NOT", "(", ")"}:
            norm_tokens.append(tok)
        elif tok.startswith('"') and tok.endswith('"'):
            inner = _SPACE_RE.sub(" ", tok[1:-1].strip()).lower()
            norm_tokens.append(f'"{inner}"')
        else:
            norm_tokens.append(tok.lower())
    return " ".join(norm_tokens)


def build_cache_key(
    index_generation: int,
    q: str | None = None,
    phrase: str | None = None,
    operator: str = "AND",
    services: Sequence[str] = (),
    levels: Sequence[str] = (),
    start_time_ns: int | None = None,
    end_time_ns: int | None = None,
    limit: int = 50,
    offset: int = 0,
    cursor: str | None = None,
    sort: str = "desc",
) -> str:
    """Build a deterministic Redis cache key from normalized search query and filters."""
    canonical = {
        "q": normalize_query_for_cache(q),
        "phrase": _SPACE_RE.sub(" ", phrase.strip()).lower() if phrase is not None else None,
        "operator": operator.strip().upper(),
        "services": sorted({s.strip() for s in services if s.strip()}),
        "levels": sorted({lvl.strip().upper() for lvl in levels if lvl.strip()}),
        "start_time_ns": start_time_ns,
        "end_time_ns": end_time_ns,
        "limit": int(limit),
        "offset": int(offset),
        "cursor": cursor,
        "sort": sort.strip().lower(),
    }
    encoded = json.dumps(canonical, separators=(",", ":"), sort_keys=True).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()
    return f"logsearch:gen:{index_generation}:{digest}"


class SearchCache:
    """Redis-backed search cache with generation-based invalidation and circuit breaker."""

    def __init__(
        self,
        metrics: MetricsRegistry,
        redis_url: str = "redis://localhost:6379/0",
        enabled: bool = True,
        ttl_seconds: int = 60,
        socket_timeout: float = 0.25,
        cooldown_seconds: float = 5.0,
        client: aioredis.Redis | None = None,
    ) -> None:
        self.metrics = metrics
        self.redis_url = redis_url
        self.enabled = enabled
        self.ttl_seconds = ttl_seconds
        self.socket_timeout = socket_timeout
        self.cooldown_seconds = cooldown_seconds
        self._external_client = client is not None
        self._client: aioredis.Redis | None = client
        self._owns_client = client is None

        self.current_generation: int = 1
        self._circuit_open_until: float = 0.0
        self.simulated_unavailable: bool = False

    async def initialize(self, initial_generation: int = 1) -> None:
        self.current_generation = initial_generation
        if not self.enabled:
            return
        if self._client is None:
            self._client = aioredis.from_url(
                self.redis_url,
                decode_responses=True,
                socket_connect_timeout=self.socket_timeout,
                socket_timeout=self.socket_timeout,
                retry_on_timeout=False,
            )

    def set_generation(self, generation: int) -> None:
        """Advance cache generation so stale pre-commit search entries are never served."""
        if generation > self.current_generation:
            self.current_generation = generation

    def _is_usable(self) -> bool:
        if not self.enabled or self.simulated_unavailable or self._client is None:
            return False
        return time.monotonic() >= self._circuit_open_until

    def _trip_circuit(self, exc: Exception) -> None:
        self.metrics.record_cache_error()
        self._circuit_open_until = time.monotonic() + self.cooldown_seconds
        logger.warning(
            "Redis unavailable (%s); bypassing cache for %.1fs", exc, self.cooldown_seconds
        )

    async def get(self, key: str) -> dict[str, Any] | None:
        """Fetch cached search response payload or return None on miss/unavailability."""
        if not self._is_usable():
            return None
        assert self._client is not None
        try:
            raw = await self._client.get(key)
            if raw is None:
                return None
            return json.loads(raw)
        except (RedisError, OSError, TimeoutError, json.JSONDecodeError) as exc:
            self._trip_circuit(exc)
            return None

    async def set(self, key: str, value: dict[str, Any], ttl_seconds: int | None = None) -> bool:
        """Store search response payload with TTL. Fails gracefully if Redis is unavailable."""
        if not self._is_usable():
            return False
        assert self._client is not None
        ttl = ttl_seconds if ttl_seconds is not None else self.ttl_seconds
        try:
            encoded = json.dumps(value, separators=(",", ":"))
            await self._client.setex(key, ttl, encoded)
            return True
        except (RedisError, OSError, TimeoutError) as exc:
            self._trip_circuit(exc)
            return False

    async def invalidate_all(self) -> int:
        """Advance local generation to invalidate all active search keys in O(1)."""
        self.current_generation += 1
        return self.current_generation

    async def check_health(self) -> tuple[bool, float, str | None]:
        """Probe Redis responsiveness without crashing when unavailable."""
        if not self.enabled:
            return False, 0.0, "Redis caching disabled by configuration"
        if self.simulated_unavailable:
            return False, 0.0, "Redis temporarily unavailable (simulated)"
        if self._client is None:
            return False, 0.0, "Redis client not initialized"

        t0 = time.perf_counter()
        try:
            await self._client.ping()
            self._circuit_open_until = 0.0
            return True, (time.perf_counter() - t0) * 1000.0, None
        except (RedisError, OSError, TimeoutError) as exc:
            return False, (time.perf_counter() - t0) * 1000.0, str(exc)

    async def close(self) -> None:
        if self._client is not None and self._owns_client:
            with contextlib.suppress(Exception):
                await self._client.aclose()
            self._client = None

"""Shared pytest fixtures for isolated log engine testing."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import httpx
import pytest

from app.api.dependencies import EngineContainer
from app.config import Settings
from app.main import create_app


@dataclass
class EngineHarness:
    app: Any
    client: httpx.AsyncClient
    engine: EngineContainer
    settings: Settings
    fake_redis: fakeredis.aioredis.FakeRedis

    @property
    def admin_headers(self) -> dict[str, str]:
        if not self.settings.admin_api_key:
            return {}
        return {"X-API-Key": self.settings.admin_api_key}


@pytest.fixture
async def make_harness(tmp_path: Path):
    """Factory fixture launching an isolated app + lifespan + FakeRedis + AsyncClient."""
    opened: list[tuple[Any, httpx.AsyncClient, Any]] = []

    async def _factory(
        *,
        db_name: str = "test_logs.db",
        redis_enabled: bool = True,
        fake_redis: fakeredis.aioredis.FakeRedis | None = None,
        queue_capacity: int = 1000,
        worker_count: int = 2,
        batch_size: int = 50,
        batch_flush_interval_seconds: float = 0.01,
        enqueue_timeout_seconds: float = 0.05,
        max_retries: int = 2,
        retry_base_delay_seconds: float = 0.02,
        retry_max_delay_seconds: float = 0.1,
        use_process_pool_threshold: int = 0,
        admin_api_key: str | None = "test-admin-key",
    ) -> EngineHarness:
        db_path = str(tmp_path / db_name)
        fr = (
            fake_redis
            if fake_redis is not None
            else fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        cfg = Settings(
            db_path=db_path,
            redis_enabled=redis_enabled,
            queue_capacity=queue_capacity,
            worker_count=worker_count,
            batch_size=batch_size,
            batch_flush_interval_seconds=batch_flush_interval_seconds,
            enqueue_timeout_seconds=enqueue_timeout_seconds,
            max_retries=max_retries,
            retry_base_delay_seconds=retry_base_delay_seconds,
            retry_max_delay_seconds=retry_max_delay_seconds,
            use_process_pool_threshold=use_process_pool_threshold,
            shutdown_drain_timeout_seconds=5.0,
            admin_api_key=admin_api_key,
        )
        application = create_app(settings=cfg, redis_client=fr if redis_enabled else None)
        lifespan_ctx = application.router.lifespan_context(application)
        await lifespan_ctx.__aenter__()
        transport = httpx.ASGITransport(app=application)
        client = httpx.AsyncClient(transport=transport, base_url="http://testserver")
        opened.append((lifespan_ctx, client, fr))
        return EngineHarness(
            app=application,
            client=client,
            engine=application.state.engine,
            settings=cfg,
            fake_redis=fr,
        )

    yield _factory

    for lifespan_ctx, client, fr in reversed(opened):
        await client.aclose()
        await lifespan_ctx.__aexit__(None, None, None)
        await fr.aclose()


@pytest.fixture
async def harness(make_harness) -> AsyncIterator[EngineHarness]:
    """Default isolated engine harness for integration tests."""
    h = await make_harness()
    yield h

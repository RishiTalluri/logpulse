"""FastAPI application factory and lifecycle management."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.api.dependencies import EngineContainer
from app.api.routes import api_router
from app.cache.redis_cache import SearchCache
from app.config import Settings
from app.indexing.inverted_index import InvertedIndex
from app.indexing.query_engine import QueryEngine
from app.ingestion.collector import IngestionCollector
from app.monitoring.metrics import MetricsRegistry
from app.processing.pipeline import PipelineManager
from app.processing.queue import BoundedLogQueue
from app.storage.database import Database
from app.storage.repository import LogRepository


def create_app(
    settings: Settings | None = None,
    redis_client: Any | None = None,
) -> FastAPI:
    """Create a configured FastAPI log engine instance with isolated lifecycle state."""
    cfg = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        db = Database(
            db_path=cfg.db_path,
            synchronous=cfg.sqlite_synchronous,
            busy_timeout_ms=cfg.sqlite_busy_timeout_ms,
        )
        db.initialize()
        repository = LogRepository(db)
        index = InvertedIndex()
        query_engine = QueryEngine(index)
        queue = BoundedLogQueue(maxsize=cfg.queue_capacity)
        metrics = MetricsRegistry()
        cache = SearchCache(
            metrics=metrics,
            redis_url=cfg.redis_url,
            enabled=cfg.redis_enabled,
            ttl_seconds=cfg.cache_ttl_seconds,
            socket_timeout=cfg.redis_socket_timeout,
            cooldown_seconds=cfg.redis_circuit_cooldown_seconds,
            client=redis_client,
        )
        collector = IngestionCollector(
            repository=repository,
            queue=queue,
            metrics=metrics,
            enqueue_timeout_seconds=cfg.enqueue_timeout_seconds,
            max_bulk_events=cfg.max_bulk_events,
        )
        pipeline = PipelineManager(
            settings=cfg,
            repository=repository,
            index=index,
            queue=queue,
            metrics=metrics,
            on_index_generation=cache.set_generation,
        )

        engine = EngineContainer(
            settings=cfg,
            db=db,
            repository=repository,
            index=index,
            query_engine=query_engine,
            queue=queue,
            metrics=metrics,
            cache=cache,
            collector=collector,
            pipeline=pipeline,
        )
        application.state.engine = engine

        initial_gen = await repository.get_index_generation()
        await cache.initialize(initial_generation=initial_gen)
        await pipeline.start()
        try:
            yield
        finally:
            collector.accepting = False
            await pipeline.stop()
            await cache.close()
            db.close()

    application = FastAPI(
        title="Concurrent Log Processing & Search Engine",
        description=(
            "High-performance log ingestion, producer-consumer processing pipeline, "
            "custom positional inverted index, SQLite durable storage, and Redis search caching."
        ),
        version="0.1.0",
        lifespan=lifespan,
    )
    application.include_router(api_router)

    @application.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={
                "detail": "Malformed request payload",
                "error_type": "request_validation_error",
                "errors": exc.errors(),
            },
        )

    return application


app = create_app()

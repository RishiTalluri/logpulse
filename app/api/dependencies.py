"""Dependency injection container stored on FastAPI app state."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import Request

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


@dataclass(slots=True)
class EngineContainer:
    """Holds all core runtime components for a FastAPI application instance."""

    settings: Settings
    db: Database
    repository: LogRepository
    index: InvertedIndex
    query_engine: QueryEngine
    queue: BoundedLogQueue
    metrics: MetricsRegistry
    cache: SearchCache
    collector: IngestionCollector
    pipeline: PipelineManager


def get_engine(request: Request) -> EngineContainer:
    """Retrieve the active EngineContainer from FastAPI app state."""
    return request.app.state.engine  # type: ignore[no-any-return]

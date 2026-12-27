"""Dependency injection container stored on FastAPI app state."""

from __future__ import annotations

import hmac
from dataclasses import dataclass

from fastapi import Depends, HTTPException, Request, Security, status
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer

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


_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)
_bearer_scheme = HTTPBearer(auto_error=False)


def require_admin_api_key(
    engine: EngineContainer = Depends(get_engine),
    api_key: str | None = Security(_api_key_header),
    bearer: HTTPAuthorizationCredentials | None = Security(_bearer_scheme),
) -> None:
    """Validate admin API key from LOG_ENGINE_ADMIN_API_KEY on /api/v1/admin routes."""
    configured = engine.settings.admin_api_key
    if not configured:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin API is disabled: LOG_ENGINE_ADMIN_API_KEY is not configured",
        )

    provided = api_key or (bearer.credentials if bearer is not None else None)
    if not provided:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing admin API key",
        )

    if not hmac.compare_digest(provided, configured):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid admin API key",
        )

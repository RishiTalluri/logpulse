"""Application configuration with environment variable support."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Literal


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw is not None else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw is not None else default


@dataclass(slots=True)
class Settings:
    """Runtime settings for the log processing and search engine."""

    # Storage
    db_path: str = "data/logs.db"
    sqlite_synchronous: Literal["OFF", "NORMAL", "FULL", "EXTRA"] = "NORMAL"
    sqlite_busy_timeout_ms: int = 5000

    # Redis Cache
    redis_url: str = "redis://localhost:6379/0"
    redis_enabled: bool = True
    redis_socket_timeout: float = 0.25
    redis_circuit_cooldown_seconds: float = 5.0
    cache_ttl_seconds: int = 60

    # Ingestion & Queue
    queue_capacity: int = 10_000
    enqueue_timeout_seconds: float = 0.05
    max_bulk_events: int = 5_000

    # Processing Pipeline
    worker_count: int = 4
    batch_size: int = 200
    batch_flush_interval_seconds: float = 0.05
    max_retries: int = 3
    retry_base_delay_seconds: float = 0.1
    retry_max_delay_seconds: float = 5.0
    retry_poll_interval_seconds: float = 0.2
    shutdown_drain_timeout_seconds: float = 10.0

    # CPU Offloading (disabled by default; IPC overhead exceeds regex tokenization on short logs)
    use_process_pool_threshold: int = 0
    process_pool_workers: int = 2

    # Search
    default_search_limit: int = 50
    max_search_limit: int = 1_000

    # Admin Security
    admin_api_key: str | None = None

    @classmethod
    def from_env(cls) -> Settings:
        """Build Settings from environment variables."""
        sync_mode = os.getenv("LOG_ENGINE_SQLITE_SYNC", "NORMAL").upper()
        if sync_mode not in {"OFF", "NORMAL", "FULL", "EXTRA"}:
            sync_mode = "NORMAL"

        raw_admin_key = os.getenv("LOG_ENGINE_ADMIN_API_KEY")
        admin_api_key = raw_admin_key.strip() if raw_admin_key and raw_admin_key.strip() else None

        return cls(
            db_path=os.getenv("LOG_ENGINE_DB_PATH", "data/logs.db"),
            sqlite_synchronous=sync_mode,  # type: ignore[arg-type]
            sqlite_busy_timeout_ms=_env_int("LOG_ENGINE_SQLITE_BUSY_TIMEOUT_MS", 5000),
            redis_url=os.getenv("LOG_ENGINE_REDIS_URL", "redis://localhost:6379/0"),
            redis_enabled=_env_bool("LOG_ENGINE_REDIS_ENABLED", True),
            redis_socket_timeout=_env_float("LOG_ENGINE_REDIS_SOCKET_TIMEOUT", 0.25),
            redis_circuit_cooldown_seconds=_env_float("LOG_ENGINE_REDIS_COOLDOWN_SECONDS", 5.0),
            cache_ttl_seconds=_env_int("LOG_ENGINE_CACHE_TTL_SECONDS", 60),
            queue_capacity=_env_int("LOG_ENGINE_QUEUE_CAPACITY", 10_000),
            enqueue_timeout_seconds=_env_float("LOG_ENGINE_ENQUEUE_TIMEOUT_SECONDS", 0.05),
            max_bulk_events=_env_int("LOG_ENGINE_MAX_BULK_EVENTS", 5_000),
            worker_count=_env_int("LOG_ENGINE_WORKER_COUNT", 4),
            batch_size=_env_int("LOG_ENGINE_BATCH_SIZE", 200),
            batch_flush_interval_seconds=_env_float(
                "LOG_ENGINE_BATCH_FLUSH_INTERVAL_SECONDS", 0.05
            ),
            max_retries=_env_int("LOG_ENGINE_MAX_RETRIES", 3),
            retry_base_delay_seconds=_env_float("LOG_ENGINE_RETRY_BASE_DELAY_SECONDS", 0.1),
            retry_max_delay_seconds=_env_float("LOG_ENGINE_RETRY_MAX_DELAY_SECONDS", 5.0),
            retry_poll_interval_seconds=_env_float("LOG_ENGINE_RETRY_POLL_INTERVAL_SECONDS", 0.2),
            shutdown_drain_timeout_seconds=_env_float(
                "LOG_ENGINE_SHUTDOWN_DRAIN_TIMEOUT_SECONDS", 10.0
            ),
            use_process_pool_threshold=_env_int("LOG_ENGINE_PROCESS_POOL_THRESHOLD", 0),
            process_pool_workers=_env_int("LOG_ENGINE_PROCESS_POOL_WORKERS", 2),
            default_search_limit=_env_int("LOG_ENGINE_DEFAULT_SEARCH_LIMIT", 50),
            max_search_limit=_env_int("LOG_ENGINE_MAX_SEARCH_LIMIT", 1_000),
            admin_api_key=admin_api_key,
        )

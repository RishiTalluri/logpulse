# LogPulse — Concurrent Log Processing & Search Engine

A lightweight, high-performance log processing and search engine built from scratch in Python 3.12+ using FastAPI, `asyncio`, custom positional inverted indexing, WAL-mode SQLite persistence, and Redis query caching.

## Features

- **Async Ingestion & Backpressure**: Single (`POST /api/v1/logs`) and bulk (`POST /api/v1/logs/bulk`) ingestion with schema validation, automatic `event_id` generation, duplicate rejection (`409`), per-item malformed payload isolation, and bounded-queue backpressure (`429`).
- **Write-Ahead Durability**: Events are durably persisted to SQLite (`PENDING`) before HTTP `202` acknowledgement and recovered across process restarts, with periodic due-retry polling for `RETRYING` logs.
- **Concurrent Producer-Consumer Pipeline**: Bounded `asyncio` queue with atomic capacity reservation, multi-worker batch coalescing, worker crash supervision, exponential-backoff retries, and dead-letter inspection/retry endpoints.
- **From-Scratch Positional Inverted Index**: Compact `array('I')` posting lists supporting case-insensitive keyword search, boolean queries (`AND`, `OR`, `NOT`, parentheses), exact phrase search, document updates/deletes with zero stale entries, and compressed binary segment persistence.
- **Redis Search Caching**: Deterministic SHA-256 cache keys with generation-versioned O(1) invalidation on new commits/reindexing, TTL expiration, and circuit-breaker fallback when Redis is unavailable.
- **Admin API Security**: All `/api/v1/admin/*` endpoints require a configured `LOG_ENGINE_ADMIN_API_KEY` (`X-API-Key` or `Authorization: Bearer`) and reject requests if no key is configured.
- **Observability & Benchmarking**: High-resolution monotonic metrics (`/api/v1/metrics`), health/stats endpoints, synthetic multi-service load generator (with client backoff retries on `429`/`503`), `pytest-benchmark` micro-benchmarks, SQLite FTS5/LIKE comparison, and 10k/100k/500k scale benchmark runner.

## Quickstart (Local, No Docker Required)

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# Linux/macOS:
# source .venv/bin/activate

pip install -e ".[dev]"
```

Set an admin API key (required to use `/api/v1/admin/*` endpoints) and run the API server:

```powershell
# Windows PowerShell
$env:LOG_ENGINE_ADMIN_API_KEY = "change-me-admin-key"
uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Interactive OpenAPI documentation is available at `http://127.0.0.1:8000/docs`.

### Run the Synthetic Multi-Service Log Generator

```bash
python -m app.ingestion.producer --url http://127.0.0.1:8000 --events 2000 --rate 500 --batch-size 50 --error-freq 0.2
```

### Run Tests, Linter, and Benchmarks

```bash
# Lint & format verification
ruff check app tests benchmarks
ruff format --check app tests benchmarks

# Unit, integration, determinism, and stress tests
pytest -v

# Micro-benchmarks (pytest-benchmark)
pytest benchmarks/test_benchmarks.py -v

# Storage format comparison (row-per-posting vs segment-packed)
python -m benchmarks.compare_storage_formats --docs 100000

# Full 10k / 100k / 500k controlled workload benchmark (including FTS5 & LIKE)
python -m benchmarks.run_benchmarks
```

## API Endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| `POST` | `/api/v1/logs` | Submit a single log event (`202` accepted, `409` duplicate, `429` queue full) |
| `POST` | `/api/v1/logs/bulk` | Bulk submit events (accepts `{"events": [...]}` or `[...]`) |
| `GET` | `/api/v1/logs/{event_id}` | Retrieve a stored log event and processing status |
| `GET` | `/api/v1/search` | Search logs (`q`, `phrase`, `operator`, `level`, `service`, `start_time`, `end_time`, `limit`, `offset`, `cursor`, `sort`) |
| `GET` | `/api/v1/services` | List registered services and log counts |
| `GET` | `/api/v1/stats` | Processing status, queue depth, and inverted index stats |
| `GET` | `/api/v1/health` | Component health (`database`, `redis`, `pipeline`) |
| `GET` | `/api/v1/metrics` | Throughput, P95/P99 latencies, cache hit ratio, DB write latency |
| `POST` | `/api/v1/admin/reindex` | Rebuild inverted index from stored logs *(requires admin API key)* |
| `GET` | `/api/v1/admin/failed` | Inspect dead-lettered/failed events *(requires admin API key)* |
| `POST` | `/api/v1/admin/retry` | Re-enqueue dead-lettered events *(requires admin API key)* |

## Configuration Environment Variables

| Variable | Default | Description |
|---|---|---|
| `LOG_ENGINE_ADMIN_API_KEY` | *(unset)* | Required secret key for `/api/v1/admin/*` (`X-API-Key` or `Bearer`) |
| `LOG_ENGINE_DB_PATH` | `data/logs.db` | SQLite file path |
| `LOG_ENGINE_SQLITE_SYNC` | `NORMAL` | SQLite WAL synchronous mode (`NORMAL`, `FULL`, `EXTRA`, `OFF`) |
| `LOG_ENGINE_REDIS_URL` | `redis://localhost:6379/0` | Redis connection URL |
| `LOG_ENGINE_REDIS_ENABLED` | `true` | Enable/disable Redis caching |
| `LOG_ENGINE_CACHE_TTL_SECONDS` | `60` | Redis entry TTL in seconds |
| `LOG_ENGINE_QUEUE_CAPACITY` | `10000` | Bounded queue capacity before `429` backpressure |
| `LOG_ENGINE_WORKER_COUNT` | `4` | Concurrent async processing workers |
| `LOG_ENGINE_BATCH_SIZE` | `200` | Maximum events processed per batch commit |
| `LOG_ENGINE_MAX_RETRIES` | `3` | Exponential backoff retry limit before dead-letter |
| `LOG_ENGINE_RETRY_POLL_INTERVAL_SECONDS` | `0.2` | Periodic check interval for due `RETRYING` logs |
| `LOG_ENGINE_PROCESS_POOL_THRESHOLD` | `0` | Batch size threshold to enable `ProcessPoolExecutor` (`0` = disabled) |

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the concurrency model, delivery guarantees, limitations, and measured benchmark analysis.

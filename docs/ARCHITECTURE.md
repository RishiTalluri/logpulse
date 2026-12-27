# Architecture, Concurrency Model & Reliability Guarantees

## 1. High-Level System Architecture

```
HTTP Producers ──▶ FastAPI + asyncio Ingestion (Validator + Deduplication)
                         │
                         ▼ (Reserve slot -> Durable SQLite PENDING write -> 202 Accepted)
                   BoundedLogQueue (asyncio.Queue + atomic capacity reservation)
                         │
                         ▼ (Coalesced batches: batch_size / flush_interval)
               Supervised ProcessingWorkers (worker_count = 4)
                         │
                         ▼
               BatchProcessor (6-Stage Pipeline)
                 1. Per-event validation (isolates malformed items to DLQ)
                 2. Unicode NFKC & whitespace normalization
                 3. Positional tokenization
                 4. Structured metadata extraction
                 5. Segment & posting preparation
                 6. Atomic SQLite Transaction + In-Memory Index Update (under write lock)
                         │
                         ├──▶ In-Memory Positional InvertedIndex (array('I') + RLock)
                         └──▶ SearchCache Generation Bump (O(1) invalidation)
```

---

## 2. Concurrency Model & Execution Mechanisms

| Component | Mechanism | Why Selected |
|---|---|---|
| **HTTP API & Queue** | `asyncio` single event loop | Network I/O bound; avoids thread-per-connection overhead and enables cooperative slot reservation (`BoundedLogQueue`). |
| **SQLite Writes & Index Updates** | `asyncio.Lock` + `asyncio.to_thread` serialized writer | SQLite allows one writer at a time even in WAL mode. Serializing SQLite writes and in-memory `InvertedIndex` updates under `_async_write_lock` prevents `SQLITE_BUSY` errors and keeps disk and memory synchronized during `/api/v1/admin/reindex`. |
| **SQLite Reads** | Separate WAL `query_only=ON` reader connection via `asyncio.to_thread` | Allows concurrent reads (`GET /logs/{id}`, `GET /search`) alongside write preparation without blocking the event loop. |
| **Inverted Index** | Pure-Python `array('I')` positional structures + `threading.RLock` | Compact 12-bytes/posting storage; queried via `asyncio.to_thread` during search without blocking ingestion. |
| **CPU Offloading (`ProcessPoolExecutor`)** | Opt-in via `LOG_ENGINE_PROCESS_POOL_THRESHOLD` (default `0` / disabled) | Repeated benchmarks (5 runs per batch size on Windows `spawn`) showed in-process median tokenization (`2.13 ms` at 100, `10.86 ms` at 1,000, `121.53 ms` at 10,000) beats `ProcessPoolExecutor(2)` medians (`5.58 ms`, `15.09 ms`, `176.67 ms`) due to pipe/pickle IPC overhead. |

### Single-Worker vs Multi-Worker on SQLite
Because all durable SQLite commits serialize behind one write lock, adding workers does **not** increase raw commit throughput on this workload:
- `1 worker, batch_size=200`: **9,174.9 events/s** (`1.090 s` for 10,000 events)
- `4 workers, batch_size=200`: **7,924.5 events/s** (`1.262 s` for 10,000 events)
- `4 workers, batch_size=1000`: **8,112.9 events/s** (`1.233 s` for 10,000 events)

Extra workers only add asyncio scheduling/lock-handoff overhead during normal batched ingestion; their main role is keeping pipeline throughput moving if one worker stalls on fault recovery.

---

## 3. Inverted Index & Persistence Design

### From-Scratch Positional Posting Layout
- `TermPosting` stores three contiguous unsigned 32-bit `array('I')` buffers:
  - `doc_ids`: strictly ascending sorted SQLite `logs.id` values (4 bytes/doc).
  - `pos_starts`: CSR-style offsets into `positions` (4 bytes/doc).
  - `positions`: sorted 0-based token positions per document (4 bytes/occurrence).
- **Repeated terms** within a document appear once in `doc_ids` with all positions stored in `positions`.
- **Query execution**:
  - `AND`: sorts terms by ascending `doc_freq` (**rarest term first**) and uses two-pointer merge or galloping `bisect_left` when `len_b > 8 * len_a`.
  - `OR`: `heapq.merge` deduplicated union across sorted `doc_ids`.
  - `PHRASE`: intersects rarest terms first, then verifies sequential adjacency (`pos + offset` in next term's positions).
- **Updates & Deletes**: compact forward index (`_doc_terms`) tracks each document's interned term IDs so `update_document` / `delete_document` removes old postings and prunes empty terms with zero stale entries.

### Segment-Packed Persistence vs Row-Per-Posting (`benchmarks/compare_storage_formats.py`)
We compared inserting `100,000` tokenized documents (`919,999` term postings, `batch_size=1000`) into two SQLite WAL schemas:
- **Row-per-posting (`WITHOUT ROWID` `(term_id, doc_id, pos)`)**: **3.065 s**
- **Segment-packed (`index_segments` zlib blobs)**: **0.742 s** (**4.13x faster**)

On startup, `load_persisted_index` reconstructs the in-memory `InvertedIndex` from `index_segments` + `index_tombstones` without re-tokenizing `logs`:
- **10,000 docs**: `106.98 ms`
- **100,000 docs**: `1,442.15 ms` (`1,502.07 ms` in `compare_storage_formats.py`)
- **500,000 docs**: `6,994.11 ms`

### Safe Concurrent Reindex (`POST /api/v1/admin/reindex`)
To rebuild the index safely while ingestion continues:
1. Reads an initial snapshot of `INDEXED` logs and tokenizes them outside `_async_write_lock` so ingestion isn't blocked during tokenization.
2. Acquires `_async_write_lock`, re-queries `INDEXED` logs inside the SQLite transaction to tokenize any delta committed or updated since the snapshot (and exclude deleted logs), replaces `index_segments` / `index_tombstones`, and increments `index_generation`.
3. While still holding `_async_write_lock`, atomically swaps the in-memory `InvertedIndex` internals (`InvertedIndex.replace_tokenized`).

---

## 4. Caching & Invalidation Strategy

- **Deterministic Cache Keys**: `logsearch:gen:{index_generation}:{sha256(canonical_json)}`
  - Normalizes whitespace and lowercases terms while preserving uppercase boolean operators (`AND`, `OR`, `NOT`).
  - Sorts and deduplicates `services` and `levels` filters.
- **Zero-Stale O(1) Invalidation**:
  - `system_state.index_generation` increments inside the SQLite transaction that commits newly indexed logs, updates, deletes, or reindex operations.
  - Because `index_generation` is embedded in every Redis cache key, newly indexed logs immediately produce cache misses for new searches without blocking Redis on `KEYS` / `SCAN` invalidations, even if Redis disconnected during indexing. Old keys expire via TTL (`LOG_ENGINE_CACHE_TTL_SECONDS`, default `60s`).
- **Graceful Fallback**: Redis errors/timeouts (`0.25s` socket timeout) trip a `5s` circuit breaker (`SearchCache._circuit_open_until`) and fall back directly to `InvertedIndex` + SQLite.

---

## 5. Reliability, Delivery Guarantees & Security

### Delivery Guarantees
- **Write-Ahead Durable Staging (At-Least-Once Processing, Effectively-Once Indexing)**:
  1. Incoming events are validated and checked for `event_id` uniqueness.
  2. Queue slots are reserved atomically (`BoundedLogQueue.reserve`); if capacity is reached, HTTP `429 Too Many Requests` (`Retry-After: 1`) is returned *before* writing to SQLite—preventing unbounded memory growth and orphaned rows.
  3. Raw events are durably committed to SQLite (`status = 'PENDING'`) **before** returning HTTP `202 Accepted`.
  4. Workers commit `logs.status = 'INDEXED'`, `index_segments`, `services`, and `index_generation` inside a single `BEGIN IMMEDIATE ... COMMIT` transaction, guarding with `AND status != 'INDEXED'` to prevent duplicate indexing.
- **Failure Isolation & Periodic Recovery**:
  - **Worker crashes**: `PipelineManager` catches worker exceptions, increments `worker_crashes`, recovers un-committed `in_flight_batch` items, and spawns replacement workers.
  - **Malformed queued items**: validated per-event in `BatchProcessor`; bad events move independently to `failed_events` (`DEAD_LETTER`) while valid neighbors succeed.
  - **Transient DB failures & periodic retries**: workers retry with exponential backoff + jitter up to `max_retries`, persisting `RETRYING` + `next_retry_at_ns` in SQLite. If the app restarts before a retry is due, a periodic background task (`_due_retry_poller_loop`, default every `0.2s`) picks up due `RETRYING` logs while skipping any `doc_id` already tracked in the queue, in-flight in a worker, or sleeping in a retry timer (`is_doc_active`). Exhausted events move to `DEAD_LETTER` (buffered in emergency memory deque if DB is still unreachable during DLQ persistence, flushed on recovery).
  - **Client-side retries (`app/ingestion/producer.py`)**: retries `429` and `503` responses with exponential backoff + jitter, respects `Retry-After` headers, caps retries at `max_retries`, reuses the exact same `event_id`, and on partial bulk rejections resends only the rejected events.
  - **Graceful shutdown**: stops accepting new HTTP writes (`503`), drains queued/in-flight batches up to `shutdown_drain_timeout_seconds`, and leaves un-drained events durably `PENDING`.
- **Admin Endpoint Authentication**: All `/api/v1/admin/*` endpoints require a matching key from `LOG_ENGINE_ADMIN_API_KEY` (`X-API-Key` or `Authorization: Bearer`) checked via `hmac.compare_digest`. If `LOG_ENGINE_ADMIN_API_KEY` is unset or empty, all admin endpoints reject requests (`403`).

---

## 6. Limitations

1. **Single node**: Everything runs in one Python process backed by a local SQLite WAL database; write throughput is bounded by a single serialized SQLite writer lock (`_async_write_lock`).
2. **Inverted index held in RAM**: All term postings and forward mappings live in process memory (`+213.76 MB` RSS delta at 500,000 events), rather than disk-backed/memory-mapped segments.
3. **No log retention**: There is no TTL, compaction-by-age, or automatic deletion policy to expire old logs and reclaim disk/memory.
4. **Segments never merged**: Each batch commit appends a new blob row to `index_segments`, and deletes/updates only write rows to `index_tombstones`. Segments are only consolidated when `POST /api/v1/admin/reindex` is executed.

---

## 7. Measured Benchmark Results

### Methodology Notes (Important Boundaries)
- **Pipeline throughput skips HTTP**: `_run_pipeline_workload` stages chunks directly via `repository.stage_bulk_events` and `queue.enqueue_reserved` to isolate worker, SQLite, and indexing costs without FastAPI/HTTP serialization overhead.
- **Redis is `FakeRedis`**: Cache hit/miss measurements use in-process `fakeredis.aioredis.FakeRedis`, not an external networked Redis server.
- **Baselines do the same work on the same data**: `LogPulse`, `SQLite FTS5` (`CROSS JOIN` forcing FTS5 index scan first), `SQLite LIKE`, and Python full-scan (`repository.full_scan_search`, a Python loop over all `INDEXED` rows) all compute total match count and return the top `50` rows ordered by `(timestamp_ns DESC, event_id DESC)` on the same SQLite rows.

Recorded on Python 3.12.3 (Windows 11, SQLite WAL `NORMAL`, `queue_capacity=20,000`):

### 7.1 Worker & Batch Size Matrix (10,000 Events, Skips HTTP)

| Workers | Batch Size | Duration (s) | Throughput (events/s) | Avg Latency (ms) | P95 Latency (ms) | Avg DB Write (ms) | RSS Delta (MB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 200 | 1.090 | 9,174.9 | 492.19 | 719.00 | 11.62 | 21.50 |
| 4 | 50 | 1.393 | 7,180.3 | 640.76 | 922.00 | 23.02 | 6.56 |
| 4 | 200 | 1.262 | 7,924.5 | 480.02 | 625.00 | 79.12 | 7.19 |
| 4 | 1000 | 1.233 | 8,112.9 | 369.46 | 516.00 | 232.82 | 9.56 |

### 7.2 Scale, Reload, Search Comparisons & Memory (4 Workers, Batch 1000)

*Note: In the synthetic benchmark dataset, 20% of all rows match the test queries (`2,000`, `20,000`, and `100,000` matches).*

| Volume | Ingestion (eps, no HTTP) | RSS Delta (MB) | Index Reload (ms) | Cache Miss HTTP (ms) | Cache Hit `FakeRedis` (ms) |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 8,897.4 | 13.14 | 106.98 | 53.79 | 6.22 |
| 100,000 | 7,388.5 | 63.07 | 1,442.15 | 163.14 | 4.32 |
| 500,000 | 6,260.0 | 213.76 | 6,994.11 | 638.25 | 4.22 |

#### Search Comparison on Same Data (COUNT + Top-50 Chronological Rows)

| Volume (Matches) | LogPulse Keyword (ms) | SQLite FTS5 Keyword (ms) | SQLite `LIKE` Keyword (ms) | Python Scan Keyword (ms) | LogPulse Phrase (ms) | SQLite FTS5 Phrase (ms) | SQLite `LIKE` Phrase (ms) | Python Scan Phrase (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 (2k) | 15.30 | 14.48 | 20.22 | 128.67 | 36.32 | 17.45 | 20.95 | 108.96 |
| 100,000 (20k) | 149.82 | 137.94 | 238.26 | 1,816.73 | 266.94 | 148.20 | 194.38 | 1,554.91 |
| 500,000 (100k) | 419.61 | 505.92 | 953.61 | 9,114.11 | 880.98 | 561.90 | 847.80 | 9,708.57 |

*SQLite FTS5 index rebuild time on the same data: `30.41 ms` (10k), `275.61 ms` (100k), `1,390.19 ms` (500k).*

### 7.3 Tokenization: In-Process vs `ProcessPoolExecutor(2)` (5 Repeats After Warmup)

| Batch Size | In-Process Median (min–max ms) | `ProcessPoolExecutor(2)` Median (min–max ms) |
|---:|---:|---:|
| 100 | 2.130 (1.508–3.804) | 5.578 (2.767–16.024) |
| 1,000 | 10.855 (10.330–13.300) | 15.089 (13.452–19.314) |
| 10,000 | 121.534 (110.997–934.009) | 176.671 (90.830–187.845) |

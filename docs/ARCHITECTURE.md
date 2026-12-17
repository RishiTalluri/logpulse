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
                 6. Atomic SQLite Transaction (logs=INDEXED, index_segments, services, generation++)
                         │
                         ├──▶ In-Memory Positional InvertedIndex (array('I') + RLock)
                         └──▶ SearchCache Generation Bump (O(1) invalidation)
```

---

## 2. Concurrency Model & Execution Mechanisms

| Component | Mechanism | Why Selected |
|---|---|---|
| **HTTP API & Queue** | `asyncio` single event loop | Network I/O bound; avoids thread-per-connection overhead and allows zero-lock cooperative queue reservation (`BoundedLogQueue`). |
| **SQLite Writes** | `asyncio.Lock` + `asyncio.to_thread` serialized writer | SQLite supports one writer at a time even in WAL mode. Serializing writes in a dedicated worker thread avoids blocking the event loop and eliminates `SQLITE_BUSY` contention across workers. |
| **SQLite Reads** | Separate WAL `query_only=ON` reader connection via `asyncio.to_thread` | Allows concurrent reads (`GET /logs/{id}`, `GET /search`) alongside write preparation without blocking the event loop. |
| **Inverted Index** | Pure-Python `array('I')` positional structures + `threading.RLock` | Compact 12-bytes/posting storage; queried via `asyncio.to_thread` during search without blocking ingestion. |
| **CPU Offloading (`ProcessPoolExecutor`)** | Opt-in via `LOG_ENGINE_PROCESS_POOL_THRESHOLD` (default `0` / disabled) | Empirically benchmarked on Windows `spawn` (`benchmarks/run_benchmarks.py`): pickling `dict[str, list[int]]` across IPC takes longer (`17.1ms–171.4ms`) than C-backed `re` tokenization (`1.4ms–105.6ms`) for short log messages. Offloading is only beneficial if workloads involve multi-KB regex/parsing per log. |

### Why Multi-Worker Async Batching Beats Tiny Unbatched Writes
On 10,000 events (`batch_size=50` vs `200` vs `1000`):
- `workers=4, batch_size=50`: `7,410.4 events/s`, `avg_db_write=21.70ms`
- `workers=4, batch_size=200`: `8,965.2 events/s`, `avg_db_write=69.28ms`
- `workers=1, batch_size=200`: `9,029.9 events/s`, `avg_db_write=9.39ms` (SQLite writes serialize on a single writer; multiple async workers shine when pre-processing/staging overlaps with SQLite `fsync`/WAL commits and when fault recovery runs concurrently while another worker commits).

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
- **Updates & Deletes**: compact forward index (`_doc_terms`) tracks each document's interned term IDs so `update_document` / `delete_document` removes old postings in $O(\text{tokens in doc})$ and prunes empty terms with zero stale entries.

### Segment-Packed Persistence in SQLite
Micro-benchmarking individual `(term, doc_id)` rows in a `WITHOUT ROWID` table took **49.53s for 800k postings** (~100k docs) due to random B-tree page splits.  
Instead, each committed batch writes one zlib-compressed binary segment into `index_segments(seg_id, doc_count, payload)` alongside an `index_tombstones(doc_id, min_valid_seg_id)` table:
- **Ingestion**: 100k logs + segments write in **~1.79s** (nearly 28x faster).
- **Startup reload**: hydrating 100k documents from `index_segments` without re-tokenizing `logs` takes **~47ms**, avoiding unnecessary full-index reconstruction.
- **Rebuild**: `POST /api/v1/admin/reindex` streams all `INDEXED` logs, re-tokenizes deterministically, replaces `index_segments`, clears `index_tombstones`, and increments `index_generation`.

---

## 4. Caching & Invalidation Strategy

- **Deterministic Cache Keys**: `logsearch:gen:{index_generation}:{sha256(canonical_json)}`
  - Normalizes whitespace and lowercases terms while preserving uppercase boolean operators (`AND`, `OR`, `NOT`).
  - Sorts and deduplicates `services` and `levels` filters.
- **Zero-Stale O(1) Invalidation**:
  - `system_state.index_generation` increments inside the exact SQLite transaction that commits newly indexed logs, updates, deletes, or reindex operations.
  - Because `index_generation` is embedded in every Redis cache key, newly indexed logs immediately produce cache misses for new searches without blocking Redis on `KEYS` / `SCAN` invalidations, even if Redis restarted during indexing.
  - Old keys expire naturally via configurable TTL (`LOG_ENGINE_CACHE_TTL_SECONDS`, default `60s`).
- **Graceful Fallback**: Redis errors/timeouts (`0.25s` socket timeout) trip a `5s` circuit breaker (`SearchCache._circuit_open_until`) and fall back directly to `InvertedIndex` + SQLite.

---

## 5. Reliability, Delivery Guarantees & Limitations

### Delivery Guarantees
- **Write-Ahead Durable Staging (At-Least-Once Processing, Effectively-Once Indexing)**:
  1. Incoming events are validated and checked for `event_id` uniqueness.
  2. Queue slots are reserved atomically (`BoundedLogQueue.reserve`); if capacity is reached, HTTP `429 Too Many Requests` (`Retry-After: 1`) is returned *before* writing to SQLite—preventing unbounded memory growth and orphaned rows.
  3. Raw events are durably committed to SQLite (`status = 'PENDING'`) **before** returning HTTP `202 Accepted`.
  4. Workers commit `logs.status = 'INDEXED'`, `index_segments`, `services`, and `index_generation` inside a single `BEGIN IMMEDIATE ... COMMIT` transaction, guarding with `AND status != 'INDEXED'` to prevent duplicate indexing.
- **Failure Isolation & Recovery**:
  - **Worker crashes**: `PipelineManager` catches worker exceptions, increments `worker_crashes`, recovers un-committed `in_flight_batch` items, and spawns replacement workers.
  - **Malformed queued items**: validated per-event in `BatchProcessor`; bad events move independently to `failed_events` (`DEAD_LETTER`) while valid neighbors succeed.
  - **Transient DB failures**: exponential backoff with jitter (`base * 2**attempt`, capped at `max_delay`), transitioning exhausted events to `DEAD_LETTER` (buffered in emergency memory deque if DB is still unreachable during DLQ persistence, flushed on recovery).
  - **Startup recovery**: scans `PENDING`, `PROCESSING`, and due `RETRYING` rows in SQLite and feeds them respecting bounded queue limits.
  - **Graceful shutdown**: stops accepting new HTTP writes (`503`), drains queued/in-flight batches cleanly up to `shutdown_drain_timeout_seconds`, and leaves any un-drained events durably `PENDING` for next startup.

### Known Limitations
1. **Single-node architecture**: SQLite WAL serializes writes to one local disk file; scaling beyond a single node requires sharding or migrating storage/index to a distributed store.
2. **In-memory index footprint**: All active term postings reside in process memory (`~207 MB` delta at 500,000 events). Multi-million-event retention without pruning would require segment eviction or mmap-backed postings.
3. **SQLite synchronous mode**: Default `PRAGMA synchronous=NORMAL` in WAL mode is safe against application crashes (including `SIGKILL`), whereas OS power-loss durability requires setting `LOG_ENGINE_SQLITE_SYNC=FULL` (higher commit latency).
4. **High-match SQLite sorting**: Queries matching a large fraction of the corpus (e.g. 100k of 500k logs) spend most time in SQLite `ORDER BY timestamp_ns` sorting; selective queries and Redis cache hits remain sub-5ms.

---

## 6. Measured Benchmark Results

Recorded via `python -m benchmarks.run_benchmarks` on Python 3.12.3 (Windows 11, SQLite WAL `NORMAL`, `FakeRedis` async client, `queue_capacity=20,000`):

### 6.1 Worker & Batch Size Matrix (10,000 Events)

| Workers | Batch Size | Duration (s) | Throughput (events/s) | Avg Latency (ms) | P95 Latency (ms) | Avg DB Write (ms) | RSS Delta (MB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 200 | 1.107 | 9,029.9 | 516.14 | 704.00 | 9.39 | 20.95 |
| 4 | 50 | 1.349 | 7,410.4 | 640.71 | 937.05 | 21.70 | 5.48 |
| 4 | 200 | 1.115 | 8,965.2 | 434.14 | 578.00 | 69.28 | 4.75 |
| 4 | 1000 | 1.124 | 8,895.1 | 318.20 | 516.00 | 207.78 | 11.09 |

### 6.2 Scale, Search Latency, Cache Impact & Memory (10k / 100k / 500k Events, 4 Workers, Batch 1000)

| Volume | Ingestion Throughput (eps) | RSS Delta (MB) | Cache Miss Avg (ms) | Cache Hit Avg (ms) | Indexed Keyword (ms) | Full-Scan Keyword (ms) | Indexed Phrase (ms) | Full-Scan Phrase (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 9,034.4 | 12.30 | 43.84 | 3.14 | 14.90 | 101.75 | 24.55 | 108.37 |
| 100,000 | 7,769.3 | 60.21 | 141.02 | 3.54 | 109.51 | 1,165.23 | 191.07 | 1,182.73 |
| 500,000 | 6,511.4 | 207.46 | 579.68 | 2.76 | 447.06 | 7,358.11 | 876.65 | 6,814.44 |

### 6.3 Tokenization: In-Process vs `ProcessPoolExecutor` (2 Workers)

| Batch Size | In-Process (ms) | `ProcessPoolExecutor` (ms) | Bottleneck Observation |
|---:|---:|---:|---|
| 100 | 1.369 | 20.266 | Process IPC pickling dominates (`14.8x` slower) |
| 1,000 | 15.510 | 26.319 | IPC overhead still exceeds regex CPU cost |
| 10,000 | 105.557 | 171.416 | Serializing `dict[str, list[int]]` across pipes costs more than regex scan |

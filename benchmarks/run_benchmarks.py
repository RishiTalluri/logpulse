"""Controlled benchmark suite across 10k, 100k, and 500k events.

Methodology notes (honest measurement boundaries):
- Pipeline ingestion throughput skips HTTP/FastAPI serialization and stages events directly
  into LogRepository + BoundedLogQueue to isolate worker, SQLite, and indexing performance.
- Redis benchmarks use in-process `FakeRedis`, not an external networked Redis daemon.
- Search comparisons evaluate LogPulse's InvertedIndex against:
  1. SQLite FTS5 (`logs_fts`) performing the same COUNT(*) + chronological LIMIT 50 query.
  2. SQLite `LOWER(message) LIKE` performing the same COUNT(*) + chronological LIMIT 50 query.
  3. Python-loop full scan (`repository.full_scan_search`).
- Startup index reload (`load_persisted_index`) is measured directly by reconstructing a fresh
  InvertedIndex from persisted SQLite `index_segments`.
"""

from __future__ import annotations

import asyncio
import gc
import json
import os
import sqlite3
import statistics
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import httpx
import psutil

from app.config import Settings
from app.indexing.inverted_index import InvertedIndex
from app.indexing.tokenizer import tokenize_batch_worker
from app.ingestion.collector import _staged_to_queue_item
from app.ingestion.validator import validate_raw_event
from app.main import create_app
from app.storage.repository import SearchFilters, _row_to_log_record


def _generate_staged_chunk(start_idx: int, count: int, seed: int = 42) -> list[dict[str, Any]]:
    services = ["auth-service", "payment-service", "order-service", "inventory-service"]
    levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    templates = [
        "User login successful for account user_{u}",
        "Payment gateway connection timeout for transaction TXN{t}",
        "Order fulfillment completed in {ms}ms for order ORD{t}",
        "Database deadlock retry attempt {r} on shard_{s}",
        "Cache warmup completed for service_{s} items={u}",
    ]
    out: list[dict[str, Any]] = []
    for i in range(start_idx, start_idx + count):
        lvl = levels[i % 5]
        svc = services[i % 4]
        tmpl = templates[i % 5]
        sec = i % 60
        minute = (i // 60) % 60
        hour = (i // 3600) % 24
        out.append(
            {
                "event_id": f"bench_{seed}_{i}",
                "timestamp": f"2026-12-17T{hour:02d}:{minute:02d}:{sec:02d}Z",
                "service": svc,
                "level": lvl,
                "message": tmpl.format(
                    u=100 + (i % 900),
                    t=1000 + i,
                    ms=10 + (i % 500),
                    r=i % 4,
                    s=i % 8,
                ),
                "source": "benchmark_gen",
                "metadata": {"seq": i, "shard": i % 8},
            }
        )
    if count >= 10:
        for j in range(0, count - 1, 17):
            out[j], out[j + 1] = out[j + 1], out[j]
    return out


def _build_fts5_index(conn: sqlite3.Connection) -> float:
    t0 = time.perf_counter()
    conn.execute("BEGIN IMMEDIATE")
    conn.execute(
        "CREATE VIRTUAL TABLE IF NOT EXISTS logs_fts "
        "USING fts5(message, content='logs', content_rowid='id')"
    )
    conn.execute("INSERT INTO logs_fts(logs_fts) VALUES('rebuild')")
    conn.execute("COMMIT")
    return (time.perf_counter() - t0) * 1000.0


def _run_sqlite_like_query(
    conn: sqlite3.Connection,
    where_sql: str,
    params: list[Any],
    limit: int = 50,
) -> tuple[int, int, float]:
    t0 = time.perf_counter()
    total = int(
        conn.execute(
            f"SELECT COUNT(*) FROM logs WHERE status = 'INDEXED' AND {where_sql}",
            params,
        ).fetchone()[0]
    )
    rows = conn.execute(
        f"SELECT * FROM logs WHERE status = 'INDEXED' AND {where_sql} "
        "ORDER BY timestamp_ns DESC, event_id DESC LIMIT ?",
        [*params, limit],
    ).fetchall()
    records = [_row_to_log_record(r) for r in rows]
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return total, len(records), elapsed_ms


def _run_sqlite_fts5_query(
    conn: sqlite3.Connection,
    match_expr: str,
    extra_where: str = "",
    extra_params: list[Any] | None = None,
    limit: int = 50,
) -> tuple[int, int, float]:
    extra = f" AND {extra_where}" if extra_where else ""
    params = [match_expr, *(extra_params or [])]
    t0 = time.perf_counter()
    total = int(
        conn.execute(
            f"SELECT COUNT(*) FROM logs_fts f CROSS JOIN logs l ON l.id = f.rowid "
            f"WHERE logs_fts MATCH ? AND l.status = 'INDEXED'{extra}",
            params,
        ).fetchone()[0]
    )
    rows = conn.execute(
        f"SELECT l.* FROM logs_fts f CROSS JOIN logs l ON l.id = f.rowid "
        f"WHERE logs_fts MATCH ? AND l.status = 'INDEXED'{extra} "
        "ORDER BY l.timestamp_ns DESC, l.event_id DESC LIMIT ?",
        [*params, limit],
    ).fetchall()
    records = [_row_to_log_record(r) for r in rows]
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return total, len(records), elapsed_ms


async def _run_pipeline_workload(
    *,
    num_events: int,
    worker_count: int,
    batch_size: int,
    chunk_submit_size: int = 2000,
    seed: int = 42,
    measure_search: bool = False,
) -> dict[str, Any]:
    gc.collect()
    proc = psutil.Process(os.getpid())
    rss_before_mb = proc.memory_info().rss / (1024 * 1024)

    with tempfile.TemporaryDirectory() as tmp_dir:
        db_path = str(Path(tmp_dir) / "bench.db")
        cfg = Settings(
            db_path=db_path,
            sqlite_synchronous="NORMAL",
            redis_enabled=True,
            queue_capacity=20_000,
            worker_count=worker_count,
            batch_size=batch_size,
            batch_flush_interval_seconds=0.01,
            use_process_pool_threshold=0,
            shutdown_drain_timeout_seconds=30.0,
        )
        fr = fakeredis.aioredis.FakeRedis(decode_responses=True)
        app = create_app(settings=cfg, redis_client=fr)

        async with app.router.lifespan_context(app):
            engine = app.state.engine
            rss_peak_mb = proc.memory_info().rss / (1024 * 1024)

            t0 = time.perf_counter()
            for start in range(0, num_events, chunk_submit_size):
                cur_n = min(chunk_submit_size, num_events - start)
                raw_chunk = _generate_staged_chunk(start, cur_n, seed=seed)
                staged_chunk = [validate_raw_event(ev) for ev in raw_chunk]
                accepted, _ = await engine.repository.stage_bulk_events(staged_chunk)

                q_items = [_staged_to_queue_item(doc_id, ev) for doc_id, ev in accepted]
                granted = await engine.queue.reserve(len(q_items), timeout_seconds=30.0)
                assert granted == len(q_items)
                engine.queue.enqueue_reserved(q_items)
                cur_rss = proc.memory_info().rss / (1024 * 1024)
                if cur_rss > rss_peak_mb:
                    rss_peak_mb = cur_rss

            ok = await engine.pipeline.wait_until_idle(timeout_seconds=180.0)
            assert ok, "Pipeline timed out waiting for idle"
            duration_s = time.perf_counter() - t0
            rss_after_mb = proc.memory_info().rss / (1024 * 1024)
            rss_peak_mb = max(rss_peak_mb, rss_after_mb)

            snap = engine.metrics.snapshot(
                current_queue_size=engine.queue.qsize(),
                queue_capacity=engine.queue.maxsize,
            )

            search_stats: dict[str, Any] = {}
            reload_stats: dict[str, Any] = {}
            if measure_search:
                # Measure real persisted index reload into a fresh InvertedIndex instance
                t_rel = time.perf_counter()
                fresh_index = InvertedIndex()
                reloaded_docs, _ = await engine.repository.load_persisted_index(fresh_index)
                reload_ms = (time.perf_counter() - t_rel) * 1000.0
                assert reloaded_docs == num_events
                reload_stats = {
                    "reloaded_docs": reloaded_docs,
                    "reload_index_ms": round(reload_ms, 2),
                }

                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://bench"
                ) as client:
                    # 1. Cold cache (indexed HTTP search via FakeRedis miss)
                    miss_times: list[float] = []
                    for q_param in [
                        {"q": "gateway timeout", "limit": 50},
                        {"phrase": "payment gateway connection timeout", "limit": 50},
                        {"q": "deadlock OR login", "operator": "OR", "level": "ERROR", "limit": 50},
                    ]:
                        t_q = time.perf_counter()
                        r = await client.get("/api/v1/search", params=q_param)
                        assert r.status_code == 200
                        assert r.json()["cache_hit"] is False
                        miss_times.append((time.perf_counter() - t_q) * 1000.0)

                    # 2. Warm FakeRedis cache (cache hit)
                    hit_times: list[float] = []
                    for q_param in [
                        {"q": "gateway timeout", "limit": 50},
                        {"phrase": "payment gateway connection timeout", "limit": 50},
                        {"q": "deadlock OR login", "operator": "OR", "level": "ERROR", "limit": 50},
                    ] * 10:
                        t_q = time.perf_counter()
                        r = await client.get("/api/v1/search", params=q_param)
                        assert r.status_code == 200
                        assert r.json()["cache_hit"] is True
                        hit_times.append((time.perf_counter() - t_q) * 1000.0)

                    # 3. Direct LogPulse InvertedIndex + SQLite repository (same work as SQL/FTS5)
                    t_lp_kw = time.perf_counter()
                    cand_kw = engine.query_engine.execute(q="gateway timeout", operator="AND")
                    lp_kw_total, lp_kw_rows, _ = await engine.repository.search_logs(
                        cand_kw, SearchFilters(limit=50)
                    )
                    lp_kw_ms = (time.perf_counter() - t_lp_kw) * 1000.0

                    t_lp_ph = time.perf_counter()
                    cand_ph = engine.query_engine.execute(
                        phrase="payment gateway connection timeout"
                    )
                    lp_ph_total, lp_ph_rows, _ = await engine.repository.search_logs(
                        cand_ph, SearchFilters(limit=50)
                    )
                    lp_ph_ms = (time.perf_counter() - t_lp_ph) * 1000.0

                    # 4. Python-loop full scan baseline
                    t_fs1 = time.perf_counter()
                    fs_kw_total, _ = await engine.repository.full_scan_search(
                        terms=["gateway", "timeout"],
                        operator="AND",
                        filters=SearchFilters(limit=50),
                    )
                    fs_kw_ms = (time.perf_counter() - t_fs1) * 1000.0

                    t_fs2 = time.perf_counter()
                    fs_ph_total, _ = await engine.repository.full_scan_search(
                        terms=[],
                        phrase_terms=["payment", "gateway", "connection", "timeout"],
                        filters=SearchFilters(limit=50),
                    )
                    fs_ph_ms = (time.perf_counter() - t_fs2) * 1000.0

                    assert lp_kw_total == fs_kw_total
                    assert lp_ph_total == fs_ph_total

                    # 5. SQLite LIKE and SQLite FTS5 on the exact same SQLite DB & rows
                    fts_conn = sqlite3.connect(db_path)
                    fts_conn.row_factory = sqlite3.Row
                    try:
                        fts_build_ms = _build_fts5_index(fts_conn)

                        like_kw_total, like_kw_cnt, like_kw_ms = _run_sqlite_like_query(
                            fts_conn,
                            "LOWER(message) LIKE ? AND LOWER(message) LIKE ?",
                            ["%gateway%", "%timeout%"],
                        )
                        like_ph_total, like_ph_cnt, like_ph_ms = _run_sqlite_like_query(
                            fts_conn,
                            "LOWER(message) LIKE ?",
                            ["%payment gateway connection timeout%"],
                        )
                        fts_kw_total, fts_kw_cnt, fts_kw_ms = _run_sqlite_fts5_query(
                            fts_conn, "gateway AND timeout"
                        )
                        fts_ph_total, fts_ph_cnt, fts_ph_ms = _run_sqlite_fts5_query(
                            fts_conn, '"payment gateway connection timeout"'
                        )
                    finally:
                        fts_conn.close()

                    assert like_kw_total == fts_kw_total == lp_kw_total
                    assert like_ph_total == fts_ph_total == lp_ph_total
                    assert like_kw_cnt == fts_kw_cnt == len(lp_kw_rows)
                    assert like_ph_cnt == fts_ph_cnt == len(lp_ph_rows)

                    search_stats = {
                        "cache_miss_avg_ms": round(sum(miss_times) / len(miss_times), 3),
                        "cache_hit_avg_ms": round(sum(hit_times) / len(hit_times), 3),
                        "logpulse_keyword_ms": round(lp_kw_ms, 3),
                        "fts5_keyword_ms": round(fts_kw_ms, 3),
                        "sqlite_like_keyword_ms": round(like_kw_ms, 3),
                        "python_scan_keyword_ms": round(fs_kw_ms, 3),
                        "logpulse_phrase_ms": round(lp_ph_ms, 3),
                        "fts5_phrase_ms": round(fts_ph_ms, 3),
                        "sqlite_like_phrase_ms": round(like_ph_ms, 3),
                        "python_scan_phrase_ms": round(fs_ph_ms, 3),
                        "fts5_rebuild_ms": round(fts_build_ms, 2),
                        "matched_docs": lp_kw_total,
                    }

        await fr.aclose()

    return {
        "events": num_events,
        "workers": worker_count,
        "batch_size": batch_size,
        "duration_s": round(duration_s, 3),
        "throughput_eps": round(num_events / duration_s, 1),
        "avg_latency_ms": snap.avg_processing_latency_ms,
        "p95_latency_ms": snap.p95_processing_latency_ms,
        "p99_latency_ms": snap.p99_processing_latency_ms,
        "avg_db_write_ms": snap.avg_database_write_latency_ms,
        "rss_before_mb": round(rss_before_mb, 2),
        "rss_peak_mb": round(rss_peak_mb, 2),
        "rss_delta_mb": round(rss_peak_mb - rss_before_mb, 2),
        "reload": reload_stats,
        "search": search_stats,
    }


def _benchmark_process_pool_vs_in_process(repeats: int = 5) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    with ProcessPoolExecutor(max_workers=2) as pool:
        # Warm up worker processes before timing
        list(pool.map(tokenize_batch_worker, [[(1, "warmup message")]]))
        for n in (100, 1000, 10_000):
            items = [(i, f"Payment gateway timeout error retry shard {i}") for i in range(n)]
            chunks = [items[: n // 2], items[n // 2 :]]

            in_proc_runs: list[float] = []
            pool_runs: list[float] = []
            for _ in range(repeats):
                t0 = time.perf_counter()
                _ = tokenize_batch_worker(items)
                in_proc_runs.append((time.perf_counter() - t0) * 1000.0)

                t1 = time.perf_counter()
                _ = list(pool.map(tokenize_batch_worker, chunks))
                pool_runs.append((time.perf_counter() - t1) * 1000.0)

            results.append(
                {
                    "batch_size": n,
                    "repeats": repeats,
                    "in_process_median_ms": round(statistics.median(in_proc_runs), 3),
                    "in_process_min_ms": round(min(in_proc_runs), 3),
                    "in_process_max_ms": round(max(in_proc_runs), 3),
                    "process_pool_2w_median_ms": round(statistics.median(pool_runs), 3),
                    "process_pool_2w_min_ms": round(min(pool_runs), 3),
                    "process_pool_2w_max_ms": round(max(pool_runs), 3),
                }
            )
    return results


async def run_all_benchmarks() -> dict[str, Any]:
    report: dict[str, Any] = {
        "methodology": {
            "ingestion_skips_http": True,
            "redis_implementation": "FakeRedis (in-process)",
            "full_scan_baseline": (
                "Python loop (repository.full_scan_search) plus SQL LIKE and FTS5"
            ),
        }
    }

    print("1/3 Benchmarking single-worker vs multi-worker & batch sizes (10,000 events)...")
    worker_batch_results = []
    for workers, bsz in [(1, 200), (4, 50), (4, 200), (4, 1000)]:
        res = await _run_pipeline_workload(
            num_events=10_000, worker_count=workers, batch_size=bsz, seed=100 + workers + bsz
        )
        worker_batch_results.append(res)
        print(" ", res)
    report["worker_and_batch_matrix_10k"] = worker_batch_results

    print("2/3 Benchmarking scale, reload, FTS5, LIKE, & search (10k, 100k, 500k events)...")
    scale_results = []
    for vol in (10_000, 100_000, 500_000):
        res = await _run_pipeline_workload(
            num_events=vol,
            worker_count=4,
            batch_size=1000,
            chunk_submit_size=5000,
            seed=vol,
            measure_search=True,
        )
        scale_results.append(res)
        print(" ", res)
    report["scale_and_search"] = scale_results

    print("3/3 Benchmarking in-process vs ProcessPoolExecutor tokenization (5 repeats)...")
    report["tokenization_concurrency"] = _benchmark_process_pool_vs_in_process(repeats=5)
    print(" ", report["tokenization_concurrency"])
    return report


def main() -> None:
    report = asyncio.run(run_all_benchmarks())
    out_dir = Path("benchmarks/results")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "latest_benchmark.json"
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Saved benchmark results to {out_path}")


if __name__ == "__main__":
    main()

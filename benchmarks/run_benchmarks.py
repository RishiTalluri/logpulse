"""Controlled end-to-end benchmarking script across 10k, 100k, and 500k events.

Evaluates:
1. Single-worker vs multi-worker pipeline throughput.
2. Varying batch sizes (50, 200, 1000).
3. Search performance with vs without Redis caching (cache miss vs hit).
4. Indexed search vs full-scan search.
5. Processing throughput under increasing scale (10k, 100k, 500k events).
6. Process RSS memory consumption under sustained ingestion.
7. Tokenization IPC overhead: in-process vs ProcessPoolExecutor across batch sizes.
"""

from __future__ import annotations

import asyncio
import gc
import json
import os
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import httpx
import psutil

from app.config import Settings
from app.indexing.tokenizer import tokenize_batch_worker
from app.ingestion.validator import validate_raw_event
from app.main import create_app
from app.storage.repository import SearchFilters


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
                from app.ingestion.collector import _staged_to_queue_item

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
            if measure_search:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://bench"
                ) as client:
                    # 1. Cold cache (indexed search)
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

                    # 2. Warm Redis cache (cache hit)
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

                    # 3. Full-table scan baseline
                    t_fs1 = time.perf_counter()
                    fs_total, _ = await engine.repository.full_scan_search(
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
                    fs_phrase_ms = (time.perf_counter() - t_fs2) * 1000.0

                    # Compare indexed HTTP latency on exact same queries
                    t_idx1 = time.perf_counter()
                    r_idx1 = await client.get(
                        "/api/v1/search", params={"q": "gateway timeout", "limit": 50, "offset": 1}
                    )
                    idx_kw_ms = (time.perf_counter() - t_idx1) * 1000.0
                    assert r_idx1.json()["total"] == fs_total

                    t_idx2 = time.perf_counter()
                    r_idx2 = await client.get(
                        "/api/v1/search",
                        params={
                            "phrase": "payment gateway connection timeout",
                            "limit": 50,
                            "offset": 1,
                        },
                    )
                    idx_phrase_ms = (time.perf_counter() - t_idx2) * 1000.0
                    assert r_idx2.json()["total"] == fs_ph_total

                    search_stats = {
                        "cache_miss_avg_ms": round(sum(miss_times) / len(miss_times), 3),
                        "cache_hit_avg_ms": round(sum(hit_times) / len(hit_times), 3),
                        "indexed_keyword_ms": round(idx_kw_ms, 3),
                        "full_scan_keyword_ms": round(fs_kw_ms, 3),
                        "indexed_phrase_ms": round(idx_phrase_ms, 3),
                        "full_scan_phrase_ms": round(fs_phrase_ms, 3),
                        "matched_docs": fs_total,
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
        "search": search_stats,
    }


def _benchmark_process_pool_vs_in_process() -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    with ProcessPoolExecutor(max_workers=2) as pool:
        # Warm up workers before timing
        list(pool.map(tokenize_batch_worker, [[(1, "warmup message")]]))
        for n in (100, 1000, 10_000):
            items = [(i, f"Payment gateway timeout error retry shard {i}") for i in range(n)]
            t0 = time.perf_counter()
            _ = tokenize_batch_worker(items)
            in_proc_ms = (time.perf_counter() - t0) * 1000.0

            chunks = [items[: n // 2], items[n // 2 :]]
            t1 = time.perf_counter()
            _ = list(pool.map(tokenize_batch_worker, chunks))
            pool_ms = (time.perf_counter() - t1) * 1000.0

            results.append(
                {
                    "batch_size": n,
                    "in_process_ms": round(in_proc_ms, 3),
                    "process_pool_2w_ms": round(pool_ms, 3),
                }
            )
    return results


async def run_all_benchmarks() -> dict[str, Any]:
    report: dict[str, Any] = {}

    print("1/3 Benchmarking single-worker vs multi-worker & batch sizes (10,000 events)...")
    worker_batch_results = []
    for workers, bsz in [(1, 200), (4, 50), (4, 200), (4, 1000)]:
        res = await _run_pipeline_workload(
            num_events=10_000, worker_count=workers, batch_size=bsz, seed=100 + workers + bsz
        )
        worker_batch_results.append(res)
        print(" ", res)
    report["worker_and_batch_matrix_10k"] = worker_batch_results

    print("2/3 Benchmarking scale & search (10k, 100k, 500k events)...")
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

    print("3/3 Benchmarking in-process vs ProcessPoolExecutor tokenization...")
    report["tokenization_concurrency"] = _benchmark_process_pool_vs_in_process()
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

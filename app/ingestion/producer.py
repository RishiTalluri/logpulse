"""Configurable multi-service synthetic log generator using asyncio and httpx."""

from __future__ import annotations

import argparse
import asyncio
import email.utils
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

DEFAULT_SERVICES = [
    "auth-service",
    "payment-service",
    "order-service",
    "inventory-service",
    "notification-service",
]

DEFAULT_LEVEL_WEIGHTS = {
    "DEBUG": 0.10,
    "INFO": 0.55,
    "WARNING": 0.20,
    "ERROR": 0.12,
    "CRITICAL": 0.03,
}

_MESSAGE_TEMPLATES = {
    "DEBUG": [
        "Cache lookup for session token user_{uid} completed in {ms}ms",
        "Serialized request payload for transaction TXN{txn}",
        "Connection pool check active={cnt} idle=4",
    ],
    "INFO": [
        "User login successful for account user_{uid}",
        "Payment authorized for transaction TXN{txn} amount={amt}",
        "Order fulfillment dispatched for order ORD{txn}",
        "Health probe completed successfully in {ms}ms",
    ],
    "WARNING": [
        "High latency detected on downstream database query ({ms}ms)",
        "Payment retry scheduled attempt={cnt} for transaction TXN{txn}",
        "Rate limit approaching threshold for user_{uid}",
    ],
    "ERROR": [
        "Payment gateway connection timeout after {ms}ms for TXN{txn}",
        "Database deadlock detected during order update ORD{txn}",
        "Failed to deliver webhook notification attempt={cnt}",
    ],
    "CRITICAL": [
        "Payment processor circuit breaker opened after {cnt} consecutive failures",
        "Primary database connection pool exhausted in {svc}",
    ],
}


@dataclass(slots=True)
class GeneratorConfig:
    """Configuration for multi-service concurrent log generation."""

    total_events: int = 1000
    services: list[str] = field(default_factory=lambda: list(DEFAULT_SERVICES))
    service_rates: dict[str, float] | None = None
    level_weights: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_LEVEL_WEIGHTS))
    error_frequency: float | None = None
    rate_per_second: float = 0.0  # 0 = unthrottled
    batch_size: int = 50
    out_of_order_ratio: float = 0.1
    duplicate_ratio: float = 0.02
    malformed_ratio: float = 0.01
    max_retries: int = 3
    retry_base_delay_seconds: float = 0.05
    retry_max_delay_seconds: float = 2.0
    seed: int | None = 42


@dataclass(slots=True)
class GeneratorReport:
    """Summary of a completed log generation run."""

    total_sent: int
    accepted: int
    duplicates_rejected: int
    malformed_rejected: int
    queue_rejected: int
    http_errors: int
    duration_seconds: float
    events_per_second: float


def build_synthetic_event(
    rng: random.Random,
    service: str,
    level: str,
    out_of_order_ratio: float = 0.0,
) -> dict[str, Any]:
    """Generate a single realistic structured log payload."""
    templates = _MESSAGE_TEMPLATES[level]
    msg_tmpl = rng.choice(templates)
    uid = rng.randint(100, 9999)
    txn = rng.randint(1000, 99999)
    cnt = rng.randint(1, 5)
    ms = rng.randint(5, 2500)
    amt = f"{rng.uniform(10.0, 950.0):.2f}"
    message = msg_tmpl.format(uid=uid, txn=txn, cnt=cnt, ms=ms, amt=amt, svc=service)

    ts = datetime.now(UTC)
    if out_of_order_ratio > 0 and rng.random() < out_of_order_ratio:
        jitter_sec = rng.uniform(-300.0, 15.0)
        ts = ts + timedelta(seconds=jitter_sec)

    return {
        "event_id": f"evt_{uuid.uuid4().hex}",
        "timestamp": ts.isoformat().replace("+00:00", "Z"),
        "service": service,
        "level": level,
        "message": message,
        "source": f"{service.replace('-', '_')}_worker",
        "metadata": {
            "transaction_id": f"TXN{txn}",
            "retry_count": cnt,
            "duration_ms": ms,
            "user_id": f"user_{uid}",
        },
    }


def _parse_retry_after(header_value: str | None) -> float | None:
    """Parse HTTP Retry-After header (seconds or HTTP-date) into delay seconds."""
    if not header_value:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        target = email.utils.parsedate_to_datetime(raw)
        if target.tzinfo is None:
            target = target.replace(tzinfo=UTC)
        return max(0.0, (target - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError):
        return None


def _compute_retry_delay(
    attempt: int,
    base_delay: float,
    max_delay: float,
    retry_after: float | None,
    rng: random.Random,
) -> float:
    exp = min(max_delay, base_delay * (2**attempt))
    jittered = exp * rng.uniform(0.8, 1.2)
    if retry_after is not None:
        return max(jittered, retry_after)
    return jittered


def _resolve_weights(config: GeneratorConfig) -> tuple[list[str], list[float]]:
    weights = dict(config.level_weights)
    if config.error_frequency is not None:
        err_total = max(0.0, min(1.0, config.error_frequency))
        non_err_total = 1.0 - err_total
        weights["ERROR"] = err_total * 0.8
        weights["CRITICAL"] = err_total * 0.2
        base_non = sum(weights.get(lvl, 0.0) for lvl in ("DEBUG", "INFO", "WARNING"))
        for lvl in ("DEBUG", "INFO", "WARNING"):
            w = weights.get(lvl, 0.0)
            weights[lvl] = (w / base_non * non_err_total) if base_non > 0 else non_err_total / 3.0
    levels = list(weights.keys())
    probs = [weights[lvl] for lvl in levels]
    return levels, probs


async def run_log_generator(
    client: httpx.AsyncClient,
    config: GeneratorConfig,
) -> GeneratorReport:
    """Simulate multiple independent services emitting logs concurrently over HTTP."""
    levels, level_probs = _resolve_weights(config)
    services = config.services or list(DEFAULT_SERVICES)
    n_services = len(services)

    # Partition total_events across simulated services proportional to service_rates if given.
    if config.service_rates:
        total_rate = sum(max(0.01, config.service_rates.get(s, 1.0)) for s in services)
        counts = [
            int(config.total_events * max(0.01, config.service_rates.get(s, 1.0)) / total_rate)
            for s in services
        ]
    else:
        base, rem = divmod(config.total_events, n_services)
        counts = [base + (1 if i < rem else 0) for i in range(n_services)]

    # Fix rounding remainder on the first service.
    diff = config.total_events - sum(counts)
    if counts:
        counts[0] += diff

    sent_ids: list[str] = []
    lock = asyncio.Lock()
    stats = {
        "total_sent": 0,
        "accepted": 0,
        "duplicates_rejected": 0,
        "malformed_rejected": 0,
        "queue_rejected": 0,
        "http_errors": 0,
    }

    async def _service_producer(svc_idx: int, service: str, count: int) -> None:
        if count <= 0:
            return
        local_rng = random.Random((config.seed or 0) + svc_idx * 997)
        if config.service_rates and service in config.service_rates:
            svc_rate = config.service_rates[service]
        elif config.rate_per_second > 0:
            svc_rate = config.rate_per_second / n_services
        else:
            svc_rate = 0.0

        remaining = count
        batch_sz = max(1, config.batch_size)

        while remaining > 0:
            cur_sz = min(batch_sz, remaining)
            remaining -= cur_sz
            payloads: list[dict[str, Any]] = []

            for _ in range(cur_sz):
                roll = local_rng.random()
                if roll < config.malformed_ratio:
                    payloads.append({"service": service, "level": "BOGUS", "message": None})
                elif roll < config.malformed_ratio + config.duplicate_ratio and sent_ids:
                    dup_id = local_rng.choice(sent_ids[-min(len(sent_ids), 200) :])
                    ev = build_synthetic_event(
                        local_rng, service, local_rng.choices(levels, level_probs, k=1)[0], 0.0
                    )
                    ev["event_id"] = dup_id
                    payloads.append(ev)
                else:
                    lvl = local_rng.choices(levels, level_probs, k=1)[0]
                    ev = build_synthetic_event(local_rng, service, lvl, config.out_of_order_ratio)
                    payloads.append(ev)
                    async with lock:
                        if len(sent_ids) < 2000:
                            sent_ids.append(ev["event_id"])

            t_req = time.monotonic()
            pending_payloads = list(payloads)
            is_single = len(pending_payloads) == 1 and config.batch_size == 1

            async with lock:
                stats["total_sent"] += len(pending_payloads)

            for attempt in range(config.max_retries + 1):
                try:
                    if is_single:
                        resp = await client.post("/api/v1/logs", json=pending_payloads[0])
                        if resp.status_code in (200, 202):
                            async with lock:
                                stats["accepted"] += 1
                            break
                        if resp.status_code == 409:
                            async with lock:
                                stats["duplicates_rejected"] += 1
                            break
                        if resp.status_code == 422:
                            async with lock:
                                stats["malformed_rejected"] += 1
                            break
                        if resp.status_code in (429, 503):
                            if attempt < config.max_retries:
                                delay = _compute_retry_delay(
                                    attempt,
                                    config.retry_base_delay_seconds,
                                    config.retry_max_delay_seconds,
                                    _parse_retry_after(resp.headers.get("Retry-After")),
                                    local_rng,
                                )
                                await asyncio.sleep(delay)
                                continue
                            async with lock:
                                if resp.status_code == 429:
                                    stats["queue_rejected"] += 1
                                else:
                                    stats["http_errors"] += 1
                            break
                        async with lock:
                            stats["http_errors"] += 1
                        break

                    resp = await client.post("/api/v1/logs/bulk", json={"events": pending_payloads})
                    if resp.status_code in (200, 202):
                        body = resp.json()
                        q_rej = int(body.get("queue_rejected", 0))
                        async with lock:
                            stats["accepted"] += int(body.get("accepted", 0))
                            stats["duplicates_rejected"] += int(body.get("duplicates_rejected", 0))
                            stats["malformed_rejected"] += int(body.get("malformed_rejected", 0))

                        if q_rej <= 0:
                            break

                        rejected_ids = {
                            err.get("event_id")
                            for err in body.get("errors", [])
                            if err.get("error_type") == "queue_full" and err.get("event_id")
                        }
                        if rejected_ids:
                            retry_batch = [
                                p for p in pending_payloads if p.get("event_id") in rejected_ids
                            ]
                        else:
                            accepted_set = set(body.get("accepted_event_ids", []))
                            dup_set = set(body.get("duplicate_event_ids", []))
                            retry_batch = [
                                p
                                for p in pending_payloads
                                if p.get("event_id")
                                and p.get("event_id") not in accepted_set
                                and p.get("event_id") not in dup_set
                            ]

                        if attempt < config.max_retries and retry_batch:
                            pending_payloads = retry_batch
                            delay = _compute_retry_delay(
                                attempt,
                                config.retry_base_delay_seconds,
                                config.retry_max_delay_seconds,
                                _parse_retry_after(resp.headers.get("Retry-After")),
                                local_rng,
                            )
                            await asyncio.sleep(delay)
                            continue

                        async with lock:
                            stats["queue_rejected"] += q_rej
                        break

                    if resp.status_code in (429, 503):
                        if attempt < config.max_retries:
                            delay = _compute_retry_delay(
                                attempt,
                                config.retry_base_delay_seconds,
                                config.retry_max_delay_seconds,
                                _parse_retry_after(resp.headers.get("Retry-After")),
                                local_rng,
                            )
                            await asyncio.sleep(delay)
                            continue
                        async with lock:
                            if resp.status_code == 429:
                                stats["queue_rejected"] += len(pending_payloads)
                            else:
                                stats["http_errors"] += len(pending_payloads)
                        break

                    if resp.status_code == 422:
                        async with lock:
                            stats["malformed_rejected"] += len(pending_payloads)
                        break

                    async with lock:
                        stats["http_errors"] += len(pending_payloads)
                    break
                except httpx.HTTPError:
                    if attempt < config.max_retries:
                        delay = _compute_retry_delay(
                            attempt,
                            config.retry_base_delay_seconds,
                            config.retry_max_delay_seconds,
                            None,
                            local_rng,
                        )
                        await asyncio.sleep(delay)
                        continue
                    async with lock:
                        stats["http_errors"] += len(pending_payloads)
                    break

            if svc_rate > 0:
                target_elapsed = cur_sz / svc_rate
                elapsed = time.monotonic() - t_req
                if target_elapsed > elapsed:
                    await asyncio.sleep(target_elapsed - elapsed)

    t0 = time.perf_counter()
    await asyncio.gather(
        *(
            _service_producer(idx, svc, cnt)
            for idx, (svc, cnt) in enumerate(zip(services, counts, strict=True))
        )
    )
    duration = max(1e-6, time.perf_counter() - t0)
    return GeneratorReport(
        total_sent=stats["total_sent"],
        accepted=stats["accepted"],
        duplicates_rejected=stats["duplicates_rejected"],
        malformed_rejected=stats["malformed_rejected"],
        queue_rejected=stats["queue_rejected"],
        http_errors=stats["http_errors"],
        duration_seconds=round(duration, 4),
        events_per_second=round(stats["total_sent"] / duration, 2),
    )


async def _cli_main() -> None:
    parser = argparse.ArgumentParser(description="Simulate concurrent multi-service log traffic")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Target engine base URL")
    parser.add_argument("--events", type=int, default=1000, help="Total events to emit")
    parser.add_argument("--rate", type=float, default=0.0, help="Target events/sec (0=unlimited)")
    parser.add_argument("--batch-size", type=int, default=50, help="Events per bulk request")
    parser.add_argument("--error-freq", type=float, default=None, help="Error/critical ratio 0..1")
    args = parser.parse_args()

    cfg = GeneratorConfig(
        total_events=args.events,
        rate_per_second=args.rate,
        batch_size=args.batch_size,
        error_frequency=args.error_freq,
    )
    async with httpx.AsyncClient(base_url=args.url, timeout=30.0) as client:
        report = await run_log_generator(client, cfg)
    print(report)


if __name__ == "__main__":
    asyncio.run(_cli_main())

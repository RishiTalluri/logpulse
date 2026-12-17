"""pytest-benchmark suite for core inverted index, tokenization, and search paths."""

from __future__ import annotations

from app.indexing.inverted_index import InvertedIndex
from app.indexing.query_engine import QueryEngine
from app.indexing.tokenizer import tokenize_with_positions

_SAMPLE_MESSAGES = [
    "Payment gateway connection timeout for transaction TXN1024",
    "User login successful from mobile client session 4412",
    "Order service retry scheduled after database deadlock",
    "Inventory reservation confirmed for item SKU8842",
    "CRITICAL connection pool exhausted on primary database shard",
]


def _build_index(n_docs: int) -> InvertedIndex:
    idx = InvertedIndex()
    batch = [
        (i, tokenize_with_positions(_SAMPLE_MESSAGES[i % len(_SAMPLE_MESSAGES)] + f" doc_{i}"))
        for i in range(1, n_docs + 1)
    ]
    idx.add_tokenized_batch(batch)
    return idx


def test_benchmark_tokenize_1000_messages(benchmark) -> None:
    msgs = [_SAMPLE_MESSAGES[i % len(_SAMPLE_MESSAGES)] for i in range(1000)]

    def _run() -> int:
        total = 0
        for m in msgs:
            total += len(tokenize_with_positions(m))
        return total

    res = benchmark(_run)
    assert res > 0


def test_benchmark_index_and_query_10k_docs(benchmark) -> None:
    idx = _build_index(10_000)
    qe = QueryEngine(idx)

    def _run() -> int:
        res = qe.execute("payment timeout", operator="AND")
        return len(res) if res is not None else 0

    count = benchmark(_run)
    assert count == 2000


def test_benchmark_phrase_query_10k_docs(benchmark) -> None:
    idx = _build_index(10_000)
    qe = QueryEngine(idx)

    def _run() -> int:
        res = qe.execute(phrase="gateway connection timeout")
        return len(res) if res is not None else 0

    count = benchmark(_run)
    assert count == 2000

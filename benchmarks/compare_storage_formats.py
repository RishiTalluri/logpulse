"""Reproducible benchmark comparing SQLite row-per-posting vs segment-packed persistence."""

from __future__ import annotations

import argparse
import array
import json
import sqlite3
import tempfile
import time
from pathlib import Path

from app.indexing.inverted_index import InvertedIndex
from app.indexing.tokenizer import tokenize_with_positions


def compare_storage_formats(
    num_docs: int = 100_000, batch_size: int = 1000
) -> dict[str, float | int]:
    """Compare SQLite row-per-posting WITHOUT ROWID vs segment-packed persistence."""
    sample_msgs = [
        "User login successful for account user_101",
        "Payment gateway connection timeout for transaction TXN1024",
        "Order fulfillment completed in 45ms for order ORD2048",
        "Database deadlock retry attempt 2 on shard_3",
        "Cache warmup completed for service_1 items=500",
    ]
    tokenized_docs = [
        (i, tokenize_with_positions(sample_msgs[i % len(sample_msgs)] + f" doc_{i}"))
        for i in range(1, num_docs + 1)
    ]

    with tempfile.TemporaryDirectory() as tmp_dir:
        # 1. Row-per-posting WITHOUT ROWID schema
        row_db = str(Path(tmp_dir) / "row_per_posting.db")
        conn_row = sqlite3.connect(row_db)
        conn_row.execute("PRAGMA journal_mode = WAL")
        conn_row.execute("PRAGMA synchronous = NORMAL")
        conn_row.execute(
            "CREATE TABLE terms (term_id INTEGER PRIMARY KEY AUTOINCREMENT, term TEXT UNIQUE)"
        )
        conn_row.execute(
            "CREATE TABLE postings ("
            "term_id INTEGER NOT NULL, doc_id INTEGER NOT NULL, pos BLOB NOT NULL, "
            "PRIMARY KEY (term_id, doc_id)) WITHOUT ROWID"
        )
        conn_row.execute("CREATE INDEX idx_postings_doc ON postings(doc_id)")

        term_to_id: dict[str, int] = {}
        total_posting_rows = 0
        t0 = time.perf_counter()
        for start in range(0, len(tokenized_docs), batch_size):
            batch = tokenized_docs[start : start + batch_size]
            new_terms: list[tuple[str,]] = []
            posting_rows: list[tuple[int, int, bytes]] = []
            for doc_id, term_pos in batch:
                for term, pos_list in term_pos.items():
                    tid = term_to_id.get(term)
                    if tid is None:
                        tid = len(term_to_id) + 1
                        term_to_id[term] = tid
                        new_terms.append((term,))
                    posting_rows.append((tid, doc_id, array.array("I", pos_list).tobytes()))
            total_posting_rows += len(posting_rows)
            with conn_row:
                if new_terms:
                    conn_row.executemany("INSERT INTO terms(term) VALUES (?)", new_terms)
                conn_row.executemany(
                    "INSERT INTO postings(term_id, doc_id, pos) VALUES (?, ?, ?)",
                    posting_rows,
                )
        row_write_s = time.perf_counter() - t0
        conn_row.close()

        # 2. Segment-packed zlib blob schema (used by LogPulse)
        seg_db = str(Path(tmp_dir) / "segment_packed.db")
        conn_seg = sqlite3.connect(seg_db)
        conn_seg.execute("PRAGMA journal_mode = WAL")
        conn_seg.execute("PRAGMA synchronous = NORMAL")
        conn_seg.execute(
            "CREATE TABLE index_segments ("
            "seg_id INTEGER PRIMARY KEY AUTOINCREMENT, doc_count INTEGER NOT NULL, "
            "payload BLOB NOT NULL)"
        )

        t1 = time.perf_counter()
        for start in range(0, len(tokenized_docs), batch_size):
            batch = tokenized_docs[start : start + batch_size]
            blob = InvertedIndex.serialize_segment(batch)
            with conn_seg:
                conn_seg.execute(
                    "INSERT INTO index_segments(doc_count, payload) VALUES (?, ?)",
                    (len(batch), blob),
                )
        seg_write_s = time.perf_counter() - t1

        # Measure full InvertedIndex.load_segments reload from segment_packed DB
        t2 = time.perf_counter()
        segments = [
            (int(r[0]), bytes(r[1]))
            for r in conn_seg.execute(
                "SELECT seg_id, payload FROM index_segments ORDER BY seg_id ASC"
            ).fetchall()
        ]
        reloaded = InvertedIndex()
        reloaded.load_segments(segments)
        seg_reload_ms = (time.perf_counter() - t2) * 1000.0
        conn_seg.close()

    return {
        "num_docs": num_docs,
        "batch_size": batch_size,
        "total_posting_rows": total_posting_rows,
        "row_per_posting_write_s": round(row_write_s, 3),
        "segment_packed_write_s": round(seg_write_s, 3),
        "speedup_factor": round(row_write_s / max(1e-6, seg_write_s), 2),
        "segment_reload_ms": round(seg_reload_ms, 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare SQLite index persistence formats")
    parser.add_argument("--docs", type=int, default=100_000, help="Number of documents")
    parser.add_argument("--batch-size", type=int, default=1000, help="Commit batch size")
    args = parser.parse_args()

    res = compare_storage_formats(num_docs=args.docs, batch_size=args.batch_size)
    out_dir = Path("benchmarks/results")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "storage_format_comparison.json"
    out_path.write_text(json.dumps(res, indent=2), encoding="utf-8")
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()

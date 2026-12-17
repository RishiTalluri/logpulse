"""Unit tests for the from-scratch positional InvertedIndex."""

from app.indexing.inverted_index import InvertedIndex


def test_inverted_index_basic_example() -> None:
    idx = InvertedIndex()
    idx.add_document(1, "User login successful")
    idx.add_document(2, "Payment failed")
    idx.add_document(3, "User payment successful")

    assert idx.get_postings_map() == {
        "failed": [2],
        "login": [1],
        "payment": [2, 3],
        "successful": [1, 3],
        "user": [1, 3],
    }


def test_case_insensitive_and_repeated_terms_in_document() -> None:
    idx = InvertedIndex()
    idx.add_document(10, "Timeout timeout TIMEOUT on gateway")

    assert idx.get_doc_ids("timeout") == [10]
    assert idx.get_doc_ids("TIMEOUT") == [10]
    assert idx.get_positional_map()["timeout"] == {10: [0, 1, 2]}


def test_update_and_delete_leave_no_stale_entries() -> None:
    idx = InvertedIndex()
    idx.add_document(1, "User login successful")
    idx.add_document(2, "Payment gateway timeout")

    # Updating doc 1 removes "login" completely since no other doc has it.
    idx.update_document(1, "User logout complete")
    postings = idx.get_postings_map()
    assert "login" not in postings
    assert "successful" not in postings
    assert postings["logout"] == [1]
    assert postings["user"] == [1]

    # Deleting doc 2 removes all of its unique terms cleanly.
    assert idx.delete_document(2) is True
    assert idx.delete_document(2) is False
    postings_after = idx.get_postings_map()
    assert set(postings_after.keys()) == {"complete", "logout", "user"}
    assert idx.document_count == 1


def test_out_of_order_doc_insertion_stays_sorted() -> None:
    idx = InvertedIndex()
    idx.add_document(30, "database timeout")
    idx.add_document(10, "database timeout")
    idx.add_document(20, "database connected")

    assert idx.get_doc_ids("database") == [10, 20, 30]
    assert list(idx.search_and(["database", "timeout"])) == [10, 30]
    assert list(idx.search_or(["connected", "timeout"])) == [10, 20, 30]


def test_phrase_search_positions_and_repeated_words() -> None:
    idx = InvertedIndex()
    idx.add_document(1, "Payment gateway connection timeout")
    idx.add_document(2, "Connection timeout at payment gateway")
    idx.add_document(3, "Retry retry failed now")

    assert list(idx.search_phrase("payment gateway")) == [1, 2]
    assert list(idx.search_phrase("gateway connection timeout")) == [1]
    assert list(idx.search_phrase("retry retry failed")) == [3]
    assert list(idx.search_phrase("connection payment")) == []


def test_segment_serialization_and_tombstone_reload() -> None:
    seg1 = InvertedIndex.serialize_segment(
        [
            (1, {"alpha": [0], "beta": [1]}),
            (2, {"alpha": [0], "gamma": [1]}),
        ]
    )
    seg2 = InvertedIndex.serialize_segment(
        [
            (2, {"alpha": [0], "delta": [1]}),  # updated doc 2
            (3, {"epsilon": [0]}),
        ]
    )

    idx = InvertedIndex()
    # Doc 1 deleted (tombstone max), Doc 2 valid only from seg_id >= 2.
    loaded = idx.load_segments(
        [(1, seg1), (2, seg2)],
        tombstones={1: 9_999_999, 2: 2},
    )
    assert loaded == 2
    assert idx.get_postings_map() == {
        "alpha": [2],
        "delta": [2],
        "epsilon": [3],
    }

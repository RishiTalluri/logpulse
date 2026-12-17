"""Unit tests for the boolean and exact-phrase QueryEngine."""

import pytest

from app.indexing.inverted_index import InvertedIndex
from app.indexing.query_engine import QueryEngine, QuerySyntaxError


def _sample_engine() -> QueryEngine:
    idx = InvertedIndex()
    idx.add_document(1, "Payment gateway connection timeout")
    idx.add_document(2, "User login successful")
    idx.add_document(3, "Payment retry failed due to timeout")
    idx.add_document(4, "Database connection pool exhausted")
    return QueryEngine(idx)


def test_keyword_and_boolean_queries() -> None:
    qe = _sample_engine()
    assert list(qe.execute("payment") or []) == [1, 3]
    assert list(qe.execute("payment timeout", operator="AND") or []) == [1, 3]
    assert list(qe.execute("login failed", operator="OR") or []) == [2, 3]
    assert list(qe.execute("(payment OR database) AND connection") or []) == [1, 4]
    assert list(qe.execute("payment AND NOT retry") or []) == [1]


def test_phrase_queries_inline_and_explicit() -> None:
    qe = _sample_engine()
    assert list(qe.execute('"payment gateway"') or []) == [1]
    assert list(qe.execute(phrase="connection timeout") or []) == [1]
    assert list(qe.execute(q="retry", phrase="due to timeout") or []) == [3]
    assert list(qe.execute(phrase="timeout connection") or []) == []


def test_empty_and_invalid_queries() -> None:
    qe = _sample_engine()
    assert qe.execute(None, None) is None
    assert list(qe.execute("", None) or []) == []
    assert list(qe.execute("   ", None) or []) == []
    assert list(qe.execute("???", None) or []) == []

    with pytest.raises(QuerySyntaxError):
        qe.execute("AND")
    with pytest.raises(QuerySyntaxError):
        qe.execute("()")
    with pytest.raises(QuerySyntaxError):
        qe.execute("(payment AND timeout")

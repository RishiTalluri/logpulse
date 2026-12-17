"""Unit tests for text normalization and positional tokenization."""

from app.indexing.tokenizer import (
    normalize_message,
    tokenize,
    tokenize_batch_worker,
    tokenize_with_positions,
)


def test_normalize_message_collapses_whitespace_and_control_chars() -> None:
    raw = "  Payment\tgateway\n\nconnection\x00timeout   "
    assert normalize_message(raw) == "Payment gateway connection timeout"


def test_tokenize_case_insensitive_and_alphanumeric() -> None:
    assert tokenize("User LOGIN Successful!") == ["user", "login", "successful"]
    assert tokenize("ERR_502: HTTP-500 at 10.0.0.1") == [
        "err",
        "502",
        "http",
        "500",
        "at",
        "10",
        "0",
        "0",
        "1",
    ]


def test_tokenize_empty_and_punctuation_only() -> None:
    assert tokenize("") == []
    assert tokenize("--- !!! ??? ___") == []


def test_tokenize_with_positions_handles_repeated_terms() -> None:
    pos = tokenize_with_positions("User login failed because user retry failed")
    assert pos == {
        "user": [0, 4],
        "login": [1],
        "failed": [2, 6],
        "because": [3],
        "retry": [5],
    }


def test_tokenize_batch_worker_output() -> None:
    out = tokenize_batch_worker([(1, "  Hello   World "), (2, "Retry   retry")])
    assert out == [
        (1, "Hello World", {"hello": [0], "world": [1]}),
        (2, "Retry retry", {"retry": [0, 1]}),
    ]

"""Text normalization and positional tokenization utilities."""

from __future__ import annotations

import re
import unicodedata

# Matches contiguous Unicode alphanumeric word sequences (splits on whitespace,
# punctuation, hyphens, and underscores).
_TOKEN_PATTERN = re.compile(r"[^\W_]+", re.UNICODE)
_WHITESPACE_PATTERN = re.compile(r"\s+")


def normalize_message(message: str) -> str:
    """Normalize log message text by NFKC folding and collapsing whitespace."""
    normalized = unicodedata.normalize("NFKC", message)
    # Replace ASCII control characters (except standard spacing) with spaces.
    cleaned = "".join(ch if ch >= " " or ch in "\t\n\r" else " " for ch in normalized)
    return _WHITESPACE_PATTERN.sub(" ", cleaned).strip()


def tokenize(text: str) -> list[str]:
    """Tokenize text into lowercase alphanumeric terms in appearance order."""
    if not text:
        return []
    folded = unicodedata.normalize("NFKC", text).lower()
    return _TOKEN_PATTERN.findall(folded)


def tokenize_with_positions(text: str) -> dict[str, list[int]]:
    """Tokenize text into a mapping of term -> sorted token positions.

    Repeated occurrences of the same term within a document are recorded once
    under that term key with all of their 0-based positions.
    """
    if not text:
        return {}
    folded = unicodedata.normalize("NFKC", text).lower()
    positions: dict[str, list[int]] = {}
    for pos, match in enumerate(_TOKEN_PATTERN.finditer(folded)):
        term = match.group(0)
        bucket = positions.get(term)
        if bucket is None:
            positions[term] = [pos]
        else:
            bucket.append(pos)
    return positions


def tokenize_batch_worker(
    items: list[tuple[int, str]],
) -> list[tuple[int, str, dict[str, list[int]]]]:
    """Picklable worker function for ProcessPoolExecutor batch tokenization."""
    results: list[tuple[int, str, dict[str, list[int]]]] = []
    for doc_id, message in items:
        norm = normalize_message(message)
        term_positions = tokenize_with_positions(norm)
        results.append((doc_id, norm, term_positions))
    return results

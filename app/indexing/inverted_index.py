"""From-scratch positional inverted index with compact memory layout and segment persistence."""

from __future__ import annotations

import heapq
import struct
import threading
import zlib
from array import array
from bisect import bisect_left
from collections.abc import Sequence

from app.indexing.tokenizer import tokenize, tokenize_with_positions

_SEGMENT_HEADER = struct.Struct("<I")  # term_count
_TERM_HEADER = struct.Struct("<HII")  # term_byte_len, doc_count, total_positions


class TermPosting:
    """Compact sorted posting list storing document IDs and token positions.

    Uses unsigned 32-bit arrays (`array('I')`) rather than per-posting Python
    dicts/lists to keep memory bounded under high document counts (e.g. 500k+ logs).
    """

    __slots__ = ("doc_ids", "pos_starts", "positions")

    def __init__(self) -> None:
        self.doc_ids: array[int] = array("I")
        self.pos_starts: array[int] = array("I", [0])
        self.positions: array[int] = array("I")

    @property
    def doc_freq(self) -> int:
        return len(self.doc_ids)

    def add(self, doc_id: int, pos_list: Sequence[int]) -> None:
        """Insert or replace positions for `doc_id` while keeping `doc_ids` sorted."""
        if not pos_list:
            return
        doc_ids = self.doc_ids
        pos_starts = self.pos_starts
        positions = self.positions

        # Fast path: monotonic append (standard during batch ingestion).
        if not doc_ids or doc_id > doc_ids[-1]:
            doc_ids.append(doc_id)
            positions.extend(pos_list)
            pos_starts.append(len(positions))
            return

        idx = bisect_left(doc_ids, doc_id)
        if idx < len(doc_ids) and doc_ids[idx] == doc_id:
            # Replace existing positions for this doc_id.
            old_start = pos_starts[idx]
            old_end = pos_starts[idx + 1]
            old_len = old_end - old_start
            new_len = len(pos_list)
            delta = new_len - old_len
            positions[old_start:old_end] = array("I", pos_list)
            if delta != 0:
                for k in range(idx + 1, len(pos_starts)):
                    pos_starts[k] += delta
            return

        # Out-of-order insert at `idx`.
        insert_pos = pos_starts[idx]
        new_len = len(pos_list)
        doc_ids.insert(idx, doc_id)
        positions[insert_pos:insert_pos] = array("I", pos_list)
        pos_starts.insert(idx + 1, insert_pos + new_len)
        for k in range(idx + 2, len(pos_starts)):
            pos_starts[k] += new_len

    def remove(self, doc_id: int) -> bool:
        """Remove `doc_id` from this posting list. Returns True if present."""
        doc_ids = self.doc_ids
        idx = bisect_left(doc_ids, doc_id)
        if idx >= len(doc_ids) or doc_ids[idx] != doc_id:
            return False

        pos_starts = self.pos_starts
        start = pos_starts[idx]
        end = pos_starts[idx + 1]
        delta = end - start

        del doc_ids[idx]
        del self.positions[start:end]
        del pos_starts[idx + 1]
        if delta != 0:
            for k in range(idx + 1, len(pos_starts)):
                pos_starts[k] -= delta
        return True

    def get_positions(self, doc_id: int) -> list[int]:
        """Return token positions of `doc_id` in this term's posting list."""
        idx = bisect_left(self.doc_ids, doc_id)
        if idx >= len(self.doc_ids) or self.doc_ids[idx] != doc_id:
            return []
        start = self.pos_starts[idx]
        end = self.pos_starts[idx + 1]
        return list(self.positions[start:end])

    def contains(self, doc_id: int) -> bool:
        idx = bisect_left(self.doc_ids, doc_id)
        return idx < len(self.doc_ids) and self.doc_ids[idx] == doc_id


def intersect_sorted_arrays(a: array[int], b: array[int]) -> array[int]:
    """Intersect two sorted unsigned-int arrays using galloping or two-pointer merge."""
    len_a = len(a)
    len_b = len(b)
    if len_a == 0 or len_b == 0:
        return array("I")

    if len_a > len_b:
        a, b = b, a
        len_a, len_b = len_b, len_a

    result = array("I")
    # Galloping binary search wins asymptotically when one posting list is much smaller.
    if len_b > 8 * len_a:
        lo = 0
        for target in a:
            idx = bisect_left(b, target, lo, len_b)
            if idx == len_b:
                break
            if b[idx] == target:
                result.append(target)
                lo = idx + 1
            else:
                lo = idx
        return result

    i = 0
    j = 0
    while i < len_a and j < len_b:
        va = a[i]
        vb = b[j]
        if va == vb:
            result.append(va)
            i += 1
            j += 1
        elif va < vb:
            i += 1
        else:
            j += 1
    return result


def union_sorted_arrays(arrays: Sequence[array[int]]) -> array[int]:
    """Compute the sorted deduplicated union of sorted unsigned-int arrays."""
    non_empty = [arr for arr in arrays if len(arr) > 0]
    if not non_empty:
        return array("I")
    if len(non_empty) == 1:
        return array("I", non_empty[0])

    result = array("I")
    last = -1
    for val in heapq.merge(*non_empty):
        if val != last:
            result.append(val)
            last = val
    return result


def difference_sorted_arrays(include_ids: array[int], exclude_ids: array[int]) -> array[int]:
    """Return elements in `include_ids` that are not present in `exclude_ids`."""
    if not include_ids or not exclude_ids:
        return array("I", include_ids)

    result = array("I")
    i = 0
    j = 0
    len_a = len(include_ids)
    len_b = len(exclude_ids)
    while i < len_a and j < len_b:
        va = include_ids[i]
        vb = exclude_ids[j]
        if va < vb:
            result.append(va)
            i += 1
        elif va == vb:
            i += 1
            j += 1
        else:
            j += 1
    while i < len_a:
        result.append(include_ids[i])
        i += 1
    return result


class InvertedIndex:
    """Thread-safe, positional inverted index implemented from scratch."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._postings: dict[str, TermPosting] = {}
        self._term_to_id: dict[str, int] = {}
        self._id_to_term: list[str] = []
        # Compact forward mapping: doc_id -> packed array('I') bytes of term_ids
        self._doc_terms: dict[int, bytes] = {}

    @property
    def document_count(self) -> int:
        with self._lock:
            return len(self._doc_terms)

    @property
    def term_count(self) -> int:
        with self._lock:
            return len(self._postings)

    @property
    def total_postings(self) -> int:
        with self._lock:
            return sum(tp.doc_freq for tp in self._postings.values())

    def clear(self) -> None:
        with self._lock:
            self._postings.clear()
            self._term_to_id.clear()
            self._id_to_term.clear()
            self._doc_terms.clear()

    def _intern_term(self, term: str) -> int:
        tid = self._term_to_id.get(term)
        if tid is None:
            tid = len(self._id_to_term)
            self._term_to_id[term] = tid
            self._id_to_term.append(term)
        return tid

    def _remove_doc_unlocked(self, doc_id: int) -> bool:
        packed_tids = self._doc_terms.pop(doc_id, None)
        if packed_tids is None:
            return False
        tids = array("I")
        tids.frombytes(packed_tids)
        for tid in tids:
            term = self._id_to_term[tid]
            tp = self._postings.get(term)
            if tp is not None:
                tp.remove(doc_id)
                if tp.doc_freq == 0:
                    del self._postings[term]
        return True

    def _add_tokenized_unlocked(self, doc_id: int, term_positions: dict[str, list[int]]) -> None:
        if doc_id in self._doc_terms:
            self._remove_doc_unlocked(doc_id)

        if not term_positions:
            self._doc_terms[doc_id] = b""
            return

        tids = array("I")
        for term, pos_list in term_positions.items():
            tp = self._postings.get(term)
            if tp is None:
                tp = TermPosting()
                self._postings[term] = tp
            tp.add(doc_id, pos_list)
            tids.append(self._intern_term(term))
        self._doc_terms[doc_id] = tids.tobytes()

    def add_document(self, doc_id: int, text: str) -> dict[str, list[int]]:
        """Tokenize and index `text` under `doc_id`. Updates cleanly if `doc_id` exists."""
        term_positions = tokenize_with_positions(text)
        with self._lock:
            self._add_tokenized_unlocked(doc_id, term_positions)
        return term_positions

    def update_document(self, doc_id: int, text: str) -> dict[str, list[int]]:
        """Update an existing document without leaving stale term postings."""
        return self.add_document(doc_id, text)

    def delete_document(self, doc_id: int) -> bool:
        """Delete `doc_id` from all posting lists and prune empty term entries."""
        with self._lock:
            return self._remove_doc_unlocked(doc_id)

    def add_tokenized_batch(self, batch: Sequence[tuple[int, dict[str, list[int]]]]) -> None:
        """Apply a batch of pre-tokenized `(doc_id, term_positions)` entries atomically."""
        with self._lock:
            for doc_id, term_positions in batch:
                self._add_tokenized_unlocked(doc_id, term_positions)

    def replace_tokenized(self, batch: Sequence[tuple[int, dict[str, list[int]]]]) -> None:
        """Build a fresh index from `batch` off-lock, then swap internals atomically."""
        staged = InvertedIndex()
        for doc_id, term_positions in batch:
            staged._add_tokenized_unlocked(doc_id, term_positions)
        with self._lock:
            self._postings = staged._postings
            self._term_to_id = staged._term_to_id
            self._id_to_term = staged._id_to_term
            self._doc_terms = staged._doc_terms

    def has_document(self, doc_id: int) -> bool:
        with self._lock:
            return doc_id in self._doc_terms

    def all_doc_ids(self) -> array[int]:
        with self._lock:
            return array("I", sorted(self._doc_terms.keys()))

    def get_doc_ids(self, term: str) -> list[int]:
        """Return matching document IDs for a single normalized/raw term."""
        tokens = tokenize(term)
        if not tokens:
            return []
        key = tokens[0]
        with self._lock:
            tp = self._postings.get(key)
            return list(tp.doc_ids) if tp is not None else []

    def get_postings_map(self) -> dict[str, list[int]]:
        """Return a logical `{term: [doc_ids...]}` snapshot (sorted)."""
        with self._lock:
            return {term: list(tp.doc_ids) for term, tp in sorted(self._postings.items())}

    def get_positional_map(self) -> dict[str, dict[int, list[int]]]:
        """Return a full `{term: {doc_id: [positions...]}}` snapshot."""
        with self._lock:
            result: dict[str, dict[int, list[int]]] = {}
            for term, tp in sorted(self._postings.items()):
                doc_map: dict[int, list[int]] = {}
                for i, doc_id in enumerate(tp.doc_ids):
                    start = tp.pos_starts[i]
                    end = tp.pos_starts[i + 1]
                    doc_map[doc_id] = list(tp.positions[start:end])
                result[term] = doc_map
            return result

    def search_term(self, term: str) -> array[int]:
        """Return sorted `array('I')` of doc_ids containing `term`."""
        tokens = tokenize(term)
        if not tokens:
            return array("I")
        if len(tokens) > 1:
            return self.search_and(tokens)
        with self._lock:
            tp = self._postings.get(tokens[0])
            return array("I", tp.doc_ids) if tp is not None else array("I")

    def search_and(self, terms: Sequence[str]) -> array[int]:
        """Return sorted `array('I')` of doc_ids containing ALL normalized terms."""
        norm_terms: list[str] = []
        seen: set[str] = set()
        for raw in terms:
            for tok in tokenize(raw):
                if tok not in seen:
                    seen.add(tok)
                    norm_terms.append(tok)

        if not norm_terms:
            return array("I")

        with self._lock:
            postings: list[TermPosting] = []
            for term in norm_terms:
                tp = self._postings.get(term)
                if tp is None or tp.doc_freq == 0:
                    return array("I")
                postings.append(tp)

            # Process rarest posting list first to minimize intersection work.
            postings.sort(key=lambda p: p.doc_freq)
            current = array("I", postings[0].doc_ids)
            for tp in postings[1:]:
                current = intersect_sorted_arrays(current, tp.doc_ids)
                if not current:
                    return current
            return current

    def search_or(self, terms: Sequence[str]) -> array[int]:
        """Return sorted `array('I')` of doc_ids containing ANY normalized term."""
        norm_terms: list[str] = []
        seen: set[str] = set()
        for raw in terms:
            for tok in tokenize(raw):
                if tok not in seen:
                    seen.add(tok)
                    norm_terms.append(tok)

        if not norm_terms:
            return array("I")

        with self._lock:
            arrays = [
                self._postings[t].doc_ids
                for t in norm_terms
                if t in self._postings and self._postings[t].doc_freq > 0
            ]
            return union_sorted_arrays(arrays)

    def search_phrase(self, phrase_or_terms: str | Sequence[str]) -> array[int]:
        """Return sorted `array('I')` of doc_ids matching the exact sequential word phrase."""
        if isinstance(phrase_or_terms, str):
            tokens = tokenize(phrase_or_terms)
        else:
            tokens = []
            for item in phrase_or_terms:
                tokens.extend(tokenize(item))

        if not tokens:
            return array("I")
        if len(tokens) == 1:
            return self.search_term(tokens[0])

        with self._lock:
            postings: list[TermPosting] = []
            unique_postings: list[TermPosting] = []
            seen_terms: set[str] = set()
            for tok in tokens:
                tp = self._postings.get(tok)
                if tp is None or tp.doc_freq == 0:
                    return array("I")
                postings.append(tp)
                if tok not in seen_terms:
                    seen_terms.add(tok)
                    unique_postings.append(tp)

            unique_postings.sort(key=lambda p: p.doc_freq)
            candidates = array("I", unique_postings[0].doc_ids)
            for tp in unique_postings[1:]:
                candidates = intersect_sorted_arrays(candidates, tp.doc_ids)
                if not candidates:
                    return candidates

            matches = array("I")
            first_tp = postings[0]
            rest_tps = postings[1:]
            for doc_id in candidates:
                pos0 = first_tp.get_positions(doc_id)
                if not pos0:
                    continue
                rest_pos_sets = [set(tp.get_positions(doc_id)) for tp in rest_tps]
                for p in pos0:
                    matched = True
                    for offset, pos_set in enumerate(rest_pos_sets, start=1):
                        if (p + offset) not in pos_set:
                            matched = False
                            break
                    if matched:
                        matches.append(doc_id)
                        break
            return matches

    @staticmethod
    def serialize_segment(batch: Sequence[tuple[int, dict[str, list[int]]]]) -> bytes:
        """Encode a tokenized batch into a compact compressed binary segment for SQLite."""
        term_entries: dict[str, tuple[array[int], array[int], array[int]]] = {}
        # Ensure doc_ids per term are sorted inside the segment.
        for doc_id, term_positions in sorted(batch, key=lambda item: item[0]):
            for term, pos_list in term_positions.items():
                if not pos_list:
                    continue
                entry = term_entries.get(term)
                if entry is None:
                    docs = array("I", [doc_id])
                    starts = array("I", [0, len(pos_list)])
                    pos = array("I", pos_list)
                    term_entries[term] = (docs, starts, pos)
                else:
                    docs, starts, pos = entry
                    docs.append(doc_id)
                    pos.extend(pos_list)
                    starts.append(len(pos))

        chunks: list[bytes] = [_SEGMENT_HEADER.pack(len(term_entries))]
        for term, (docs, starts, pos) in term_entries.items():
            term_bytes = term.encode("utf-8")
            chunks.append(_TERM_HEADER.pack(len(term_bytes), len(docs), len(pos)))
            chunks.append(term_bytes)
            chunks.append(docs.tobytes())
            chunks.append(starts.tobytes())
            chunks.append(pos.tobytes())
        return zlib.compress(b"".join(chunks), level=1)

    def load_segments(
        self,
        segments: Sequence[tuple[int, bytes]],
        tombstones: dict[int, int] | None = None,
    ) -> int:
        """Hydrate the index from persisted binary segments without re-tokenizing logs.

        `tombstones` maps `doc_id -> min_valid_seg_id`. Any doc appearance in a
        segment with `seg_id < min_valid_seg_id` is skipped (handles deletes/updates).
        Returns total unique documents loaded.
        """
        tomb = tombstones or {}
        loaded_docs: set[int] = set()
        with self._lock:
            self.clear()
            for seg_id, compressed in segments:
                raw = memoryview(zlib.decompress(compressed))
                offset = 0
                (term_count,) = _SEGMENT_HEADER.unpack_from(raw, offset)
                offset += _SEGMENT_HEADER.size

                for _ in range(term_count):
                    term_len, doc_count, total_pos = _TERM_HEADER.unpack_from(raw, offset)
                    offset += _TERM_HEADER.size

                    term = bytes(raw[offset : offset + term_len]).decode("utf-8")
                    offset += term_len

                    docs_bytes_len = doc_count * 4
                    starts_bytes_len = (doc_count + 1) * 4
                    pos_bytes_len = total_pos * 4

                    docs = array("I")
                    docs.frombytes(raw[offset : offset + docs_bytes_len])
                    offset += docs_bytes_len

                    starts = array("I")
                    starts.frombytes(raw[offset : offset + starts_bytes_len])
                    offset += starts_bytes_len

                    pos = array("I")
                    pos.frombytes(raw[offset : offset + pos_bytes_len])
                    offset += pos_bytes_len

                    tp = self._postings.get(term)
                    if tp is None:
                        tp = TermPosting()
                        self._postings[term] = tp
                    tid = self._intern_term(term)

                    for i, doc_id in enumerate(docs):
                        if tomb and seg_id < tomb.get(doc_id, 0):
                            continue
                        loaded_docs.add(doc_id)
                        p_slice = pos[starts[i] : starts[i + 1]]
                        tp.add(doc_id, p_slice)
                        prev = self._doc_terms.get(doc_id)
                        if prev is None:
                            self._doc_terms[doc_id] = array("I", [tid]).tobytes()
                        else:
                            arr = array("I")
                            arr.frombytes(prev)
                            arr.append(tid)
                            self._doc_terms[doc_id] = arr.tobytes()

                # Also ensure empty-token indexed docs aren't missing if needed.
            # Prune any term whose postings were all tombstoned.
            empty_terms = [t for t, tp in self._postings.items() if tp.doc_freq == 0]
            for t in empty_terms:
                del self._postings[t]

        return len(loaded_docs)

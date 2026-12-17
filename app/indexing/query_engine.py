"""Boolean and exact-phrase query parser and evaluator over InvertedIndex."""

from __future__ import annotations

from array import array
from dataclasses import dataclass
from typing import Literal

from app.indexing.inverted_index import (
    InvertedIndex,
    difference_sorted_arrays,
    intersect_sorted_arrays,
    union_sorted_arrays,
)
from app.indexing.tokenizer import tokenize


class QuerySyntaxError(ValueError):
    """Raised when a search query has invalid boolean syntax."""


@dataclass(frozen=True, slots=True)
class _LexToken:
    kind: Literal["TERM", "PHRASE", "AND", "OR", "NOT", "LPAREN", "RPAREN"]
    value: str


class _Node:
    __slots__ = ()


@dataclass(frozen=True, slots=True)
class _TermNode(_Node):
    term: str


@dataclass(frozen=True, slots=True)
class _PhraseNode(_Node):
    terms: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _NotNode(_Node):
    child: _Node


@dataclass(frozen=True, slots=True)
class _BinaryNode(_Node):
    op: Literal["AND", "OR"]
    left: _Node
    right: _Node


def _lex_query(query: str) -> list[_LexToken]:
    tokens: list[_LexToken] = []
    i = 0
    n = len(query)

    while i < n:
        ch = query[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "(":
            tokens.append(_LexToken("LPAREN", "("))
            i += 1
            continue
        if ch == ")":
            tokens.append(_LexToken("RPAREN", ")"))
            i += 1
            continue
        if ch == '"':
            i += 1
            start = i
            while i < n and query[i] != '"':
                i += 1
            phrase_text = query[start:i]
            if i < n and query[i] == '"':
                i += 1
            if phrase_text.strip():
                tokens.append(_LexToken("PHRASE", phrase_text))
            continue

        start = i
        while i < n and not query[i].isspace() and query[i] not in '()"':
            i += 1
        word = query[start:i]
        if word in {"AND", "OR", "NOT"}:
            tokens.append(_LexToken(word, word))  # type: ignore[arg-type]
        else:
            for sub in tokenize(word):
                tokens.append(_LexToken("TERM", sub))
    return tokens


class _QueryParser:
    def __init__(self, tokens: list[_LexToken], default_op: Literal["AND", "OR"]) -> None:
        self.tokens = tokens
        self.pos = 0
        self.default_op = default_op

    def peek(self) -> _LexToken | None:
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def advance(self) -> _LexToken:
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def parse(self) -> _Node | None:
        if not self.tokens:
            return None
        node = self._parse_or()
        unexpected = self.peek()
        if unexpected is not None:
            raise QuerySyntaxError(f"Unexpected token {unexpected.value!r} in query")
        return node

    def _parse_or(self) -> _Node:
        left = self._parse_and()
        while (tok := self.peek()) is not None and tok.kind == "OR":
            self.advance()
            right = self._parse_and()
            left = _BinaryNode("OR", left, right)
        return left

    def _parse_and(self) -> _Node:
        left = self._parse_not()
        while (tok := self.peek()) is not None:
            if tok.kind == "AND":
                self.advance()
                right = self._parse_not()
                left = _BinaryNode("AND", left, right)
            elif tok.kind in {"TERM", "PHRASE", "NOT", "LPAREN"}:
                # Implicit juxtaposition uses the caller's default operator (AND or OR).
                if self.default_op == "OR":
                    break
                right = self._parse_not()
                left = _BinaryNode("AND", left, right)
            else:
                break
        # When default_op is OR, handle implicit OR chaining at the OR level?
        # Easier: check below in _parse_implicit_or or handle default_op right here.
        return left

    def _parse_not(self) -> _Node:
        tok = self.peek()
        if tok is not None and tok.kind == "NOT":
            self.advance()
            return _NotNode(self._parse_not())
        return self._parse_primary()

    def _parse_primary(self) -> _Node:
        tok = self.peek()
        if tok is None:
            raise QuerySyntaxError("Unexpected end of search query")
        if tok.kind == "TERM":
            self.advance()
            return _TermNode(tok.value)
        if tok.kind == "PHRASE":
            self.advance()
            terms = tuple(tokenize(tok.value))
            if not terms:
                raise QuerySyntaxError("Empty quoted phrase")
            return _PhraseNode(terms)
        if tok.kind == "LPAREN":
            self.advance()
            if (nxt := self.peek()) is not None and nxt.kind == "RPAREN":
                raise QuerySyntaxError("Empty parentheses '()' in query")
            inner = self._parse_or()
            closing = self.peek()
            if closing is None or closing.kind != "RPAREN":
                raise QuerySyntaxError("Unclosed '(' in search query")
            self.advance()
            return inner
        raise QuerySyntaxError(f"Unexpected operator {tok.value!r} in search query")


class _OrDefaultParser(_QueryParser):
    """Variant where implicit adjacent terms combine with OR instead of AND."""

    def _parse_or(self) -> _Node:
        left = self._parse_and()
        while (tok := self.peek()) is not None:
            if tok.kind == "OR":
                self.advance()
                right = self._parse_and()
                left = _BinaryNode("OR", left, right)
            elif tok.kind in {"TERM", "PHRASE", "NOT", "LPAREN"}:
                right = self._parse_and()
                left = _BinaryNode("OR", left, right)
            else:
                break
        return left

    def _parse_and(self) -> _Node:
        left = self._parse_not()
        while (tok := self.peek()) is not None and tok.kind == "AND":
            self.advance()
            right = self._parse_not()
            left = _BinaryNode("AND", left, right)
        return left


class QueryEngine:
    """Evaluates keyword, boolean (AND/OR/NOT), and exact-phrase queries."""

    def __init__(self, index: InvertedIndex) -> None:
        self.index = index

    def execute(
        self,
        q: str | None = None,
        phrase: str | None = None,
        operator: Literal["AND", "OR"] = "AND",
    ) -> array[int] | None:
        """Evaluate text query against the inverted index.

        Returns:
            Sorted `array('I')` of matching document IDs, or `None` if neither
            `q` nor `phrase` contained any query terms (meaning "no text filter").
        """
        q_node: _Node | None = None
        if q is not None and q.strip():
            lexed = _lex_query(q)
            if not lexed:
                # Punctuation-only query (e.g. "???") produces no searchable terms -> 0 matches.
                return array("I")
            parser = (
                _OrDefaultParser(lexed, "OR") if operator == "OR" else _QueryParser(lexed, "AND")
            )
            q_node = parser.parse()

        phrase_node: _PhraseNode | None = None
        if phrase is not None and phrase.strip():
            p_terms = tuple(tokenize(phrase))
            if not p_terms:
                return array("I")
            phrase_node = _PhraseNode(p_terms)

        if q_node is None and phrase_node is None:
            if q is not None or phrase is not None:
                # Explicit empty string `q=""` or `phrase=""` -> 0 matches.
                return array("I")
            return None

        combined: _Node
        if q_node is not None and phrase_node is not None:
            combined = _BinaryNode("AND", q_node, phrase_node)
        elif q_node is not None:
            combined = q_node
        else:
            combined = phrase_node  # type: ignore[assignment]

        return self._eval_node(combined)

    def _eval_node(self, node: _Node) -> array[int]:
        if isinstance(node, _TermNode):
            return self.index.search_term(node.term)
        if isinstance(node, _PhraseNode):
            return self.index.search_phrase(node.terms)
        if isinstance(node, _NotNode):
            # Optimization: avoid allocating all_doc_ids unless NOT is top-level.
            excluded = self._eval_node(node.child)
            return difference_sorted_arrays(self.index.all_doc_ids(), excluded)
        if isinstance(node, _BinaryNode):
            if node.op == "AND":
                # Fast-path: `A AND NOT B` avoids computing `all_doc_ids()`.
                if isinstance(node.right, _NotNode) and not isinstance(node.left, _NotNode):
                    left_ids = self._eval_node(node.left)
                    if not left_ids:
                        return left_ids
                    right_excl = self._eval_node(node.right.child)
                    return difference_sorted_arrays(left_ids, right_excl)
                if isinstance(node.left, _NotNode) and not isinstance(node.right, _NotNode):
                    right_ids = self._eval_node(node.right)
                    if not right_ids:
                        return right_ids
                    left_excl = self._eval_node(node.left.child)
                    return difference_sorted_arrays(right_ids, left_excl)

                # Flatten flat AND of pure terms to leverage rarest-first posting intersection.
                flat_terms = self._collect_flat_terms(node, "AND")
                if flat_terms is not None:
                    return self.index.search_and(flat_terms)

                left_ids = self._eval_node(node.left)
                if not left_ids:
                    return left_ids
                right_ids = self._eval_node(node.right)
                return intersect_sorted_arrays(left_ids, right_ids)

            flat_terms = self._collect_flat_terms(node, "OR")
            if flat_terms is not None:
                return self.index.search_or(flat_terms)
            return union_sorted_arrays([self._eval_node(node.left), self._eval_node(node.right)])

        return array("I")

    def _collect_flat_terms(self, node: _BinaryNode, op: Literal["AND", "OR"]) -> list[str] | None:
        terms: list[str] = []
        stack: list[_Node] = [node]
        while stack:
            curr = stack.pop()
            if isinstance(curr, _TermNode):
                terms.append(curr.term)
            elif isinstance(curr, _BinaryNode) and curr.op == op:
                stack.append(curr.right)
                stack.append(curr.left)
            else:
                return None
        return terms

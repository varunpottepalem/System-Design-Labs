"""Inverted Index with Okapi BM25 ranking vs. naive linear scan."""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict

TOKEN_RE = re.compile(r"[a-z0-9]+")


def tokenize(text: str) -> list[str]:
    return TOKEN_RE.findall(text.lower())


class InvertedIndex:
    def __init__(self, k1: float = 1.5, b: float = 0.75) -> None:
        self.k1 = k1
        self.b = b
        self.docs: dict[int, str] = {}
        self.doc_len: dict[int, int] = {}
        self.postings: dict[str, dict[int, int]] = defaultdict(dict)
        self._total_len = 0

    def add_document(self, doc_id: int, text: str) -> None:
        tokens = tokenize(text)
        self.docs[doc_id] = text
        self.doc_len[doc_id] = len(tokens)
        self._total_len += len(tokens)
        for term, tf in Counter(tokens).items():
            self.postings[term][doc_id] = tf

    def search_bm25(self, query: str, limit: int = 5) -> list[tuple[int, float, str]]:
        n = len(self.docs)
        if n == 0:
            return []
        avgdl = self._total_len / n
        scores: dict[int, float] = defaultdict(float)

        for term in tokenize(query):
            doc_tfs = self.postings.get(term)
            if not doc_tfs:
                continue
            df = len(doc_tfs)
            idf = math.log(1.0 + (n - df + 0.5) / (df + 0.5))
            for doc_id, tf in doc_tfs.items():
                dl = self.doc_len[doc_id]
                denom = tf + self.k1 * (1.0 - self.b + self.b * (dl / avgdl))
                scores[doc_id] += idf * (tf * (self.k1 + 1.0)) / denom

        ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]
        return [(doc_id, round(score, 3), self.docs[doc_id]) for doc_id, score in ranked]

    def naive_scan(self, query: str, limit: int = 5) -> list[int]:
        q_terms = set(tokenize(query))
        hits = []
        for doc_id, text in self.docs.items():
            t_set = set(tokenize(text))
            if q_terms.issubset(t_set):
                hits.append(doc_id)
        return hits[:limit]

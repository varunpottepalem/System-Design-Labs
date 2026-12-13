"""Precomputed Top-K Typeahead Trie vs. DFS subtree traversal."""

from __future__ import annotations


class TrieNode:
    __slots__ = ("children", "term_freq", "top_k")

    def __init__(self) -> None:
        self.children: dict[str, TrieNode] = {}
        self.term_freq: tuple[str, int] | None = None
        self.top_k: list[tuple[int, str]] = []


class TypeaheadTrie:
    def __init__(self, k: int = 5) -> None:
        self.k = k
        self.root = TrieNode()

    def insert(self, term: str, freq: int) -> None:
        node = self.root
        path: list[TrieNode] = [node]
        for ch in term.lower():
            if ch not in node.children:
                node.children[ch] = TrieNode()
            node = node.children[ch]
            path.append(node)
        node.term_freq = (term, freq)

        for n in path:
            updated = [item for item in n.top_k if item[1] != term]
            updated.append((freq, term))
            updated.sort(key=lambda x: (-x[0], x[1]))
            n.top_k = updated[: self.k]

    def autocomplete_fast(self, prefix: str) -> list[tuple[str, int]]:
        node = self.root
        for ch in prefix.lower():
            node = node.children.get(ch)
            if node is None:
                return []
        return [(term, freq) for freq, term in node.top_k]

    def autocomplete_dfs(self, prefix: str) -> list[tuple[str, int]]:
        node = self.root
        for ch in prefix.lower():
            node = node.children.get(ch)
            if node is None:
                return []
        collected: list[tuple[int, str]] = []

        def dfs(curr: TrieNode) -> None:
            if curr.term_freq is not None:
                collected.append((curr.term_freq[1], curr.term_freq[0]))
            for child in curr.children.values():
                dfs(child)

        dfs(node)
        collected.sort(key=lambda x: (-x[0], x[1]))
        return [(term, freq) for freq, term in collected[: self.k]]

"""Query deduplication, prioritization, and per-organization limit optimization."""

from __future__ import annotations

from packages.agents.stage_2_enrichment.schemas import (
    QUERY_CATEGORIES,
    GeneratedSearXNGQuery,
)

_CATEGORY_ORDER: dict[str, int] = {cat: idx for idx, cat in enumerate(QUERY_CATEGORIES)}


def _normalize_query_key(text: str) -> str:
    return " ".join(text.strip().lower().split())


class QueryPrioritizationService:
    """Deduplicates, orders by strategic priority, and applies configurable query limits."""

    def __init__(self, *, max_queries_per_org: int = 20) -> None:
        self._max_queries_per_org = max(1, int(max_queries_per_org))

    def optimize(
        self,
        queries: list[GeneratedSearXNGQuery],
        *,
        max_queries: int | None = None,
    ) -> list[GeneratedSearXNGQuery]:
        """Deduplicate queries and return top-N ordered by priority and category diversity."""
        limit = max(1, int(max_queries)) if max_queries is not None else self._max_queries_per_org

        best_by_text: dict[str, GeneratedSearXNGQuery] = {}
        for q in queries:
            norm = _normalize_query_key(q.query_text)
            if not norm:
                continue
            existing = best_by_text.get(norm)
            if existing is None or q.priority < existing.priority:
                best_by_text[norm] = q

        ordered = sorted(
            best_by_text.values(),
            key=lambda q: (
                q.priority,
                _CATEGORY_ORDER.get(q.query_category, 99),
                0 if q.query_text.startswith("site:") else 1,
                q.language,
                q.query_text,
            ),
        )
        return ordered[:limit]

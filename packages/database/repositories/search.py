"""Read-only access to the tenant-scoped, published search projection."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from packages.core.config import SearchPolicy
from packages.core.exceptions import SearchUnavailableError
from packages.database.transactions import transaction

PROJECTION = "search_dataextraction.company_search_projection"
_PUBLISHED = """EXISTS (SELECT 1 FROM master_dataextraction.publication_versions AS pv
    WHERE pv.publication_version = company_search_projection.publication_version
      AND pv.status = 'published')"""


@dataclass(frozen=True, slots=True)
class SearchFilters:
    q: str | None = None
    ein: str | None = None
    domain: str | None = None
    state: str | None = None
    intent_strength: str | None = None
    tech_category: str | None = None
    primary_crm: str | None = None
    primary_cloud: str | None = None
    limit: int = 50
    offset: int = 0


def _like_literal(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class SearchRepository:
    """An injected connection provider; every query includes an explicit tenant fence."""
    def __init__(self, acquire, release, policy: SearchPolicy):
        self.acquire = acquire
        self.release = release
        self.policy = policy

    def _scope(self, cur, tenant_id: str) -> None:
        if not isinstance(tenant_id, str) or not tenant_id.strip():
            raise ValueError("A tenant scope is required")
        cur.execute("SELECT set_config('app.tenant_id', %s, true), set_config('statement_timeout', %s, true)",
                    (tenant_id, str(self.policy.statement_timeout_ms)))

    def search(self, tenant_id: str, filters: SearchFilters) -> list[dict[str, Any]]:
        if not 1 <= filters.limit <= 200 or not 0 <= filters.offset <= self.policy.max_offset:
            raise ValueError("Search pagination exceeds configured bounds")
        conditions = ["tenant_id = %s", "canonical_entity_id IS NOT NULL", "publication_version <> 'v0'", _PUBLISHED]
        params: list[Any] = [tenant_id]
        rank = "overall_quality DESC NULLS LAST"
        if filters.q and filters.q.strip():
            term = filters.q.strip()
            conditions.append("(search_vector @@ websearch_to_tsquery('simple', %s) OR name %% %s OR normalized_name ILIKE %s OR domain ILIKE %s OR name ILIKE %s)")
            params.extend([term, term, *([f"%{_like_literal(term)}%"] * 3)])
            rank = "ts_rank_cd(search_vector, websearch_to_tsquery('simple', %s)) DESC, " + rank
        if filters.ein:
            conditions.append("ein IN (%s, %s)")
            params.extend([filters.ein.strip(), filters.ein.strip().replace("-", "")])
        for value, expression, normalizer in (
            (filters.domain, "domain = %s", str.lower),
            (filters.state, "state_code = %s", str.upper),
            (filters.intent_strength, "intent_strength = %s", str.upper),
            (filters.tech_category, "%s = ANY(tech_categories)", lambda x: x),
        ):
            if value:
                conditions.append(expression)
                params.append(normalizer(value.strip()))
        for value, field in ((filters.primary_crm, "primary_crm"), (filters.primary_cloud, "primary_cloud")):
            if value:
                conditions.append(f"{field} ILIKE %s")
                params.append(f"%{_like_literal(value.strip())}%")
        if filters.q and filters.q.strip():
            params.append(filters.q.strip())
        params.extend((filters.limit, filters.offset))
        sql = f"""
            SELECT canonical_entity_id, name, normalized_name, domain, ein, state_code, city,
                   COALESCE(industry, canonical_categories[1]), intent_score, intent_strength,
                   intent_topics, tech_categories, primary_crm, primary_cloud,
                   recent_hiring_velocity, company_scoops
            FROM {PROJECTION}
            WHERE {' AND '.join(conditions)}
            ORDER BY {rank}, canonical_entity_id
            LIMIT %s OFFSET %s
        """
        with transaction(self.acquire, self.release, read_only=True) as conn:
            with conn.cursor() as cur:
                self._scope(cur, tenant_id)
                cur.execute(sql, tuple(params))
                rows = cur.fetchall()
        keys = ("id", "company_name", "normalized_name", "domain", "ein", "state", "city", "industry",
                "intent_score", "intent_strength", "intent_topics", "tech_categories", "primary_crm",
                "primary_cloud", "recent_hiring_velocity", "company_scoops")
        return [dict(zip(keys, row, strict=True)) for row in rows]

    def autocomplete(self, tenant_id: str, prefix: str, limit: int) -> list[dict[str, str | None]]:
        if not 1 <= limit <= 25:
            raise ValueError("Autocomplete limit exceeds bounds")
        with transaction(self.acquire, self.release, read_only=True) as conn:
            with conn.cursor() as cur:
                self._scope(cur, tenant_id)
                cur.execute(f"""
                    SELECT name, domain FROM {PROJECTION}
                    WHERE tenant_id = %s AND canonical_entity_id IS NOT NULL AND publication_version <> 'v0'
                      AND {_PUBLISHED}
                      AND (name ILIKE %s OR domain ILIKE %s)
                    ORDER BY name, canonical_entity_id LIMIT %s
                """, (tenant_id, f"{_like_literal(prefix)}%", f"{_like_literal(prefix)}%", limit))
                return [{"name": name, "domain": domain} for name, domain in cur.fetchall()]

    def health(self, tenant_id: str) -> int:
        with transaction(self.acquire, self.release, read_only=True) as conn:
            with conn.cursor() as cur:
                self._scope(cur, tenant_id)
                cur.execute(f"""SELECT normalized_name, ein, industry, intent_score, intent_strength,
                               intent_topics, tech_categories, primary_crm, primary_cloud,
                               recent_hiring_velocity, company_scoops FROM {PROJECTION} LIMIT 0""")
                cur.execute(f"""SELECT COUNT(*) FROM {PROJECTION}
                             WHERE tenant_id = %s AND canonical_entity_id IS NOT NULL AND publication_version <> 'v0'
                               AND {_PUBLISHED}""",
                            (tenant_id,))
                return int(cur.fetchone()[0])

"""Ollama-backed Live Query parser & grounded AI Chat synthesis over PostgreSQL projections."""

from __future__ import annotations

import json
import re
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from packages.agents.stage_7_serving.search_service import (
    CompanySearchParams,
    PostgresSearchService,
)
from packages.integrations.llm import OllamaClient


class LiveQueryStructuredPlan(BaseModel):
    """Pydantic schema used by Ollama or deterministic fallback to translate NL -> DB query."""

    search_text: str | None = Field(default=None, description="Core company, topic, or industry keywords")
    country_code: str | None = Field(default=None, description="US or MX if specified")
    state_code: str | None = Field(default=None, description="2 or 3 letter US/MX state code if specified")
    city: str | None = None
    min_quality_score: float = Field(default=0.0, ge=0.0, le=1.0)
    limit: int = Field(default=10, ge=1, le=50)
    include_contacts: bool = True


class AIChatSynthesisPayload(BaseModel):
    """Structured narrative synthesis grounded strictly in retrieved search rows."""

    answer: str
    cited_canonical_org_ids: list[str] = Field(default_factory=list)


_STATE_HINTS: dict[str, tuple[str, str]] = {
    "texas": ("US", "TX"),
    "austin": ("US", "TX"),
    "california": ("US", "CA"),
    "san francisco": ("US", "CA"),
    "new york": ("US", "NY"),
    "cdmx": ("MX", "CMX"),
    "ciudad de mexico": ("MX", "CMX"),
    "mexico city": ("MX", "CMX"),
    "jalisco": ("MX", "JAL"),
    "nuevo leon": ("MX", "NLE"),
}

_STOPWORDS: frozenset[str] = frozenset(
    {
        "find",
        "show",
        "list",
        "companies",
        "company",
        "businesses",
        "business",
        "in",
        "from",
        "with",
        "and",
        "or",
        "the",
        "me",
        "for",
        "high",
        "quality",
        "verified",
        "contacts",
        "top",
        "all",
    }
)


def _deterministic_query_plan(prompt: str, limit: int = 10) -> LiveQueryStructuredPlan:
    lower = prompt.lower()
    country: str | None = None
    state: str | None = None
    if re.search(r"\b(mexico|mx)\b", lower):
        country = "MX"
    elif re.search(r"\b(united states|usa|us)\b", lower):
        country = "US"

    for phrase, (c_code, s_code) in _STATE_HINTS.items():
        if phrase in lower:
            country = country or c_code
            state = s_code
            break

    tokens = [
        tok
        for tok in re.findall(r"[a-z0-9]+", lower)
        if tok not in _STOPWORDS and tok not in _STATE_HINTS and tok not in {"us", "usa", "mx", "mexico"}
    ]
    search_text = " ".join(tokens[:5]) if tokens else None
    min_q = 0.7 if ("high quality" in lower or "trusted" in lower) else 0.0
    return LiveQueryStructuredPlan(
        search_text=search_text,
        country_code=country,
        state_code=state,
        min_quality_score=min_q,
        limit=min(max(limit, 1), 50),
    )


class AIChatAndLiveQueryService:
    """Executes grounded Live Query & AI Chat against Stage 7 PostgreSQL search projections."""

    def __init__(
        self,
        *,
        search_service: PostgresSearchService | None = None,
        ollama_client: OllamaClient | None = None,
    ) -> None:
        self._search = search_service or PostgresSearchService()
        self._ollama = ollama_client

    async def _build_plan(self, question: str, *, limit: int = 10) -> tuple[LiveQueryStructuredPlan, bool]:
        if self._ollama is not None and self._ollama.enabled:
            try:
                plan, _meta = await self._ollama.generate_structured(
                    system_prompt=(
                        "Translate a B2B user query into search parameters for a US/Mexico company "
                        "database. Do not invent filter values not implied by the user prompt."
                    ),
                    user_prompt=question,
                    response_model=LiveQueryStructuredPlan,
                )
                return plan, True
            except Exception:
                pass
        return _deterministic_query_plan(question, limit=limit), False

    async def execute_live_query(
        self,
        session: Session,
        *,
        question: str,
        tenant_id: str,
        limit: int = 10,
    ) -> dict[str, Any]:
        """Translate NL question -> PostgreSQL FTS/trgm Live Query -> structured results."""
        plan, llm_used = await self._build_plan(question, limit=limit)
        page = self._search.search_companies(
            session,
            CompanySearchParams(
                query=plan.search_text,
                fuzzy=True,
                country_code=plan.country_code,
                state_code=plan.state_code,
                city=plan.city,
                min_quality_score=plan.min_quality_score,
                limit=min(plan.limit, limit),
                offset=0,
            ),
            tenant_id=tenant_id,
        )
        return {
            "question": question,
            "llm_planned": llm_used,
            "query_plan": plan.model_dump(),
            "total": page["total"],
            "search_backend": page["search_backend"],
            "items": page["items"],
        }

    async def chat(
        self,
        session: Session,
        *,
        question: str,
        tenant_id: str,
        limit: int = 8,
    ) -> dict[str, Any]:
        """Answer user question grounded strictly in live PostgreSQL projection rows."""
        live = await self.execute_live_query(
            session,
            question=question,
            tenant_id=tenant_id,
            limit=limit,
        )
        items: list[dict[str, Any]] = list(live["items"])
        valid_ids = {str(item["canonical_org_id"]) for item in items}

        answer_text = ""
        cited_ids: list[str] = []
        llm_synthesized = False

        if items and self._ollama is not None and self._ollama.enabled:
            try:
                synthesis, _meta = await self._ollama.generate_structured(
                    system_prompt=(
                        "You are an enterprise B2B intelligence assistant. Answer ONLY using the "
                        "provided database records. Cite only canonical_org_id values that appear "
                        "verbatim in the provided JSON context. Never invent companies or contacts."
                    ),
                    user_prompt=json.dumps({"question": question, "records": items}, default=str),
                    response_model=AIChatSynthesisPayload,
                )
                filtered_cites = [cid for cid in synthesis.cited_canonical_org_ids if cid in valid_ids]
                answer_text = synthesis.answer
                cited_ids = filtered_cites or [str(i["canonical_org_id"]) for i in items[:5]]
                llm_synthesized = True
            except Exception:
                answer_text = ""

        if not answer_text:
            if not items:
                answer_text = (
                    "No matching published companies were found in the tenant-visible master "
                    "search projection for your query criteria."
                )
                cited_ids = []
            else:
                lines = [
                    f"Found {live['total']} verified B2B companies (showing top {len(items)}):"
                ]
                for row in items:
                    loc = ", ".join(
                        part for part in (row.get("city"), row.get("state_code"), row.get("country_code")) if part
                    )
                    lines.append(
                        f"- {row['canonical_name']} [{row['canonical_org_id']}] "
                        f"({loc or 'N/A'}, domain={row.get('primary_domain') or 'N/A'}, "
                        f"quality={row['quality_score']:.2f}, contacts={row['approved_contacts_count']})"
                    )
                answer_text = "\n".join(lines)
                cited_ids = [str(i["canonical_org_id"]) for i in items]

        return {
            "question": question,
            "answer": answer_text,
            "cited_canonical_org_ids": cited_ids,
            "llm_used": bool(live["llm_planned"] or llm_synthesized),
            "query_plan": live["query_plan"],
            "total_matches": live["total"],
            "records": items,
        }

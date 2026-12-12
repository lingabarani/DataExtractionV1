"""AI-assisted structured company intelligence extractor using local Ollama & HTML cues."""

from __future__ import annotations

import json
from typing import Any

from packages.agents.stage_2_enrichment.confidence import score_enriched_profile
from packages.agents.stage_2_enrichment.html_extractor import (
    extract_business_contacts_from_html,
    extract_leadership_cues_from_html,
    extract_technology_stack,
)
from packages.agents.stage_2_enrichment.schemas import (
    BusinessContactCue,
    CrawledPageArtifact,
    ExtractedCompanyProfile,
    LeadershipCue,
    LLMCompanyExtractionPayload,
)
from packages.agents.stage_2_enrichment.taxonomy import classify_industry_taxonomy
from packages.core.exceptions import LLMIntegrationError
from packages.core.logging import get_logger
from packages.integrations.llm import OllamaClient

STAGE2_PROMPT_VERSION = "stage2-profile-v1"

_logger = get_logger("packages.agents.stage_2_enrichment.ai_extractor")

_SYSTEM_PROMPT = (
    "You are an enterprise B2B research analyst extracting structured facts from "
    "verified corporate website evidence and authoritative business registry hints. "
    "Only extract attributes directly supported by the provided context. Leave unknown fields null "
    "or empty lists. Respond strictly matching the required JSON schema."
)


class AICompanyExtractor:
    """Combines BS4/JSON-LD HTML extraction, local Ollama structured outputs, and NAICS mapping."""

    def __init__(
        self,
        *,
        ollama_client: OllamaClient | None = None,
        allow_deterministic_fallback: bool = True,
    ) -> None:
        self._ollama = ollama_client
        self._allow_fallback = allow_deterministic_fallback

    async def extract_profile(
        self,
        *,
        raw_payload: dict[str, Any],
        pages: list[CrawledPageArtifact],
        website_verified: bool,
    ) -> tuple[ExtractedCompanyProfile, bool, str | None, str]:
        """Extract and validate company profile; returns (profile, llm_used, model_name, prompt_version)."""
        stage1_extracted = raw_payload.get("extracted") or {}
        stage1_raw = raw_payload.get("raw") or {}
        company_name_hint = (
            stage1_extracted.get("business_name")
            or stage1_raw.get("business_name")
            or stage1_raw.get("company_name")
            or stage1_raw.get("Nombre")
        )
        category_hint = stage1_extracted.get("category") or stage1_raw.get("category")
        sic_hint = stage1_extracted.get("sic_code") or stage1_raw.get("sic")
        city_hint = stage1_extracted.get("city") or stage1_raw.get("city")
        state_hint = stage1_extracted.get("state") or stage1_raw.get("state")
        country_hint = stage1_extracted.get("country") or stage1_raw.get("country")

        # Aggregate deterministic BS4 & JSON-LD signals across crawled pages
        from bs4 import BeautifulSoup

        tech_stack: list[str] = []
        contacts: list[BusinessContactCue] = []
        leadership: list[LeadershipCue] = []
        descriptions: list[str] = []
        json_ld_summary_parts: list[str] = []
        combined_text_parts: list[str] = []

        for page in pages:
            for t in extract_technology_stack(
                html=page.html,
                headers=page.headers,
                script_sources=page.script_sources,
            ):
                if t not in tech_stack:
                    tech_stack.append(t)

            soup = BeautifulSoup(page.html, "lxml") if page.html else BeautifulSoup("", "lxml")
            for c in extract_business_contacts_from_html(
                soup,
                page_url=page.final_url,
                domain=page.domain,
                visible_text=page.text_content,
            ):
                if not any(
                    ex.contact_type == c.contact_type and ex.value.lower() == c.value.lower()
                    for ex in contacts
                ):
                    contacts.append(c)

            for leader in extract_leadership_cues_from_html(
                soup,
                json_ld_blocks=page.raw_json_ld,
                page_url=page.final_url,
            ):
                if not any(
                    ex.name.lower() == leader.name.lower()
                    and ex.role_title.lower() == leader.role_title.lower()
                    for ex in leadership
                ):
                    leadership.append(leader)

            if page.meta_description:
                descriptions.append(page.meta_description)
            for block in page.raw_json_ld:
                if block.get("description"):
                    json_ld_summary_parts.append(str(block["description"]))
                if not company_name_hint and block.get("name"):
                    company_name_hint = str(block["name"])
            if page.text_content:
                combined_text_parts.append(f"[{page.final_url}]\n{page.text_content[:2500]}")

        llm_payload: LLMCompanyExtractionPayload | None = None
        llm_used = False
        model_name: str | None = None

        if self._ollama is not None and self._ollama.enabled and pages:
            user_prompt = self._build_user_prompt(
                company_name_hint=company_name_hint,
                category_hint=category_hint,
                city_hint=city_hint,
                state_hint=state_hint,
                country_hint=country_hint,
                json_ld_blocks=[b for p in pages for b in p.raw_json_ld],
                text_snippets=combined_text_parts,
            )
            try:
                llm_payload, llm_meta = await self._ollama.generate_structured(
                    system_prompt=_SYSTEM_PROMPT,
                    user_prompt=user_prompt,
                    response_model=LLMCompanyExtractionPayload,
                )
                llm_used = True
                model_name = str(llm_meta.get("model") or self._ollama.model)
            except LLMIntegrationError as exc:
                if not self._allow_fallback:
                    raise
                _logger.warning(
                    "Falling back to deterministic HTML extraction after Ollama error: %s",
                    exc.message,
                )

        if llm_payload is not None:
            for t in llm_payload.tech_stack_cues:
                if t not in tech_stack:
                    tech_stack.append(t)
            for c in llm_payload.business_contacts:
                if not any(
                    ex.contact_type == c.contact_type and ex.value.lower() == c.value.lower()
                    for ex in contacts
                ):
                    contacts.append(c)
            for leader in llm_payload.leadership_cues:
                if not any(
                    ex.name.lower() == leader.name.lower()
                    and ex.role_title.lower() == leader.role_title.lower()
                    for ex in leadership
                ):
                    leadership.append(leader)

        fallback_summary = (
            (llm_payload.summary if llm_payload and llm_payload.summary else None)
            or (descriptions[0] if descriptions else None)
            or (json_ld_summary_parts[0] if json_ld_summary_parts else None)
            or (pages[0].text_content[:400] if pages and pages[0].text_content else None)
        )

        taxonomy = classify_industry_taxonomy(
            llm_primary_industry=llm_payload.primary_industry if llm_payload else None,
            llm_sub_industries=llm_payload.sub_industries if llm_payload else None,
            stage1_category=str(category_hint) if category_hint else None,
            sic_code=str(sic_hint) if sic_hint else None,
            text_evidence=f"{fallback_summary or ''} {' '.join(combined_text_parts)}",
        )

        profile = ExtractedCompanyProfile(
            company_name=(
                (llm_payload.company_name if llm_payload and llm_payload.company_name else None)
                or (str(company_name_hint).strip() if company_name_hint else None)
            ),
            summary=fallback_summary,
            primary_industry=taxonomy.primary_industry,
            sub_industries=list(taxonomy.sub_industries),
            taxonomy_code=taxonomy.taxonomy_code,
            taxonomy_system=taxonomy.taxonomy_system,
            tech_stack=tech_stack,
            founded_year=llm_payload.founded_year if llm_payload else None,
            employee_range=llm_payload.employee_range if llm_payload else None,
            headquarters_city=(
                (llm_payload.headquarters_city if llm_payload else None)
                or (str(city_hint) if city_hint else None)
            ),
            headquarters_state=(
                (llm_payload.headquarters_state if llm_payload else None)
                or (str(state_hint) if state_hint else None)
            ),
            headquarters_country=(
                (llm_payload.headquarters_country if llm_payload else None)
                or (str(country_hint) if country_hint else None)
            ),
            leadership_cues=leadership,
            business_contacts=contacts,
        )

        scores, overall = score_enriched_profile(
            profile,
            website_verified=website_verified,
            llm_used=llm_used,
            crawled_pages_count=len(pages),
        )
        profile.confidence_scores = scores
        profile.overall_confidence = overall
        return profile, llm_used, model_name, STAGE2_PROMPT_VERSION

    @staticmethod
    def _build_user_prompt(
        *,
        company_name_hint: Any,
        category_hint: Any,
        city_hint: Any,
        state_hint: Any,
        country_hint: Any,
        json_ld_blocks: list[dict[str, object]],
        text_snippets: list[str],
    ) -> str:
        context = {
            "stage1_hints": {
                "business_name": company_name_hint,
                "category": category_hint,
                "city": city_hint,
                "state": state_hint,
                "country": country_hint,
            },
            "json_ld": json_ld_blocks[:3],
            "website_text_excerpts": "\n\n".join(text_snippets)[:5500],
        }
        return json.dumps(context, ensure_ascii=False)

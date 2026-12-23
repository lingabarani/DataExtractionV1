"""AI-assisted structured company intelligence extractor using local Ollama & HTML cues."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from packages.database.models.enrichment import Stage2SearchResult

from packages.agents.stage_2_enrichment.certification_verifier import (
    DefaultCertificationVerifier,
    extract_and_verify_certifications,
)
from packages.agents.stage_2_enrichment.confidence import score_enriched_profile
from packages.agents.stage_2_enrichment.html_extractor import (
    extract_business_contacts_from_html,
    extract_leadership_cues_from_html,
    extract_products_and_services_from_html,
    extract_technology_stack,
)
from packages.agents.stage_2_enrichment.schemas import (
    BusinessContactCue,
    CertificationClaim,
    CrawledPageArtifact,
    ExtractedCompanyProfile,
    LeadershipCue,
    LLMCompanyExtractionPayload,
)
from packages.agents.stage_2_enrichment.taxonomy import (
    TaxonomyClassification,
    classify_industry_taxonomy,
)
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


_CERTIFICATION_SPECS: tuple[tuple[str, str], ...] = (
    ("ISO 9001", "certification"),
    ("ISO 27001", "certification"),
    ("ISO 14001", "certification"),
    ("SOC 2", "certification"),
    ("HIPAA", "regulatory_registration"),
    ("COFEPRIS", "regulatory_registration"),
    ("OSHA", "regulatory_registration"),
    ("FDA", "authorization"),
)

_CLAIM_CONTEXT_TERMS: tuple[str, ...] = (
    "certified",
    "certification",
    "certificado",
    "certificación",
    "registro",
    "autorización",
    "autorizado",
    "licencia",
    "permiso",
    "acreditación",
    "accreditation",
    "compliant",
    "compliance",
    "folio",
    "iso-",
)


def _extract_certification_claims(
    pages: Sequence[CrawledPageArtifact],
    llm_certifications: Sequence[str],
    *,
    website_verified: bool,
) -> tuple[list[str], list[CertificationClaim]]:
    """Extract certification/regulatory claims with source URLs without treating bare mentions as verified."""
    claims: list[CertificationClaim] = []
    seen: set[tuple[str, str | None]] = set()

    if website_verified:
        for page in pages:
            corpus = page.text_content or ""
            lowered = corpus.lower()
            for marker, default_type in _CERTIFICATION_SPECS:
                idx = lowered.find(marker.lower())
                if idx == -1:
                    continue
                start = max(0, idx - 80)
                end = min(len(corpus), idx + len(marker) + 80)
                # Restrict to the local sentence/clause so adjacent sentences do not bleed context
                left = corpus[start:idx]
                right = corpus[idx + len(marker) : end]
                for sep in (".", "\n", ";"):
                    if sep in left:
                        left = left.rsplit(sep, 1)[-1]
                    if sep in right:
                        right = right.split(sep, 1)[0]
                snippet = " ".join(f"{left}{corpus[idx : idx + len(marker)]}{right}".split())
                has_claim_context = any(term in snippet.lower() for term in _CLAIM_CONTEXT_TERMS)
                claim_type = default_type if has_claim_context else "general_mention"
                status = "unverified_claim" if has_claim_context else "general_mention"
                key = (marker.lower(), page.final_url)
                if key not in seen:
                    seen.add(key)
                    claims.append(
                        CertificationClaim(
                            name=marker,
                            claim_type=claim_type,  # type: ignore[arg-type]
                            source_url=page.final_url,
                            evidence_snippet=snippet[:240],
                            verified=False,
                            verification_status=status,  # type: ignore[arg-type]
                        )
                    )

        default_url = pages[0].final_url if pages else None
        for raw_cert in llm_certifications:
            cleaned = raw_cert.strip()
            if not cleaned:
                continue
            if not any(c.name.lower() == cleaned.lower() for c in claims):
                spec_type = next(
                    (ct for m, ct in _CERTIFICATION_SPECS if m.lower() == cleaned.lower()),
                    "certification",
                )
                claims.append(
                    CertificationClaim(
                        name=cleaned,
                        claim_type=spec_type,  # type: ignore[arg-type]
                        source_url=default_url,
                        evidence_snippet="Extracted from verified corporate website text",
                        verified=False,
                        verification_status="unverified_claim",
                    )
                )

    promoted = _dedupe_str_list(
        [c.name for c in claims if c.claim_type != "general_mention"]
    )
    return promoted, claims


def _dedupe_str_list(items: Sequence[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in items:
        cleaned = raw.strip()
        if not cleaned or cleaned.lower() in seen:
            continue
        seen.add(cleaned.lower())
        out.append(cleaned)
    return out


class AICompanyExtractor:
    """Combines BS4/JSON-LD HTML extraction, local Ollama structured outputs, and NAICS mapping."""

    def __init__(
        self,
        *,
        ollama_client: OllamaClient | None = None,
        allow_deterministic_fallback: bool = True,
        certification_verifier: DefaultCertificationVerifier | None = None,
    ) -> None:
        self._ollama = ollama_client
        self._allow_fallback = allow_deterministic_fallback
        self._cert_verifier = certification_verifier or DefaultCertificationVerifier()
        self._llm_sem = asyncio.Semaphore(1)

    async def warmup(self) -> bool:
        """Warm up local Ollama runtime before batch processing."""
        if self._ollama is not None and self._ollama.enabled:
            return await self._ollama.warmup()
        return False

    async def extract_profile(
        self,
        *,
        raw_payload: dict[str, Any],
        pages: list[CrawledPageArtifact],
        website_verified: bool,
        search_results: Sequence[Stage2SearchResult] | None = None,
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
        html_products: list[str] = []
        html_services: list[str] = []
        descriptions: list[str] = []
        titles: list[str] = []
        json_ld_summary_parts: list[str] = []
        combined_text_parts: list[str] = []

        for page in pages:
            if website_verified:
                for t in extract_technology_stack(
                    html=page.html,
                    headers=page.headers,
                    script_sources=page.script_sources,
                ):
                    if t not in tech_stack:
                        tech_stack.append(t)

            soup = BeautifulSoup(page.html, "lxml") if page.html else BeautifulSoup("", "lxml")
            if website_verified:
                p_items, s_items = extract_products_and_services_from_html(
                    soup, visible_text=page.text_content
                )
                html_products.extend(p_items)
                html_services.extend(s_items)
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

                if page.title:
                    titles.append(page.title)
                if page.meta_description:
                    descriptions.append(page.meta_description)
                for block in page.raw_json_ld:
                    if block.get("description"):
                        json_ld_summary_parts.append(str(block["description"]))
                    if not company_name_hint and block.get("name"):
                        company_name_hint = str(block["name"])
                if page.text_content:
                    combined_text_parts.append(f"[{page.final_url}]\n{page.text_content[:1200]}")

        llm_payload: LLMCompanyExtractionPayload | None = None
        llm_used = False
        model_name: str | None = None

        if self._ollama is not None and self._ollama.enabled and website_verified and pages:
            third_party_snippets = [
                {
                    "class": r.result_class,
                    "domain": r.domain,
                    "title": r.title,
                    "snippet": r.snippet[:150],
                }
                for r in (search_results or [])[:4]
                if r.result_class != "official_website"
            ]
            user_prompt = self._build_user_prompt(
                company_name_hint=company_name_hint,
                category_hint=category_hint,
                city_hint=city_hint,
                state_hint=state_hint,
                country_hint=country_hint,
                json_ld_blocks=[b for p in pages for b in p.raw_json_ld],
                text_snippets=combined_text_parts,
                third_party_snippets=third_party_snippets,
            )
            try:
                async with self._llm_sem:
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

        if llm_payload is not None and website_verified:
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
            or (
                pages[0].text_content[:400]
                if website_verified and pages and pages[0].text_content
                else None
            )
        )

        primary_evidence = " ".join([*titles, *descriptions, *json_ld_summary_parts])
        try:
            taxonomy = classify_industry_taxonomy(
                llm_primary_industry=llm_payload.primary_industry if llm_payload else None,
                llm_sub_industries=llm_payload.sub_industries if llm_payload else None,
                stage1_category=str(category_hint) if category_hint else None,
                sic_code=str(sic_hint) if sic_hint else None,
                text_evidence=f"{fallback_summary or ''} {' '.join(combined_text_parts)}",
                primary_text_evidence=primary_evidence,
                website_verified=website_verified,
            )
        except Exception as exc:
            _logger.warning("Industry classification failed safely: %s", exc)
            taxonomy = TaxonomyClassification(
                primary_industry=str(category_hint).strip() if category_hint else None,
                taxonomy_code=None,
                taxonomy_system=None,
                sub_industries=(),
                stage1_category=str(category_hint).strip() if category_hint else None,
                classification_source="error_fallback",
                classification_confidence=0.2 if category_hint else 0.0,
                classification_status="unclassified",
                unmapped_reason="classification_error",
            )

        # Deterministic 15-category signals from verified corporate text & separated search discovery
        try:
            certifications, certification_claims = await extract_and_verify_certifications(
                pages,
                llm_payload.certifications if llm_payload else [],
                company_name=(
                    (llm_payload.company_name if llm_payload and llm_payload.company_name else None)
                    or (str(company_name_hint).strip() if company_name_hint else None)
                ),
                website_verified=website_verified,
                verifier=self._cert_verifier,
            )
        except Exception as exc:
            _logger.warning("Certification extraction/verification failed safely: %s", exc)
            certifications, certification_claims = [], []
        news_highlights: list[dict[str, str]] = []
        hiring_signals: list[str] = []
        registration_cues: list[str] = []
        third_party_urls: list[dict[str, str]] = []
        for sr in search_results or []:
            if sr.result_class != "official_website":
                third_party_urls.append(
                    {
                        "class": sr.result_class,
                        "domain": sr.domain,
                        "url": sr.normalized_url,
                        "title": sr.title,
                    }
                )
            if sr.result_class == "news_press" and sr.title:
                news_highlights.append({"title": sr.title, "url": sr.normalized_url})
            elif sr.result_class == "careers_board" and sr.title:
                hiring_signals.append(f"{sr.title} ({sr.domain})")
            elif sr.result_class == "registry_directory" and sr.title:
                registration_cues.append(f"{sr.title} ({sr.domain})")

        products = _dedupe_str_list([*html_products, *(llm_payload.products if llm_payload else [])])
        services = _dedupe_str_list([*html_services, *(llm_payload.services if llm_payload else [])])
        partnerships = _dedupe_str_list(llm_payload.partnerships if llm_payload else [])
        registration_cues = _dedupe_str_list(
            [*registration_cues, *(llm_payload.registration_cues if llm_payload else [])]
        )
        hiring_signals = _dedupe_str_list(
            [*hiring_signals, *(llm_payload.hiring_signals if llm_payload else [])]
        )
        financial_cues = _dedupe_str_list(llm_payload.financial_cues if llm_payload else [])

        field_methods: dict[str, str] = {
            "website": "official_verified" if website_verified else "unverified_skipped",
            "company_name": "llm" if (llm_payload and llm_payload.company_name) else "stage1_hint",
            "industry_taxonomy": "llm"
            if (llm_payload and llm_payload.primary_industry and not taxonomy.industry_conflict)
            else "stage1_taxonomy",
            "summary": "llm"
            if (llm_payload and llm_payload.summary)
            else ("html_deterministic" if fallback_summary else "unverified_skipped"),
            "tech_stack": (
                "llm"
                if (llm_payload and llm_payload.tech_stack_cues)
                else ("html_deterministic" if website_verified else "unverified_skipped")
            ),
            "certifications": (
                "llm"
                if (llm_payload and llm_payload.certifications)
                else ("html_deterministic" if website_verified else "unverified_skipped")
            ),
            "business_contacts": "html_deterministic" if contacts else "unverified_skipped",
            "leadership_cues": "html_deterministic" if leadership else "unverified_skipped",
            "third_party_urls": "search_discovery" if third_party_urls else "none",
        }

        profile = ExtractedCompanyProfile(
            company_name=(
                (llm_payload.company_name if llm_payload and llm_payload.company_name else None)
                or (str(company_name_hint).strip() if company_name_hint else None)
            ),
            summary=fallback_summary,
            primary_industry=taxonomy.primary_industry,
            stage1_category=taxonomy.stage1_category,
            sub_industries=list(taxonomy.sub_industries),
            taxonomy_code=taxonomy.taxonomy_code,
            taxonomy_system=taxonomy.taxonomy_system,
            naics_description=taxonomy.naics_description,
            classification_source=taxonomy.classification_source,
            classification_confidence=taxonomy.classification_confidence,
            classification_status=taxonomy.classification_status,  # type: ignore[arg-type]
            unmapped_reason=taxonomy.unmapped_reason,
            industry_conflict=taxonomy.industry_conflict,
            industry_conflict_reason=taxonomy.industry_conflict_reason,
            tech_stack=tech_stack if website_verified else [],
            products=products,
            services=services,
            certifications=certifications,
            certification_claims=certification_claims,
            partnerships=partnerships,
            registration_cues=registration_cues,
            news_highlights=news_highlights[:10],
            hiring_signals=hiring_signals[:10],
            financial_cues=financial_cues[:10],
            third_party_urls=third_party_urls[:20],
            field_extraction_methods=field_methods,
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
        third_party_snippets: list[dict[str, str]] | None = None,
    ) -> str:
        compact_json_ld = [
            {
                k: b[k]
                for k in ("@type", "name", "description")
                if k in b and b[k]
            }
            for b in json_ld_blocks[:2]
        ]
        context = {
            "stage1_hints": {
                "business_name": company_name_hint,
                "category": category_hint,
                "city": city_hint,
                "state": state_hint,
                "country": country_hint,
            },
            "json_ld": compact_json_ld,
            "website_text_excerpts": "\n\n".join(text_snippets)[:2200],
            "third_party_search_snippets": (third_party_snippets or [])[:4],
        }
        return json.dumps(context, ensure_ascii=False)

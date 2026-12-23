"""Certification claim extraction and authoritative verification for Stage 2."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Protocol

from packages.agents.stage_2_enrichment.schemas import (
    CertificationClaim,
    CrawledPageArtifact,
    ExtractedCompanyProfile,
)

_CERTIFICATION_SPECS: tuple[tuple[str, str, re.Pattern[str]], ...] = (
    ("ISO 9001", "certification", re.compile(r"\bISO[\s\-]?9001(?::\d{4})?\b", re.I)),
    ("ISO 14001", "certification", re.compile(r"\bISO[\s\-]?14001(?::\d{4})?\b", re.I)),
    ("ISO 27001", "certification", re.compile(r"\bISO[\s\-]?27001(?::\d{4})?\b", re.I)),
    ("ISO 45001", "certification", re.compile(r"\bISO[\s\-]?45001(?::\d{4})?\b", re.I)),
    ("ISO 13485", "certification", re.compile(r"\bISO[\s\-]?13485(?::\d{4})?\b", re.I)),
    ("SOC 2", "certification", re.compile(r"\bSOC[\s\-]?2(?:\s+Type\s+(?:I{1,2}|1|2))?\b", re.I)),
    ("CMMI", "certification", re.compile(r"\bCMMI(?:\s+(?:DEV|SVC))?(?:\s+Level\s+[1-5])?\b", re.I)),
    ("PCI DSS", "certification", re.compile(r"\bPCI[\s\-]?DSS(?:\s+v?\d+(?:\.\d+)?)?\b", re.I)),
    ("HIPAA", "regulatory_registration", re.compile(r"\bHIPAA\b", re.I)),
    ("COFEPRIS", "regulatory_registration", re.compile(r"\bCOFEPRIS\b", re.I)),
    ("OSHA", "regulatory_registration", re.compile(r"\bOSHA\b", re.I)),
    ("FDA", "authorization", re.compile(r"\bFDA\b", re.I)),
    ("GMP", "certification", re.compile(r"\b(?:cGMP|GMP)\b")),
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
    "certificate",
    "level ",
    "type ii",
    "type i",
)

_KNOWN_ISSUERS: tuple[str, ...] = (
    "BSI",
    "SGS",
    "TÜV SÜD",
    "TUV SUD",
    "TÜV Rheinland",
    "TUV Rheinland",
    "Bureau Veritas",
    "DNV",
    "Intertek",
    "NSF",
    "UL",
    "AENOR",
    "NYCE",
    "AICPA",
    "ISACA",
    "CMMI Institute",
    "COFEPRIS",
    "FDA",
    "OSHA",
)

_CERT_NUM_RE = re.compile(
    r"(?:cert(?:ificate)?\s*(?:no\.?|number|id|#)|folio|registro\s*(?:no\.?)?)\s*[:#]?\s*([A-Z0-9\-/]{4,30})",
    re.I,
)
_ISSUE_DATE_RE = re.compile(
    r"(?:issued(?:\s+on)?|issue\s+date|fecha\s+de\s+emisi[oó]n)\s*[:\-]?\s*(\d{4}-\d{2}-\d{2})",
    re.I,
)
_EXPIRY_DATE_RE = re.compile(
    r"(?:expir(?:es|y)(?:\s+date)?|valid\s+(?:until|through|thru)|vigencia)\s*[:\-]?\s*(\d{4}-\d{2}-\d{2})",
    re.I,
)
_ISSUER_PHRASE_RE = re.compile(
    r"(?:issued\s+by|certified\s+by|accredited\s+by|emitido\s+por|certificado\s+por)\s+([A-Z][A-Za-z0-9\s&.\-]{2,40})",
    re.I,
)
_SCOPE_RE = re.compile(r"(?:scope|alcance)\s*[:\-]\s*([^.\n;]{5,140})", re.I)


def _extract_issuer(snippet: str) -> str | None:
    low = snippet.lower()
    for known in _KNOWN_ISSUERS:
        if known.lower() in low:
            return known
    m = _ISSUER_PHRASE_RE.search(snippet)
    if m:
        return " ".join(m.group(1).split()).strip(" .,-")
    return None


def _is_expired(expiry_date_str: str | None, *, today: date | None = None) -> bool:
    if not expiry_date_str:
        return False
    try:
        exp = date.fromisoformat(expiry_date_str.strip()[:10])
    except ValueError:
        return False
    ref = today or datetime.now(timezone.utc).date()
    return exp < ref


@dataclass(frozen=True)
class RegistryVerificationResult:
    """Authoritative certification verification response."""

    status: str  # verified | expired | unverified | unable_to_verify
    verification_source: str
    reason: str
    matched_company: str | None = None
    expiry_date: str | None = None


class CertificationVerificationProvider(Protocol):
    """Protocol for pluggable authoritative certification-body verification adapters."""

    name: str

    async def verify_claim(
        self,
        claim: CertificationClaim,
        *,
        company_name: str | None,
    ) -> RegistryVerificationResult: ...


class DefaultCertificationVerifier:
    """Evaluates certification claims using optional authoritative providers and expiry rules."""

    def __init__(
        self,
        providers: Sequence[CertificationVerificationProvider] = (),
    ) -> None:
        self._providers = tuple(providers)

    async def verify(
        self,
        claim: CertificationClaim,
        *,
        company_name: str | None,
        today: date | None = None,
    ) -> CertificationClaim:
        """Return a copy of claim updated with authoritative verification outcome."""
        now_iso = datetime.now(timezone.utc).isoformat()

        if claim.claim_type == "general_mention":
            return claim.model_copy(
                update={
                    "verified": False,
                    "verification_status": "unverified",
                    "verification_reason": "general_mention_without_claim_context",
                }
            )

        if _is_expired(claim.expiry_date, today=today):
            return claim.model_copy(
                update={
                    "verified": False,
                    "verification_status": "expired",
                    "last_verified_at": now_iso,
                    "verification_reason": f"certificate_expired_on_{claim.expiry_date}",
                }
            )

        for provider in self._providers:
            try:
                res = await provider.verify_claim(claim, company_name=company_name)
            except Exception as exc:
                return claim.model_copy(
                    update={
                        "verified": False,
                        "verification_status": "unable_to_verify",
                        "verification_source": provider.name,
                        "last_verified_at": now_iso,
                        "verification_reason": f"verification_source_unavailable:{type(exc).__name__}",
                    }
                )

            if res.status == "verified":
                if res.matched_company and company_name:
                    comp_low = company_name.strip().lower()
                    matched_low = res.matched_company.strip().lower()
                    if comp_low not in matched_low and matched_low not in comp_low:
                        return claim.model_copy(
                            update={
                                "verified": False,
                                "verification_status": "unverified",
                                "verification_source": res.verification_source,
                                "last_verified_at": now_iso,
                                "verification_reason": "conflicting_company_identity_in_registry",
                            }
                        )
                return claim.model_copy(
                    update={
                        "verified": True,
                        "verification_status": "verified",
                        "verification_source": res.verification_source,
                        "expiry_date": res.expiry_date or claim.expiry_date,
                        "last_verified_at": now_iso,
                        "verification_reason": res.reason,
                    }
                )

            if res.status == "expired":
                return claim.model_copy(
                    update={
                        "verified": False,
                        "verification_status": "expired",
                        "verification_source": res.verification_source,
                        "expiry_date": res.expiry_date or claim.expiry_date,
                        "last_verified_at": now_iso,
                        "verification_reason": res.reason,
                    }
                )

            if res.status == "unable_to_verify":
                return claim.model_copy(
                    update={
                        "verified": False,
                        "verification_status": "unable_to_verify",
                        "verification_source": res.verification_source,
                        "last_verified_at": now_iso,
                        "verification_reason": res.reason,
                    }
                )

            return claim.model_copy(
                update={
                    "verified": False,
                    "verification_status": "unverified",
                    "verification_source": res.verification_source,
                    "last_verified_at": now_iso,
                    "verification_reason": res.reason,
                }
            )

        # Website claim only without an authoritative registry adapter
        return claim.model_copy(
            update={
                "verified": False,
                "verification_status": "claimed",
                "verification_reason": "company_website_claim_no_authoritative_registry",
            }
        )


def extract_certification_claims(
    pages: Sequence[CrawledPageArtifact],
    llm_certifications: Sequence[str],
    *,
    company_name: str | None = None,
    website_verified: bool = False,
) -> list[CertificationClaim]:
    """Extract structured certification claims exclusively from verified official websites."""
    if not website_verified or not pages:
        return []

    now_iso = datetime.now(timezone.utc).isoformat()
    claims: list[CertificationClaim] = []
    claims_by_key: dict[tuple[str, str, str], int] = {}
    company_key = (company_name or "").strip().lower()

    for page in pages:
        corpus = page.text_content or ""
        if not corpus:
            continue
        for marker, default_type, pattern in _CERTIFICATION_SPECS:
            match = pattern.search(corpus)
            if not match:
                continue
            idx = match.start()
            end_idx = match.end()
            start = max(0, idx - 100)
            end = min(len(corpus), end_idx + 200)
            left = corpus[start:idx]
            right = corpus[end_idx:end]
            left_parts = re.split(r"(?<!\bNo)(?<!\bCert)\.\s+|\n|;", left)
            left = left_parts[-1] if left_parts else left
            right_parts = re.split(r"(?<!\bNo)(?<!\bCert)\.\s+|\n|;", right, maxsplit=1)
            right = right_parts[0] if right_parts else right
            snippet = " ".join(f"{left}{match.group(0)}{right}".split())
            has_claim_context = any(term in snippet.lower() for term in _CLAIM_CONTEXT_TERMS)
            claim_type = default_type if has_claim_context else "general_mention"

            cert_num_m = _CERT_NUM_RE.search(snippet)
            issue_m = _ISSUE_DATE_RE.search(snippet)
            expiry_m = _EXPIRY_DATE_RE.search(snippet)
            scope_m = _SCOPE_RE.search(snippet)
            cert_num = cert_num_m.group(1) if cert_num_m else None
            issuer = _extract_issuer(snippet) if has_claim_context else None

            dedupe_key = (company_key, marker.lower(), (cert_num or "").lower())
            if dedupe_key in claims_by_key:
                existing = claims[claims_by_key[dedupe_key]]
                if page.final_url not in existing.supporting_urls:
                    existing.supporting_urls.append(page.final_url)
                if not existing.issuer and issuer:
                    existing.issuer = issuer
                if not existing.issue_date and issue_m:
                    existing.issue_date = issue_m.group(1)
                if not existing.expiry_date and expiry_m:
                    existing.expiry_date = expiry_m.group(1)
                if not existing.scope and scope_m:
                    existing.scope = scope_m.group(1).strip()
                continue

            claims_by_key[dedupe_key] = len(claims)
            claims.append(
                CertificationClaim(
                    name=marker,
                    standard=match.group(0).strip(),
                    claim_type=claim_type,  # type: ignore[arg-type]
                    issuer=issuer,
                    certificate_number=cert_num,
                    issue_date=issue_m.group(1) if issue_m else None,
                    expiry_date=expiry_m.group(1) if expiry_m else None,
                    scope=scope_m.group(1).strip() if scope_m else None,
                    company_name=company_name,
                    source_url=page.final_url,
                    supporting_urls=[page.final_url],
                    source_page=page.title or page.final_url,
                    extraction_method="html_deterministic",
                    evidence_snippet=snippet[:240],
                    verified=False,
                    verification_status="claimed" if has_claim_context else "unverified",
                    evidence_collected_at=now_iso,
                )
            )

    default_page = pages[0]
    for raw_cert in llm_certifications:
        cleaned = raw_cert.strip()
        if not cleaned:
            continue
        if any(c.name.lower() == cleaned.lower() for c in claims):
            continue
        matched_spec = next(
            ((m, ct) for m, ct, pat in _CERTIFICATION_SPECS if m.lower() == cleaned.lower() or pat.search(cleaned)),
            (cleaned, "certification"),
        )
        claims.append(
            CertificationClaim(
                name=matched_spec[0],
                standard=cleaned,
                claim_type=matched_spec[1],  # type: ignore[arg-type]
                company_name=company_name,
                source_url=default_page.final_url,
                source_page=default_page.title or default_page.final_url,
                extraction_method="llm",
                evidence_snippet="Extracted from verified corporate website text",
                verified=False,
                verification_status="claimed",
                evidence_collected_at=now_iso,
            )
        )

    return claims


async def extract_and_verify_certifications(
    pages: Sequence[CrawledPageArtifact],
    llm_certifications: Sequence[str],
    *,
    company_name: str | None = None,
    website_verified: bool = False,
    verifier: DefaultCertificationVerifier | None = None,
) -> tuple[list[str], list[CertificationClaim]]:
    """Extract certification claims from verified sites and evaluate verification outcomes."""
    raw_claims = extract_certification_claims(
        pages,
        llm_certifications,
        company_name=company_name,
        website_verified=website_verified,
    )
    if not raw_claims:
        return [], []

    active_verifier = verifier or DefaultCertificationVerifier()
    evaluated: list[CertificationClaim] = []
    for claim in raw_claims:
        evaluated.append(await active_verifier.verify(claim, company_name=company_name))

    promoted: list[str] = []
    seen_names: set[str] = set()
    for c in evaluated:
        if c.claim_type != "general_mention" and c.name.lower() not in seen_names:
            seen_names.add(c.name.lower())
            promoted.append(c.name)

    return promoted, evaluated


def summarize_certification_coverage(
    profiles: Sequence[ExtractedCompanyProfile],
) -> dict[str, Any]:
    """Generate a certification coverage and verification status report across profiles."""
    companies_with_claims = 0
    total_claims = 0
    status_counts: dict[str, int] = {
        "verified": 0,
        "claimed": 0,
        "unverified": 0,
        "expired": 0,
        "unable_to_verify": 0,
    }
    cert_types: dict[str, int] = {}
    verification_sources: set[str] = set()

    for prof in profiles:
        if prof.certification_claims:
            companies_with_claims += 1
        for claim in prof.certification_claims:
            total_claims += 1
            status_counts[claim.verification_status] = (
                status_counts.get(claim.verification_status, 0) + 1
            )
            cert_types[claim.name] = cert_types.get(claim.name, 0) + 1
            if claim.verification_source:
                verification_sources.add(claim.verification_source)

    return {
        "total_companies_processed": len(profiles),
        "companies_with_claims": companies_with_claims,
        "total_claims_extracted": total_claims,
        "verified_count": status_counts["verified"],
        "claimed_count": status_counts["claimed"],
        "unverified_count": status_counts["unverified"],
        "expired_count": status_counts["expired"],
        "unable_to_verify_count": status_counts["unable_to_verify"],
        "certification_types_discovered": cert_types,
        "verification_sources_used": sorted(verification_sources),
    }

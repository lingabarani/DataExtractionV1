"""Logical PostgreSQL schema domains for the DataExtraction B2B Platform."""

from __future__ import annotations

from enum import StrEnum


class DatabaseDomain(StrEnum):
    """Logical PostgreSQL schemas separating lifecycle stages and concerns."""

    SOURCE_REGISTRY = "source_registry"
    RAW_EXTRACTION = "raw_extraction"
    STAGING_EXTRACTION = "staging_extraction"
    IDENTITY_RESOLUTION = "identity_resolution"
    CONTACT_INTELLIGENCE = "contact_intelligence"
    VALIDATION_QUALITY = "validation_quality"
    PUBLICATION_LEDGER = "publication_ledger"
    SEARCH_PROJECTIONS = "search_projections"
    AUDIT_COMPLIANCE = "audit_compliance"
    FRESHNESS_OPS = "freshness_ops"


ALL_DOMAINS: tuple[str, ...] = tuple(domain.value for domain in DatabaseDomain)

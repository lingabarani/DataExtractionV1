"""Confidence scoring for Stage 4 email, phone, and leadership contacts."""

from __future__ import annotations

from packages.agents.stage_4_contacts.role_classifier import RoleClassification
from packages.agents.stage_4_contacts.validators import (
    EmailValidationResult,
    PhoneValidationResult,
)


def score_email_contact(
    validation: EmailValidationResult,
    role: RoleClassification,
    *,
    source_corroborated: bool = False,
) -> float:
    """Compute calibrated [0.0, 1.0] confidence for a business email contact."""
    if not validation.syntax_valid or validation.is_disposable or validation.mx_valid is False:
        return 0.0

    score = 0.25  # syntax valid
    if validation.mx_valid is True:
        score += 0.25
    elif validation.mx_status in {"skipped", "dns_timeout", "dns_unavailable"}:
        score += 0.10

    if validation.domain_matches_org:
        score += 0.25
    if role.is_role_based or role.normalized_role:
        score += 0.15
    if source_corroborated:
        score += 0.10
    if validation.is_free_webmail:
        score -= 0.15

    return round(max(0.0, min(1.0, score)), 4)


def score_phone_contact(
    validation: PhoneValidationResult,
    *,
    source_corroborated: bool = False,
) -> float:
    """Compute calibrated [0.0, 1.0] confidence for a business phone line."""
    if not validation.is_possible:
        return 0.0

    score = 0.55 if validation.is_valid else 0.30
    if validation.country_matches_org:
        score += 0.20
    if validation.number_type in {"fixed_line", "fixed_line_or_mobile", "toll_free"}:
        score += 0.10
    if source_corroborated:
        score += 0.15

    return round(max(0.0, min(1.0, score)), 4)


def score_leadership_contact(
    role: RoleClassification,
    *,
    website_verified: bool = False,
    has_source_url: bool = False,
) -> float:
    """Compute calibrated confidence for a publicly disclosed corporate officer."""
    score = 0.30
    if role.normalized_role:
        score += 0.20
    if role.seniority_level in {"c_suite", "vp", "director"}:
        score += 0.10
    if website_verified:
        score += 0.25
    if has_source_url:
        score += 0.15
    return round(max(0.0, min(1.0, score)), 4)

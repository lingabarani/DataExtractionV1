"""Stage 5 business rule evaluator enforcing strict approval gating before Stage 6."""

from __future__ import annotations

from dataclasses import dataclass

from packages.agents.stage_5_validation.duplicate_checker import DuplicateCheckOutcome
from packages.agents.stage_5_validation.field_validator import FieldValidationOutcome
from packages.agents.stage_5_validation.freshness_checker import FreshnessCheckOutcome
from packages.agents.stage_5_validation.provenance_checker import ProvenanceCheckOutcome
from packages.services.quality import QualityScoreBreakdown, compute_quality_score

_HARD_REJECT_RULES: frozenset[str] = frozenset(
    {
        "RULE_CRITICAL_NAME_MISSING",
        "RULE_GEO_OUT_OF_SCOPE",
        "RULE_CRITICAL_BANNED_SOURCE",
        "RULE_CRITICAL_SUPPRESSED_ORG",
    }
)


@dataclass(frozen=True)
class ValidationVerdict:
    """Deterministic Stage 5 verdict gating entry into Stage 6 Trusted Master Publication."""

    decision: str  # "approved" | "quarantined" | "rejected"
    approved_for_publication: bool
    severity: str
    score_breakdown: QualityScoreBreakdown
    failed_rules: tuple[str, ...]
    warnings: tuple[str, ...]


def evaluate_business_rules(
    *,
    field_outcome: FieldValidationOutcome,
    provenance_outcome: ProvenanceCheckOutcome,
    freshness_outcome: FreshnessCheckOutcome,
    duplicate_outcome: DuplicateCheckOutcome,
    contact_score: float,
    has_website_or_contact: bool,
    domain_suppressed: bool = False,
    min_approval_score: float = 0.60,
) -> ValidationVerdict:
    """Evaluate field, provenance, freshness, duplicate, and privacy rules."""
    failed: list[str] = []
    warnings: list[str] = list(field_outcome.warnings) + list(provenance_outcome.warnings) + list(
        freshness_outcome.warnings
    )

    failed.extend(field_outcome.failed_rules)
    failed.extend(provenance_outcome.failed_rules)
    failed.extend(freshness_outcome.failed_rules)
    failed.extend(duplicate_outcome.failed_rules)

    if domain_suppressed:
        failed.append("RULE_CRITICAL_SUPPRESSED_ORG")
    if not has_website_or_contact:
        failed.append("RULE_INSUFFICIENT_DIGITAL_OR_CONTACT_EVIDENCE")

    breakdown = compute_quality_score(
        field_score=field_outcome.field_score,
        provenance_score=provenance_outcome.provenance_score,
        freshness_score=freshness_outcome.freshness_score,
        contact_score=contact_score,
        duplicate_check_passed=duplicate_outcome.passed,
    )

    if breakdown.overall_score < min_approval_score:
        failed.append("RULE_QUALITY_BELOW_THRESHOLD")

    deduped_failed = tuple(dict.fromkeys(failed))
    deduped_warnings = tuple(dict.fromkeys(warnings))

    if any(rule in _HARD_REJECT_RULES for rule in deduped_failed):
        return ValidationVerdict(
            decision="rejected",
            approved_for_publication=False,
            severity="critical",
            score_breakdown=breakdown,
            failed_rules=deduped_failed,
            warnings=deduped_warnings,
        )

    if deduped_failed:
        return ValidationVerdict(
            decision="quarantined",
            approved_for_publication=False,
            severity="high",
            score_breakdown=breakdown,
            failed_rules=deduped_failed,
            warnings=deduped_warnings,
        )

    return ValidationVerdict(
        decision="approved",
        approved_for_publication=True,
        severity="none",
        score_breakdown=breakdown,
        failed_rules=(),
        warnings=deduped_warnings,
    )

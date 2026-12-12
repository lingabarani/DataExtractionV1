"""Stage 4 Contact Intelligence and Verification exports."""

from packages.agents.stage_4_contacts.pipeline import (
    STAGE4_CONTACT_VERSION,
    Stage4ContactService,
    Stage4ContactSummary,
)
from packages.agents.stage_4_contacts.privacy import (
    PrivacyDecision,
    PrivacyPolicyEngine,
    hash_contact_value,
    redact_contact_preview,
)
from packages.agents.stage_4_contacts.role_classifier import RoleClassification, classify_role
from packages.agents.stage_4_contacts.scoring import (
    score_email_contact,
    score_leadership_contact,
    score_phone_contact,
)
from packages.agents.stage_4_contacts.validators import (
    EmailValidationResult,
    MXResolverFn,
    PhoneValidationResult,
    default_mx_resolver,
    validate_business_email,
    validate_business_phone,
)

__all__ = [
    "STAGE4_CONTACT_VERSION",
    "EmailValidationResult",
    "MXResolverFn",
    "PhoneValidationResult",
    "PrivacyDecision",
    "PrivacyPolicyEngine",
    "RoleClassification",
    "Stage4ContactService",
    "Stage4ContactSummary",
    "classify_role",
    "default_mx_resolver",
    "hash_contact_value",
    "redact_contact_preview",
    "score_email_contact",
    "score_leadership_contact",
    "score_phone_contact",
    "validate_business_email",
    "validate_business_phone",
]

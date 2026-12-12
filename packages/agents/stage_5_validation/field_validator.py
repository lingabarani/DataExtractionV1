"""Stage 5 field-level and US/Mexico geographic validation for canonical organizations."""

from __future__ import annotations

import re
from dataclasses import dataclass

import phonenumbers

from packages.agents.stage_3_identity.normalizers import normalize_domain
from packages.database.models import CanonicalOrganization

ALLOWED_COUNTRIES: frozenset[str] = frozenset({"US", "MX"})

US_STATE_CODES: frozenset[str] = frozenset(
    {
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
        "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
        "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
        "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
        "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
        "DC", "PR",
    }
)

# 32 Mexican federal entities (accepting standard 3-letter ISO 3166-2:MX and common 2-3 letter codes)
MX_STATE_CODES: frozenset[str] = frozenset(
    {
        "AGU", "AGS", "BCN", "BC", "BCS", "BS", "CAM", "CM", "CHP", "CS",
        "CHH", "CH", "CMX", "CDMX", "DF", "COA", "CO", "COL", "CL", "DUR", "DG",
        "GUA", "GTO", "GT", "GRO", "GR", "HID", "HGO", "HG", "JAL", "JA",
        "MEX", "EM", "MIC", "MI", "MOR", "MO", "NAY", "NA", "NLE", "NL",
        "OAX", "OA", "PUE", "PU", "QUE", "QRO", "QT", "ROO", "QR", "SLP", "SL", "SLU",
        "SIN", "SI", "SON", "SO", "TAB", "TB", "TAM", "TM", "TLA", "TL",
        "VER", "VE", "YUC", "YU", "ZAC", "ZA",
    }
)

_PLACEHOLDER_NAMES: frozenset[str] = frozenset(
    {"unknown", "n/a", "na", "none", "null", "test", "placeholder", "tbd", "-"}
)
_BANNED_DOMAINS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "0.0.0.0"})
_US_ZIP_RE = re.compile(r"^\d{5}(?:-\d{4})?$")
_MX_CP_RE = re.compile(r"^\d{5}$")
_NAICS_RE = re.compile(r"^\d{2,6}$")
_DOMAIN_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9-]{1,63})+$")


@dataclass(frozen=True)
class FieldValidationOutcome:
    """Field-by-field validation result for one canonical organization."""

    field_score: float
    checks: dict[str, bool]
    failed_rules: tuple[str, ...]
    warnings: tuple[str, ...]


def validate_organization_fields(org: CanonicalOrganization) -> FieldValidationOutcome:
    """Validate required fields, formats, and US/MX geographic rules deterministically."""
    checks: dict[str, bool] = {}
    failed_rules: list[str] = []
    warnings: list[str] = []

    raw_name = (org.canonical_name or "").strip()
    name_ok = len(raw_name) >= 2 and raw_name.lower() not in _PLACEHOLDER_NAMES
    checks["canonical_name"] = name_ok
    if not name_ok:
        failed_rules.append("RULE_CRITICAL_NAME_MISSING")

    country = (org.country_code or "").strip().upper()
    country_ok = country in ALLOWED_COUNTRIES
    checks["country_code"] = country_ok
    if not country_ok:
        failed_rules.append("RULE_GEO_OUT_OF_SCOPE")

    state = (org.state_code or "").strip().upper()
    if state:
        if country == "US":
            state_ok = state in US_STATE_CODES
        elif country == "MX":
            state_ok = state in MX_STATE_CODES
        else:
            state_ok = False
        checks["state_code"] = state_ok
        if not state_ok:
            failed_rules.append("RULE_STATE_INVALID_FOR_COUNTRY")
    else:
        checks["state_code"] = False
        warnings.append("WARN_STATE_MISSING")

    postal = (org.postal_code or "").strip()
    if postal:
        if country == "US":
            postal_ok = bool(_US_ZIP_RE.match(postal))
        elif country == "MX":
            postal_ok = bool(_MX_CP_RE.match(postal))
        else:
            postal_ok = False
        checks["postal_code"] = postal_ok
        if not postal_ok:
            failed_rules.append("RULE_POSTAL_FORMAT_INVALID")
    else:
        checks["postal_code"] = False
        warnings.append("WARN_POSTAL_MISSING")

    domain = normalize_domain(org.primary_domain) if org.primary_domain else None
    if org.primary_domain:
        domain_ok = bool(
            domain and domain not in _BANNED_DOMAINS and _DOMAIN_RE.match(domain)
        )
        checks["primary_domain"] = domain_ok
        if not domain_ok:
            failed_rules.append("RULE_INVALID_DOMAIN_FORMAT")
    else:
        checks["primary_domain"] = False
        warnings.append("WARN_DOMAIN_MISSING")

    if org.normalized_phone:
        try:
            parsed = phonenumbers.parse(
                org.normalized_phone, None if org.normalized_phone.startswith("+") else (country or "US")
            )
            phone_ok = phonenumbers.is_possible_number(parsed) and org.normalized_phone.startswith("+")
        except phonenumbers.NumberParseException:
            phone_ok = False
        checks["normalized_phone"] = phone_ok
        if not phone_ok:
            failed_rules.append("RULE_INVALID_PHONE_FORMAT")
    else:
        checks["normalized_phone"] = False
        warnings.append("WARN_PHONE_MISSING")

    if org.taxonomy_code:
        tax_ok = bool(_NAICS_RE.match(org.taxonomy_code.strip()))
        checks["taxonomy_code"] = tax_ok
        if not tax_ok:
            warnings.append("WARN_TAXONOMY_FORMAT_NONSTANDARD")
    else:
        checks["taxonomy_code"] = False
        warnings.append("WARN_TAXONOMY_MISSING")

    has_city = bool((org.city or "").strip())
    has_address = bool((org.normalized_address or "").strip())
    checks["location_detail"] = has_city or has_address

    # Weighted field completeness calculation
    score = 0.0
    if checks["canonical_name"]:
        score += 0.25
    if checks["country_code"]:
        score += 0.15
    if checks["state_code"]:
        score += 0.10
    if checks["location_detail"]:
        score += 0.10
    if checks["postal_code"]:
        score += 0.05
    if checks["primary_domain"]:
        score += 0.15
    if checks["normalized_phone"]:
        score += 0.10
    if checks["taxonomy_code"]:
        score += 0.10

    return FieldValidationOutcome(
        field_score=round(min(1.0, score), 4),
        checks=checks,
        failed_rules=tuple(failed_rules),
        warnings=tuple(warnings),
    )

"""Name, address, domain, and phone normalization utilities for US & Mexico entities."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

import phonenumbers

from packages.agents.stage_2_enrichment.website_discovery import extract_registered_domain

_NON_ALNUM_SPACE_RE = re.compile(r"[^a-z0-9\s]+")
_MULTISPACE_RE = re.compile(r"\s+")
_ZIP_RE = re.compile(r"\b(\d{5})(?:-\d{4})?\b")

# Ordered longest/compound-first legal suffixes stripped iteratively from organization names
_LEGAL_SUFFIX_PATTERNS: tuple[str, ...] = (
    "s a p i de c v",
    "s a b de c v",
    "s de r l de c v",
    "s a de c v",
    "sapi de cv",
    "sab de cv",
    "s de rl de cv",
    "sa de cv",
    "s de rl",
    "de cv",
    "incorporated",
    "corporation",
    "company",
    "limited",
    "holdings",
    "llp",
    "pllc",
    "llc",
    "inc",
    "corp",
    "ltd",
    "lp",
    "co",
    "pc",
    "sa",
    "sc",
    "ac",
)

_STREET_TOKEN_MAP: dict[str, str] = {
    "avenue": "ave",
    "avenida": "ave",
    "av": "ave",
    "boulevard": "blvd",
    "blvd": "blvd",
    "street": "st",
    "st": "st",
    "calle": "cll",
    "road": "rd",
    "rd": "rd",
    "drive": "dr",
    "dr": "dr",
    "suite": "ste",
    "ste": "ste",
    "interior": "int",
    "norte": "n",
    "sur": "s",
    "north": "n",
    "south": "s",
    "east": "e",
    "west": "w",
}

_STOP_ADDR_TAIL: frozenset[str] = frozenset({"usa", "us", "united", "states", "mexico", "mx"})


@dataclass(frozen=True)
class NormalizedAddress:
    """Canonicalized postal address components."""

    normalized_line: str
    city: str | None
    state_code: str | None
    postal_code: str | None
    country_code: str | None


def fold_ascii(raw: str) -> str:
    """Strip Unicode diacritics cleanly and normalize to lowercase ASCII."""
    decomposed = unicodedata.normalize("NFKD", raw)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return stripped.lower()


def normalize_company_name(raw_name: str | None) -> str:
    """Normalize US and Mexican legal business names by folding accents and legal suffixes."""
    if not raw_name:
        return ""
    text = fold_ascii(raw_name).replace("&", " and ")
    # Collapse punctuated abbreviations like "L.L.C." -> "llc" and "S.A. de C.V." -> "sa de cv"
    text = text.replace(".", "")
    text = _NON_ALNUM_SPACE_RE.sub(" ", text)
    text = _MULTISPACE_RE.sub(" ", text).strip()

    changed = True
    while changed and text:
        changed = False
        for suffix in _LEGAL_SUFFIX_PATTERNS:
            if text == suffix:
                break
            if text.endswith(f" {suffix}"):
                text = text[: -(len(suffix) + 1)].strip()
                changed = True
                break
    return text


def normalize_domain(raw_url_or_domain: str | None) -> str | None:
    """Normalize website URL or hostname cleanly to lowercase registrable domain."""
    if not raw_url_or_domain or not raw_url_or_domain.strip():
        return None
    dom = extract_registered_domain(raw_url_or_domain)
    return dom or None


def normalize_phone(
    raw_phone: str | None,
    *,
    country_code: str | None = "US",
) -> str | None:
    """Normalize US/MX telephone numbers to canonical E.164 format via phonenumbers."""
    if not raw_phone or not raw_phone.strip():
        return None
    region = country_code.strip().upper() if country_code else "US"
    if region not in ("US", "MX"):
        region = "US"
    try:
        parsed = phonenumbers.parse(raw_phone.strip(), region)
    except phonenumbers.NumberParseException:
        digits = re.sub(r"\D+", "", raw_phone)
        if len(digits) == 10 and region == "US":
            return f"+1{digits}"
        if len(digits) == 10 and region == "MX":
            return f"+52{digits}"
        return None

    if not phonenumbers.is_possible_number(parsed):
        return None
    return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)


def normalize_address(
    raw_address: str | None = None,
    *,
    street: str | None = None,
    city: str | None = None,
    state: str | None = None,
    postal_code: str | None = None,
    country: str | None = None,
) -> NormalizedAddress:
    """Normalize street abbreviations, zip codes, city, state, and country across US/MX."""
    combined_raw = raw_address or ", ".join(p for p in (street, city, state, postal_code) if p)
    folded = fold_ascii(combined_raw or "")

    extracted_zip = postal_code.strip() if postal_code else None
    if not extracted_zip:
        m = _ZIP_RE.search(folded)
        if m:
            extracted_zip = m.group(1)

    cleaned = _NON_ALNUM_SPACE_RE.sub(" ", folded)
    tokens = [_STREET_TOKEN_MAP.get(tok, tok) for tok in cleaned.split() if tok]
    while tokens and tokens[-1] in _STOP_ADDR_TAIL:
        tokens.pop()

    norm_line = _MULTISPACE_RE.sub(" ", " ".join(tokens)).strip()
    norm_city = " ".join(fold_ascii(city).split()) if city else None
    norm_state = state.strip().upper() if state else None
    norm_country = country.strip().upper() if country else None
    return NormalizedAddress(
        normalized_line=norm_line,
        city=norm_city,
        state_code=norm_state,
        postal_code=extracted_zip[:5] if extracted_zip else None,
        country_code=norm_country,
    )

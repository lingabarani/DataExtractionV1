"""Conservative company-name normalization for candidate generation."""

from __future__ import annotations

import re
import unicodedata


def normalize_company_name(value: str) -> str | None:
    """Keep words and digits; never infer that two names are the same entity."""
    if not isinstance(value, str):
        raise TypeError("Company name must be a string")
    normalized = unicodedata.normalize("NFKC", value).casefold()
    normalized = re.sub(r"[^\w]+", " ", normalized, flags=re.UNICODE)
    normalized = " ".join(normalized.split())
    return normalized or None

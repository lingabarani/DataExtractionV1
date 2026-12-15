"""Lossless generic identifier cleanup; source-specific validation is separate."""

from __future__ import annotations

import unicodedata


def normalize_identifier(value: str) -> str | None:
    """Normalize Unicode width and outer whitespace without altering identity."""
    if not isinstance(value, str):
        raise TypeError("Identifier must be a string")
    candidate = unicodedata.normalize("NFKC", value).strip()
    if not candidate or any(unicodedata.category(char).startswith("C") for char in candidate):
        return None
    return candidate

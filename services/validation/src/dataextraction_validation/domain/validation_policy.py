"""Explicit Stage 5 company field requirements; no implicit defaults."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ValidationPolicy:
    required_company_fields: frozenset[str]

    def __post_init__(self) -> None:
        if (
            not isinstance(self.required_company_fields, frozenset)
            or not self.required_company_fields
            or any(not isinstance(name, str) or not name.strip() for name in self.required_company_fields)
        ):
            raise ValueError("Required company fields must be a nonempty immutable set")

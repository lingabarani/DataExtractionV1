"""Candidate taxonomy release references; no activation authority."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


def _required(value: str, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} is required")


@dataclass(frozen=True, slots=True)
class Category:
    category_id: str
    parent_id: str | None

    def __post_init__(self) -> None:
        _required(self.category_id, "category_id")
        if self.parent_id is not None:
            _required(self.parent_id, "parent_id")


@dataclass(frozen=True, slots=True)
class CategoryAlias:
    alias: str
    language: str
    category_id: str
    provenance_ref: str

    def __post_init__(self) -> None:
        for name in ("alias", "language", "category_id", "provenance_ref"):
            _required(getattr(self, name), name)


@dataclass(frozen=True, slots=True)
class TaxonomyReleaseCandidate:
    version: str
    categories: tuple[Category, ...]
    aliases: tuple[CategoryAlias, ...]

    def __post_init__(self) -> None:
        _required(self.version, "version")
        if not isinstance(self.categories, tuple) or not isinstance(self.aliases, tuple):
            raise ValueError("Taxonomy release requires immutable category and alias tuples")
        if any(not isinstance(item, Category) for item in self.categories):
            raise ValueError("Taxonomy release contains invalid categories")
        if any(not isinstance(item, CategoryAlias) for item in self.aliases):
            raise ValueError("Taxonomy release contains invalid aliases")


class TaxonomyIssue(StrEnum):
    DUPLICATE_CATEGORY = "duplicate_category"
    UNKNOWN_PARENT = "unknown_parent"
    CATEGORY_CYCLE = "category_cycle"
    UNKNOWN_ALIAS_TARGET = "unknown_alias_target"
    ALIAS_COLLISION = "alias_collision"


@dataclass(frozen=True, slots=True)
class TaxonomyValidation:
    issues: tuple[TaxonomyIssue, ...]

    @property
    def structurally_valid(self) -> bool:
        return not self.issues

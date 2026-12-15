"""Bounded structural checks for a candidate taxonomy release."""

from __future__ import annotations

import unicodedata
from collections import deque

from dataextraction_enrichment.domain.taxonomy_models import (
    TaxonomyIssue,
    TaxonomyReleaseCandidate,
    TaxonomyValidation,
)


def _alias_key(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def validate_taxonomy_release(
    release: TaxonomyReleaseCandidate,
    *,
    max_categories: int,
    max_aliases: int,
) -> TaxonomyValidation:
    """Check graph and direct aliases; no policy, canary or activation decision."""
    if any(type(limit) is not int or limit < 1 for limit in (max_categories, max_aliases)):
        raise ValueError("Taxonomy limits must be positive integers")
    if len(release.categories) > max_categories or len(release.aliases) > max_aliases:
        raise ValueError("Taxonomy release exceeds configured limits")
    issues: list[TaxonomyIssue] = []
    ids = [category.category_id for category in release.categories]
    if len(ids) != len(set(ids)):
        issues.append(TaxonomyIssue.DUPLICATE_CATEGORY)
    categories = {category.category_id: category for category in release.categories}
    children: dict[str, list[str]] = {category_id: [] for category_id in categories}
    indegree = {category_id: 0 for category_id in categories}
    for category in categories.values():
        if category.parent_id is None:
            continue
        if category.parent_id not in categories:
            issues.append(TaxonomyIssue.UNKNOWN_PARENT)
            continue
        children[category.parent_id].append(category.category_id)
        indegree[category.category_id] += 1
    ready = deque(category_id for category_id, degree in indegree.items() if degree == 0)
    visited = 0
    while ready:
        parent = ready.popleft()
        visited += 1
        for child in children[parent]:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
    if visited != len(categories):
        issues.append(TaxonomyIssue.CATEGORY_CYCLE)
    aliases: dict[tuple[str, str], str] = {}
    for alias in release.aliases:
        if alias.category_id not in categories:
            issues.append(TaxonomyIssue.UNKNOWN_ALIAS_TARGET)
        key = (alias.language.casefold(), _alias_key(alias.alias))
        if key in aliases:
            issues.append(TaxonomyIssue.ALIAS_COLLISION)
        else:
            aliases[key] = alias.category_id
    return TaxonomyValidation(tuple(dict.fromkeys(issues)))

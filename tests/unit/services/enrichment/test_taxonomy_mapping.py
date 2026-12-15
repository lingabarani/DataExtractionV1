"""Candidate taxonomy releases must fail closed on ambiguous structure."""

import pytest

from dataextraction_enrichment.domain.taxonomy_models import (
    Category,
    CategoryAlias,
    TaxonomyIssue,
    TaxonomyReleaseCandidate,
)
from dataextraction_enrichment.taxonomy.hierarchy_resolver import validate_taxonomy_release


def _release(*categories: Category, aliases: tuple[CategoryAlias, ...] = ()) -> TaxonomyReleaseCandidate:
    return TaxonomyReleaseCandidate("draft-1", categories, aliases)


def _validate(release: TaxonomyReleaseCandidate):
    return validate_taxonomy_release(release, max_categories=10, max_aliases=10)


def test_valid_multilingual_hierarchy() -> None:
    release = _release(
        Category("industry", None),
        Category("manufacturing", "industry"),
        aliases=(
            CategoryAlias("Manufacturing", "en", "manufacturing", "ref-1"),
            CategoryAlias("உற்பத்தி", "ta", "manufacturing", "ref-2"),
        ),
    )
    assert _validate(release).structurally_valid


@pytest.mark.parametrize(
    ("release", "issue"),
    [
        (_release(Category("child", "missing")), TaxonomyIssue.UNKNOWN_PARENT),
        (_release(Category("a", "b"), Category("b", "a")), TaxonomyIssue.CATEGORY_CYCLE),
        (_release(Category("a", None), Category("a", None)), TaxonomyIssue.DUPLICATE_CATEGORY),
        (
            _release(Category("a", None), aliases=(CategoryAlias("Alias", "en", "missing", "ref"),)),
            TaxonomyIssue.UNKNOWN_ALIAS_TARGET,
        ),
        (
            _release(
                Category("a", None),
                Category("b", None),
                aliases=(
                    CategoryAlias("  COMPANY  ", "EN", "a", "ref-1"),
                    CategoryAlias("ｃｏｍｐａｎｙ", "en", "b", "ref-2"),
                ),
            ),
            TaxonomyIssue.ALIAS_COLLISION,
        ),
    ],
)
def test_invalid_release_has_explicit_issue(release: TaxonomyReleaseCandidate, issue: TaxonomyIssue) -> None:
    result = _validate(release)
    assert not result.structurally_valid
    assert issue in result.issues


def test_release_bounds_and_immutable_input() -> None:
    with pytest.raises(ValueError, match="immutable"):
        TaxonomyReleaseCandidate("draft-1", [Category("a", None)], ())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="limits"):
        validate_taxonomy_release(_release(Category("a", None)), max_categories=0, max_aliases=10)
    with pytest.raises(ValueError, match="exceeds"):
        validate_taxonomy_release(_release(Category("a", None), Category("b", None)), max_categories=1, max_aliases=10)

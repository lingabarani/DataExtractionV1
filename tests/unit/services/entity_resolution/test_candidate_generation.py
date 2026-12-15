"""Bounded Stage 3 candidate selection; no automatic merge decisions."""

import pytest

from dataextraction_entity_resolution.matching import (
    BlockingKey,
    BlockingKind,
    CandidateRef,
    generate_candidates,
)


def _select(query, keys, blocks, *, max_keys=3, max_block_size=3, max_candidates=3):
    return generate_candidates(
        query,
        frozenset(keys),
        blocks,
        max_keys=max_keys,
        max_block_size=max_block_size,
        max_candidates=max_candidates,
    )


def test_multiple_passes_deduplicate_and_enforce_scope():
    query = CandidateRef("tenant-a", "query")
    same = CandidateRef("tenant-a", "same")
    other = CandidateRef("tenant-a", "other")
    wrong_scope = CandidateRef("tenant-b", "foreign")
    name = BlockingKey(BlockingKind.NAME, "common name")
    registration = BlockingKey(BlockingKind.REGISTRATION, "US:123")

    result = _select(
        query,
        {name, registration},
        {name: [query, same, wrong_scope], registration: [same, other]},
    )
    assert result.candidates == (other, same)
    assert result.deferred_keys == ()


def test_oversized_and_budget_exceeding_blocks_are_deferred_without_truncation():
    query = CandidateRef("tenant-a", "query")
    key_a = BlockingKey(BlockingKind.DOMAIN, "example.com")
    key_b = BlockingKey(BlockingKind.NAME, "common")
    key_c = BlockingKey(BlockingKind.REGISTRATION, "US:123")
    refs = [CandidateRef("tenant-a", f"id-{index}") for index in range(4)]
    result = _select(
        query,
        {key_a, key_b, key_c},
        {key_a: refs[:2], key_b: refs, key_c: refs[2:4]},
        max_block_size=3,
        max_candidates=3,
    )
    assert result.candidates == tuple(refs[:2])
    assert result.deferred_keys == (key_b, key_c)


def test_invalid_limits_and_unbounded_keys_fail_closed():
    query = CandidateRef("tenant-a", "query")
    key = BlockingKey(BlockingKind.NAME, "name")
    with pytest.raises(ValueError, match="positive"):
        _select(query, {key}, {}, max_candidates=0)
    with pytest.raises(ValueError, match="bounded"):
        _select(query, {key, BlockingKey(BlockingKind.DOMAIN, "example.com")}, {}, max_keys=1)
    with pytest.raises(ValueError, match="bounded"):
        generate_candidates(query, {key}, {}, max_keys=1, max_block_size=1, max_candidates=1)
    with pytest.raises(ValueError, match="nonblank"):
        BlockingKey(BlockingKind.NAME, " ")

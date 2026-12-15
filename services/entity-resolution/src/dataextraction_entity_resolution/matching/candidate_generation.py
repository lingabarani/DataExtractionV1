"""Bounded, scope-aware candidate selection from indexed blocking keys."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Mapping, Sequence


class BlockingKind(StrEnum):
    REGISTRATION = "registration"
    SOURCE_IDENTIFIER = "source_identifier"
    DOMAIN = "domain"
    NAME = "name"
    ADDRESS = "address"


@dataclass(frozen=True, slots=True)
class BlockingKey:
    kind: BlockingKind
    value: str

    def __post_init__(self) -> None:
        if not isinstance(self.kind, BlockingKind) or not self.value.strip():
            raise ValueError("Blocking key requires a known kind and nonblank value")


@dataclass(frozen=True, slots=True)
class CandidateRef:
    scope: str
    record_id: str

    def __post_init__(self) -> None:
        if not self.scope.strip() or not self.record_id.strip():
            raise ValueError("Candidate scope and record ID are required")


@dataclass(frozen=True, slots=True)
class CandidateBatch:
    candidates: tuple[CandidateRef, ...]
    deferred_keys: tuple[BlockingKey, ...]


def generate_candidates(
    query: CandidateRef,
    keys: frozenset[BlockingKey],
    blocks: Mapping[BlockingKey, Sequence[CandidateRef]],
    *,
    max_keys: int,
    max_block_size: int,
    max_candidates: int,
) -> CandidateBatch:
    """Select complete small blocks; report every block deferred by a limit.

    The caller supplies indexed blocks and must enforce the same bounds at its
    repository boundary. This function never decides whether candidates merge.
    """
    if min(max_keys, max_block_size, max_candidates) < 1:
        raise ValueError("Candidate limits must be positive")
    if not isinstance(keys, frozenset) or len(keys) > max_keys:
        raise ValueError("Query blocking keys must be a bounded immutable set")
    if any(not isinstance(key, BlockingKey) for key in keys):
        raise ValueError("Query blocking keys must be valid")

    selected: set[CandidateRef] = set()
    deferred: list[BlockingKey] = []
    for key in sorted(keys, key=lambda item: (item.kind.value, item.value)):
        block = blocks.get(key, ())
        if len(block) > max_block_size:
            deferred.append(key)
            continue
        scoped = {record for record in block if record.scope == query.scope and record.record_id != query.record_id}
        if len(selected | scoped) > max_candidates:
            deferred.append(key)
            continue
        selected.update(scoped)
    return CandidateBatch(
        candidates=tuple(sorted(selected, key=lambda item: item.record_id)),
        deferred_keys=tuple(deferred),
    )

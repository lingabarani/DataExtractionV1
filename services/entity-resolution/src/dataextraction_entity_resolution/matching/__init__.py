"""Stage 3 candidate selection interfaces."""

from .candidate_generation import (
    BlockingKey,
    BlockingKind,
    CandidateBatch,
    CandidateRef,
    generate_candidates,
)
from .deterministic_matcher import (
    RegistrationComparison,
    RegistrationEvidence,
    RegistrationOutcome,
    RegistrationSignal,
    compare_registrations,
)

__all__ = [
    "BlockingKey",
    "BlockingKind",
    "CandidateBatch",
    "CandidateRef",
    "generate_candidates",
    "RegistrationComparison",
    "RegistrationEvidence",
    "RegistrationOutcome",
    "RegistrationSignal",
    "compare_registrations",
]

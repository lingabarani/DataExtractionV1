"""Evidence-linked Stage 2 candidate claims, never master facts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


@dataclass(frozen=True, slots=True)
class ObservationRef:
    scope: str
    observation_id: str
    source_id: str
    source_policy_version: str
    observation_hash: str
    artifact_ref: str
    artifact_checksum: str

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (
                self.scope,
                self.observation_id,
                self.source_id,
                self.source_policy_version,
                self.artifact_ref,
            )
        ):
            raise ValueError("Observation reference requires source and policy provenance")
        for value in (self.observation_hash, self.artifact_checksum):
            if not isinstance(value, str) or len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
                raise ValueError("Observation and artifact hashes must be lowercase SHA-256")


@dataclass(frozen=True, slots=True)
class CandidateClaim:
    observation: ObservationRef
    evidence_path: str
    field_name: str
    original_value: str
    extraction_method: str

    def __post_init__(self) -> None:
        if not isinstance(self.observation, ObservationRef):
            raise ValueError("Candidate claim requires an observation reference")
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (
                self.evidence_path,
                self.field_name,
                self.original_value,
                self.extraction_method,
            )
        ):
            raise ValueError("Candidate claims require nonblank provenance and value")


class ExtractionIssue(StrEnum):
    INVALID_UTF8 = "invalid_utf8"
    MALFORMED_JSONLD = "malformed_jsonld"
    NO_ORGANIZATION_CANDIDATE = "no_organization_candidate"


@dataclass(frozen=True, slots=True)
class ExtractionResult:
    claims: tuple[CandidateClaim, ...]
    issues: tuple[ExtractionIssue, ...]

    def __post_init__(self) -> None:
        if any(not isinstance(claim, CandidateClaim) for claim in self.claims):
            raise ValueError("Extraction result contains an invalid claim")
        if any(not isinstance(issue, ExtractionIssue) for issue in self.issues):
            raise ValueError("Extraction result contains an invalid issue")
        if self.issues and self.claims:
            raise ValueError("Unresolved extraction issues cannot carry downstream claims")

"""End-to-end Stage 3 Entity Resolution & Deduplication service."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.agents.stage_3_identity.blocking import (
    NormalizedEntityCandidate,
    build_candidate_from_observations,
)
from packages.agents.stage_3_identity.clustering import (
    ResolvedEntityCluster,
    cluster_entities,
)
from packages.agents.stage_3_identity.splink_matcher import SplinkEntityMatcher
from packages.core.config import REPO_ROOT
from packages.core.logging import get_logger
from packages.database.models import (
    CanonicalOrganization,
    EnrichedCompanyObservation,
    RawObservation,
)
from packages.database.repositories import (
    AuditProvenanceRepository,
    IdentityResolutionRepository,
)

STAGE3_RESOLUTION_VERSION = "3.0.0"

_logger = get_logger("packages.agents.stage_3_identity.pipeline")


@dataclass(frozen=True)
class Stage3ResolutionSummary:
    """Summary metrics emitted by a Stage 3 entity resolution batch."""

    run_id: str
    resolution_version: str
    observations_evaluated: int
    canonical_organizations_count: int
    cross_source_clusters_count: int
    matched_edges_count: int
    artifact_uri: str | None


class Stage3ResolutionService:
    """Executes cross-source normalization, blocking, Splink+RapidFuzz matching, and clustering."""

    def __init__(
        self,
        *,
        matcher: SplinkEntityMatcher | None = None,
        staging_root: Path | None = None,
        resolution_version: str = STAGE3_RESOLUTION_VERSION,
    ) -> None:
        self._matcher = matcher or SplinkEntityMatcher()
        base_staging = (staging_root or (REPO_ROOT / "data" / "staging")).resolve()
        self._identity_dir = (base_staging / "identity").resolve()
        self._identity_dir.mkdir(parents=True, exist_ok=True)
        self.resolution_version = resolution_version

    def _load_candidates(
        self,
        session: Session,
        *,
        observation_ids: list[UUID] | None = None,
        limit: int = 500,
    ) -> list[NormalizedEntityCandidate]:
        stmt = select(RawObservation).order_by(RawObservation.collected_at.asc()).limit(limit)
        if observation_ids is not None:
            if not observation_ids:
                return []
            stmt = select(RawObservation).where(RawObservation.id.in_(observation_ids))

        raw_rows = list(session.scalars(stmt).all())
        if not raw_rows:
            return []

        obs_ids = [r.id for r in raw_rows]
        enr_rows = list(
            session.scalars(
                select(EnrichedCompanyObservation)
                .where(EnrichedCompanyObservation.observation_id.in_(obs_ids))
                .order_by(EnrichedCompanyObservation.created_at.desc())
            ).all()
        )
        latest_enriched: dict[UUID, EnrichedCompanyObservation] = {}
        for enr in enr_rows:
            latest_enriched.setdefault(enr.observation_id, enr)

        return [
            build_candidate_from_observations(obs, latest_enriched.get(obs.id))
            for obs in raw_rows
        ]

    def _persist_staging_snapshot(
        self,
        *,
        run_id: str,
        clusters: list[ResolvedEntityCluster],
    ) -> str:
        safe_run = run_id.replace("/", "_")
        out_file = self._identity_dir / f"{safe_run}.json"
        payload = {
            "run_id": run_id,
            "resolution_version": self.resolution_version,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "clusters": [
                {
                    "canonical_org_id": cl.canonical_org_id,
                    "canonical_name": cl.canonical_name,
                    "primary_domain": cl.primary_domain,
                    "normalized_phone": cl.normalized_phone,
                    "country_code": cl.country_code,
                    "state_code": cl.state_code,
                    "source_count": len(cl.members),
                    "confidence_score": cl.confidence_score,
                    "members": [
                        {
                            "observation_id": str(m.observation_id),
                            "source_key": m.source_key,
                            "source_channel": m.source_channel,
                            "external_record_id": m.external_record_id,
                        }
                        for m in cl.members
                    ],
                }
                for cl in clusters
            ],
        }
        out_file.write_bytes(json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8"))
        return out_file.as_uri()

    def resolve_entities(
        self,
        session: Session,
        *,
        run_id: str,
        observation_ids: list[UUID] | None = None,
        limit: int = 500,
    ) -> Stage3ResolutionSummary:
        """Resolve cross-source observations into canonical organizations with merge history."""
        candidates = self._load_candidates(
            session,
            observation_ids=observation_ids,
            limit=limit,
        )
        if not candidates:
            return Stage3ResolutionSummary(
                run_id=run_id,
                resolution_version=self.resolution_version,
                observations_evaluated=0,
                canonical_organizations_count=0,
                cross_source_clusters_count=0,
                matched_edges_count=0,
                artifact_uri=None,
            )

        edges = self._matcher.match_candidates(candidates)
        clusters = cluster_entities(candidates, edges)

        repo = IdentityResolutionRepository(session)
        audit_repo = AuditProvenanceRepository(session)
        cross_source_clusters = 0

        for cluster in clusters:
            canon_org = repo.create_canonical_org(
                canonical_org_id=cluster.canonical_org_id,
                canonical_name=cluster.canonical_name,
                normalized_name=cluster.normalized_name,
                primary_domain=cluster.primary_domain,
                normalized_phone=cluster.normalized_phone,
                country_code=cluster.country_code,
                state_code=cluster.state_code,
                city=cluster.city,
                postal_code=cluster.postal_code,
                normalized_address=cluster.normalized_address,
                primary_industry=cluster.primary_industry,
                taxonomy_code=cluster.taxonomy_code,
                source_count=len(cluster.members),
                confidence_score=cluster.confidence_score,
                resolution_version=self.resolution_version,
                attributes_json=cluster.attributes_json,
            )

            channels = {m.source_channel for m in cluster.members}
            if len(channels) > 1 or len(cluster.members) > 1:
                cross_source_clusters += 1

            edge_evidence = [
                {
                    "left_id": e.left_id,
                    "right_id": e.right_id,
                    "splink_probability": e.splink_probability,
                    "rapidfuzz_score": e.rapidfuzz_score,
                    "combined_score": e.combined_score,
                    "blocking_keys": list(e.blocking_keys),
                }
                for e in cluster.edges
            ]

            for member in cluster.members:
                method = "splink+rapidfuzz" if len(cluster.members) > 1 else "singleton"
                repo.link_observation(
                    canonical_org_uuid=canon_org.id,
                    observation_id=member.observation_id,
                    enriched_observation_id=member.enriched_observation_id,
                    source_id=member.source_id,
                    source_key=member.source_key,
                    source_channel=member.source_channel,
                    external_record_id=member.external_record_id,
                    match_score=cluster.confidence_score,
                    match_method=method,
                    reason=f"stage3_cluster ({method})",
                    evidence_json={
                        "run_id": run_id,
                        "edges": edge_evidence,
                    },
                )
                audit_repo.record_provenance(
                    entity_type="canonical_organization",
                    entity_id=canon_org.canonical_org_id,
                    field_name="identity_link",
                    source_key=member.source_key,
                    observation_id=member.observation_id,
                    extraction_version=self.resolution_version,
                    confidence=cluster.confidence_score,
                )

        artifact_uri = self._persist_staging_snapshot(run_id=run_id, clusters=clusters)
        _logger.info(
            "Stage 3 entity resolution complete",
            extra={
                "run_id": run_id,
                "metadata": {
                    "observations": len(candidates),
                    "clusters": len(clusters),
                    "cross_source": cross_source_clusters,
                    "edges": len(edges),
                },
            },
        )
        return Stage3ResolutionSummary(
            run_id=run_id,
            resolution_version=self.resolution_version,
            observations_evaluated=len(candidates),
            canonical_organizations_count=len(clusters),
            cross_source_clusters_count=cross_source_clusters,
            matched_edges_count=len(edges),
            artifact_uri=artifact_uri,
        )

    def merge_canonical_organizations(
        self,
        session: Session,
        *,
        source_org_uuid: UUID,
        target_org_uuid: UUID,
        reason: str,
        actor: str = "operator",
    ) -> CanonicalOrganization:
        """Manually merge two canonical organizations while preserving all source links."""
        repo = IdentityResolutionRepository(session)
        merged = repo.merge_organizations(
            source_org_uuid=source_org_uuid,
            target_org_uuid=target_org_uuid,
            reason=reason,
            actor=actor,
        )
        AuditProvenanceRepository(session).record_event(
            actor=actor,
            action="identity.merge",
            resource_type="canonical_organization",
            resource_id=merged.canonical_org_id,
            metadata_json={"source_org_uuid": str(source_org_uuid), "reason": reason},
        )
        return merged

    def unmerge_source_observation(
        self,
        session: Session,
        *,
        observation_id: UUID,
        reason: str,
        actor: str = "operator",
    ) -> tuple[CanonicalOrganization, CanonicalOrganization]:
        """Losslessly split an observation out of a merged cluster into its own canonical org."""
        repo = IdentityResolutionRepository(session)
        old_org, new_org = repo.unmerge_observation(
            observation_id=observation_id,
            reason=reason,
            actor=actor,
        )
        AuditProvenanceRepository(session).record_event(
            actor=actor,
            action="identity.unmerge",
            resource_type="canonical_organization",
            resource_id=new_org.canonical_org_id,
            metadata_json={
                "old_canonical_org_id": old_org.canonical_org_id,
                "observation_id": str(observation_id),
                "reason": reason,
            },
        )
        return old_org, new_org

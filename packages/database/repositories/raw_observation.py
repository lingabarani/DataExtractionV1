"""Repository for immutable raw observations isolated by source channel."""

from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import UUID

from sqlalchemy import select

from packages.database.models.raw_observation import RawObservation
from packages.database.repositories.base import BaseRepository


class RawObservationRepository(BaseRepository[RawObservation]):
    """Append-only raw observation storage preserving source provenance."""

    model = RawObservation

    @staticmethod
    def compute_payload_sha256(payload: dict[str, Any]) -> str:
        """Compute deterministic SHA-256 hex digest for canonical JSON payload."""
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def append_observation(
        self,
        *,
        source_id: UUID,
        source_key: str,
        source_channel: str,
        run_id: str,
        external_record_id: str,
        payload_json: dict[str, Any],
        country_code: str | None = None,
        state_code: str | None = None,
        raw_storage_uri: str | None = None,
    ) -> tuple[RawObservation, bool]:
        """Insert a raw observation idempotently; returns (record, created)."""
        digest = self.compute_payload_sha256(payload_json)
        stmt = select(RawObservation).where(
            RawObservation.source_key == source_key,
            RawObservation.external_record_id == external_record_id,
            RawObservation.payload_sha256 == digest,
        )
        existing = self.session.scalar(stmt)
        if existing is not None:
            return existing, False

        obs = RawObservation(
            source_id=source_id,
            source_key=source_key,
            source_channel=source_channel,
            run_id=run_id,
            external_record_id=external_record_id,
            country_code=country_code,
            state_code=state_code,
            payload_sha256=digest,
            payload_json=dict(payload_json),
            raw_storage_uri=raw_storage_uri,
        )
        return self.add(obs), True

    def list_by_source(
        self,
        source_key: str,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RawObservation]:
        stmt = (
            select(RawObservation)
            .where(RawObservation.source_key == source_key)
            .order_by(RawObservation.collected_at.desc())
            .offset(offset)
            .limit(limit)
        )
        return list(self.session.scalars(stmt).all())

    def list_by_channel(
        self,
        source_channel: str,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RawObservation]:
        stmt = (
            select(RawObservation)
            .where(RawObservation.source_channel == source_channel)
            .order_by(RawObservation.collected_at.desc())
            .offset(offset)
            .limit(limit)
        )
        return list(self.session.scalars(stmt).all())

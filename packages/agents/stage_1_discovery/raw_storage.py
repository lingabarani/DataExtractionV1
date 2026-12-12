"""Channel-isolated immutable raw persistence helper for Stage 1 sources."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import (
    DiscoveryPageResult,
    SourceChannel,
)
from packages.core.config import REPO_ROOT
from packages.core.exceptions import StorageError, ValidationError
from packages.database.repositories import RawObservationRepository
from packages.integrations.minio import ObjectStorageClient

_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_path_segment(raw: str) -> str:
    cleaned = _SAFE_SEGMENT_RE.sub("_", raw.strip()).strip("._")
    return cleaned or "default"


@dataclass(frozen=True)
class RawPagePersistenceResult:
    """Audit summary of raw persistence for one collected page."""

    artifact_uri: str
    local_file_path: Path
    inserted_count: int
    duplicate_count: int
    total_records: int


class ChannelRawPersistence:
    """Persists raw source responses strictly inside channel-isolated filesystem/object trees."""

    def __init__(
        self,
        *,
        channel: SourceChannel,
        channel_folder_name: str,
        raw_root: Path | None = None,
        object_store: ObjectStorageClient | None = None,
        mirror_to_object_store: bool = False,
    ) -> None:
        self.channel = channel
        self.channel_folder_name = _safe_path_segment(channel_folder_name)
        base_root = (raw_root or (REPO_ROOT / "data" / "raw")).resolve()
        self.channel_dir = (base_root / self.channel_folder_name).resolve()
        if not self.channel_dir.is_relative_to(base_root):
            raise ValidationError("Invalid raw storage directory hierarchy")
        self.channel_dir.mkdir(parents=True, exist_ok=True)
        self._object_store = object_store
        self._mirror_to_object_store = mirror_to_object_store

    def persist_page(
        self,
        session: Session,
        *,
        source_id: UUID,
        source_key: str,
        run_id: str,
        page: DiscoveryPageResult,
    ) -> RawPagePersistenceResult:
        """Write raw page JSONL artifact cleanly and append deduplicated DB observations."""
        safe_source = _safe_path_segment(source_key)
        safe_run = _safe_path_segment(run_id)
        target_dir = (self.channel_dir / safe_source / safe_run).resolve()
        if not target_dir.is_relative_to(self.channel_dir):
            raise StorageError("Path traversal prevented in raw artifact persistence")
        target_dir.mkdir(parents=True, exist_ok=True)

        file_path = target_dir / f"page_{page.page_number:04d}.jsonl"
        envelope_lines: list[str] = [
            json.dumps(
                {
                    "record_type": "response_envelope",
                    "channel": self.channel.value,
                    "source_key": source_key,
                    "run_id": run_id,
                    "page_number": page.page_number,
                    "captured_at": datetime.now(timezone.utc).isoformat(),
                    "response": page.raw_response_payload,
                },
                sort_keys=True,
                ensure_ascii=False,
            )
        ]
        for rec in page.records:
            if rec.source_channel != self.channel.value:
                raise ValidationError(
                    f"Channel isolation violation: expected {self.channel.value!r}, "
                    f"received record with {rec.source_channel!r}"
                )
            envelope_lines.append(
                json.dumps(
                    {
                        "record_type": "listing",
                        "external_record_id": rec.external_record_id,
                        "source_key": rec.source_key,
                        "source_channel": rec.source_channel,
                        "country_code": rec.country_code,
                        "state_code": rec.state_code,
                        "collected_at": rec.collected_at.isoformat(),
                        "extracted_fields": rec.extracted_fields,
                        "raw_payload": rec.raw_payload,
                    },
                    sort_keys=True,
                    ensure_ascii=False,
                )
            )

        payload_bytes = ("\n".join(envelope_lines) + "\n").encode("utf-8")
        if not file_path.exists():
            file_path.write_bytes(payload_bytes)

        artifact_uri = file_path.as_uri()
        if self._mirror_to_object_store and self._object_store is not None:
            object_key = (
                f"raw/{self.channel_folder_name}/{safe_source}/{safe_run}/"
                f"page_{page.page_number:04d}.jsonl"
            )
            artifact_uri = self._object_store.put_bytes(object_key, payload_bytes)

        repo = RawObservationRepository(session)
        inserted = 0
        duplicates = 0
        for rec in page.records:
            stored_payload = {
                "raw": rec.raw_payload,
                "extracted": rec.extracted_fields,
            }
            _obs, created = repo.append_observation(
                source_id=source_id,
                source_key=source_key,
                source_channel=self.channel.value,
                run_id=run_id,
                external_record_id=rec.external_record_id,
                payload_json=stored_payload,
                country_code=rec.country_code,
                state_code=rec.state_code,
                raw_storage_uri=artifact_uri,
            )
            if created:
                inserted += 1
            else:
                duplicates += 1

        return RawPagePersistenceResult(
            artifact_uri=artifact_uri,
            local_file_path=file_path,
            inserted_count=inserted,
            duplicate_count=duplicates,
            total_records=len(page.records),
        )

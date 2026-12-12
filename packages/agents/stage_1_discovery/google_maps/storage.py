"""Dedicated raw storage layer strictly isolated to the Google Maps channel."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import SourceChannel
from packages.agents.stage_1_discovery.raw_storage import ChannelRawPersistence, _safe_path_segment
from packages.core.exceptions import StorageError
from packages.database.repositories import RawObservationRepository
from packages.integrations.minio import ObjectStorageClient


class GoogleMapsRawStore(ChannelRawPersistence):
    """Stores immutable Google Maps raw responses strictly inside data/raw/google_maps."""

    def __init__(
        self,
        *,
        raw_root: Path | None = None,
        object_store: ObjectStorageClient | None = None,
        mirror_to_object_store: bool = False,
    ) -> None:
        super().__init__(
            channel=SourceChannel.GOOGLE_MAPS,
            channel_folder_name="google_maps",
            raw_root=raw_root,
            object_store=object_store,
            mirror_to_object_store=mirror_to_object_store,
        )

    def persist_deep_payload(
        self,
        session: Session,
        *,
        source_id: UUID,
        source_key: str,
        run_id: str,
        place_id: str,
        section: str,
        raw_payload: dict[str, Any] | str,
        country_code: str | None = None,
        state_code: str | None = None,
        page_number: int = 1,
    ) -> tuple[UUID, str]:
        """Persist raw deep detail/reviews JSONL response and append raw_observation BEFORE parsing."""
        safe_source = _safe_path_segment(source_key)
        safe_run = _safe_path_segment(run_id)
        safe_section = _safe_path_segment(section)
        safe_place = _safe_path_segment(place_id)

        target_dir = (self.channel_dir / safe_source / safe_run / "deep").resolve()
        if not target_dir.is_relative_to(self.channel_dir):
            raise StorageError("Path traversal prevented in deep raw artifact persistence")
        target_dir.mkdir(parents=True, exist_ok=True)

        file_path = target_dir / f"{safe_section}_{safe_place}_p{page_number:04d}.jsonl"
        envelope = {
            "record_type": f"google_maps_{safe_section}",
            "channel": self.channel.value,
            "source_key": source_key,
            "run_id": run_id,
            "place_id": place_id,
            "section": section,
            "page_number": page_number,
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "payload": raw_payload,
        }
        payload_bytes = (
            json.dumps(envelope, sort_keys=True, ensure_ascii=False) + "\n"
        ).encode("utf-8")
        if not file_path.exists():
            file_path.write_bytes(payload_bytes)
        else:
            with file_path.open("ab") as fh:
                fh.write(payload_bytes)

        artifact_uri = file_path.as_uri()
        if self._mirror_to_object_store and self._object_store is not None:
            object_key = (
                f"raw/{self.channel_folder_name}/{safe_source}/{safe_run}/deep/"
                f"{safe_section}_{safe_place}_p{page_number:04d}.jsonl"
            )
            artifact_uri = self._object_store.put_bytes(object_key, payload_bytes)

        repo = RawObservationRepository(session)
        stored_json: dict[str, Any] = (
            dict(raw_payload)
            if isinstance(raw_payload, dict)
            else {"raw_text": raw_payload}
        )
        obs, _created = repo.append_observation(
            source_id=source_id,
            source_key=source_key,
            source_channel=self.channel.value,
            run_id=run_id,
            external_record_id=f"{place_id}:{safe_section}:p{page_number}",
            payload_json=stored_json,
            country_code=country_code,
            state_code=state_code,
            raw_storage_uri=artifact_uri,
        )
        return obs.id, artifact_uri

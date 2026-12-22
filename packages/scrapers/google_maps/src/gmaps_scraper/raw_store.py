"""
Path-traversal-guarded raw-first JSONL evidence store for Google Maps Stage 1.
Adapted from dev/roshan `packages/agents/stage_1_discovery/google_maps/storage.py`.
Persists immutable raw response bytes BEFORE parsing with canonical SHA-256.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Tuple


def _safe_segment(value: str) -> str:
    cleaned = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in str(value).strip())
    if not cleaned:
        raise ValueError("Storage path segment must not be empty")
    return cleaned[:100]


class GoogleMapsRawStore:
    """Append-only raw-first JSONL store isolated under `<base_dir>/google_maps`."""

    def __init__(self, base_dir: str | Path = "data/raw") -> None:
        self.root = (Path(base_dir).resolve() / "google_maps").resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def persist_raw_payload(
        self,
        *,
        run_id: str,
        section: str,
        external_id: str,
        payload: Any,
        http_status: int = 200,
    ) -> Tuple[str, str]:
        """
        Writes one raw payload line atomically under `self.root` and returns
        `(artifact_ref_path, payload_sha256)`.
        """
        raw_bytes = (
            payload
            if isinstance(payload, bytes)
            else (
                payload.encode("utf-8")
                if isinstance(payload, str)
                else json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False).encode("utf-8")
            )
        )
        digest = hashlib.sha256(raw_bytes).hexdigest()

        run_dir = (self.root / _safe_segment(run_id)).resolve()
        if not run_dir.is_relative_to(self.root):
            raise ValueError("Path traversal detected in GoogleMapsRawStore run_id")
        run_dir.mkdir(parents=True, exist_ok=True)

        target = (run_dir / f"{_safe_segment(section)}.jsonl").resolve()
        if not target.is_relative_to(run_dir):
            raise ValueError("Path traversal detected in GoogleMapsRawStore section")

        envelope: Dict[str, Any] = {
            "run_id": run_id,
            "section": section,
            "external_id": external_id,
            "http_status": http_status,
            "payload_sha256": digest,
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "payload": payload if isinstance(payload, (dict, list, str)) else raw_bytes.decode("utf-8", errors="replace"),
        }
        line = json.dumps(envelope, ensure_ascii=False, default=str) + "\n"
        with target.open("a", encoding="utf-8") as fh:
            fh.write(line)
        return str(target), digest


__all__ = ["GoogleMapsRawStore"]

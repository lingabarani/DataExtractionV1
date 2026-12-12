"""Tenant-isolated Lead Management and CSV/JSON/Parquet Export generation."""

from __future__ import annotations

import csv
import hashlib
import io
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from packages.agents.stage_7_serving.search_service import (
    CompanySearchParams,
    PostgresSearchService,
)
from packages.core.config import REPO_ROOT
from packages.core.exceptions import ValidationError
from packages.database.models import DataExportJob
from packages.database.repositories import AuditProvenanceRepository, ServingProjectionRepository


def _safe_tenant_segment(tenant_id: str) -> str:
    cleaned = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in tenant_id.strip())
    if not cleaned:
        raise ValidationError("tenant_id is required for tenant-isolated operations")
    return cleaned


@dataclass(frozen=True)
class ExportGenerationResult:
    """Generated tenant-isolated export file summary."""

    job: DataExportJob
    file_path: Path


class LeadAndExportService:
    """Manages tenant-isolated lead lists and dataset exports under data/exports/."""

    def __init__(
        self,
        *,
        search_service: PostgresSearchService | None = None,
        exports_root: Path | None = None,
    ) -> None:
        self._search = search_service or PostgresSearchService()
        self._exports_root = (exports_root or (REPO_ROOT / "data" / "exports")).resolve()
        self._exports_root.mkdir(parents=True, exist_ok=True)

    def add_company_to_lead_list(
        self,
        session: Session,
        *,
        tenant_id: str,
        list_id: UUID,
        canonical_org_id: str,
        lead_status: str = "new",
        notes: str | None = None,
    ) -> dict[str, Any]:
        repo = ServingProjectionRepository(session)
        lead_list = repo.get_lead_list_for_tenant(list_id, tenant_id=tenant_id)
        if lead_list is None:
            raise ValidationError("Lead list not found for tenant")
        company = repo.get_visible_company_by_id(canonical_org_id, tenant_id=tenant_id)
        if company is None:
            raise ValidationError("Company not found or not accessible for tenant")

        item = repo.add_lead_item(
            lead_list_id=lead_list.id,
            tenant_id=tenant_id,
            canonical_org_id=company.canonical_org_id,
            company_name=company.canonical_name,
            lead_status=lead_status,
            notes=notes,
        )
        return {
            "id": str(item.id),
            "lead_list_id": str(item.lead_list_id),
            "canonical_org_id": item.canonical_org_id,
            "company_name": item.company_name,
            "lead_status": item.lead_status,
            "notes": item.notes,
        }

    def create_export(
        self,
        session: Session,
        *,
        tenant_id: str,
        export_format: str,
        search_params: CompanySearchParams,
    ) -> ExportGenerationResult:
        fmt = export_format.strip().lower()
        if fmt not in {"csv", "json", "parquet"}:
            raise ValidationError(f"Unsupported export format: {export_format}")

        safe_tenant = _safe_tenant_segment(tenant_id)
        tenant_dir = (self._exports_root / safe_tenant).resolve()
        if not tenant_dir.is_relative_to(self._exports_root):
            raise ValidationError("Invalid tenant export directory")
        tenant_dir.mkdir(parents=True, exist_ok=True)

        search_page = self._search.search_companies(
            session,
            CompanySearchParams(
                query=search_params.query,
                fuzzy=search_params.fuzzy,
                country_code=search_params.country_code,
                state_code=search_params.state_code,
                city=search_params.city,
                taxonomy_code=search_params.taxonomy_code,
                min_quality_score=search_params.min_quality_score,
                limit=min(search_params.limit, 500),
                offset=0,
            ),
            tenant_id=tenant_id,
        )
        rows: list[dict[str, Any]] = list(search_page["items"])

        if fmt == "json":
            payload_bytes = json.dumps(rows, indent=2, default=str).encode("utf-8")
        elif fmt == "csv":
            sbuf = io.StringIO()
            cols = [
                "canonical_org_id",
                "canonical_name",
                "primary_domain",
                "normalized_phone",
                "country_code",
                "state_code",
                "city",
                "postal_code",
                "primary_industry",
                "taxonomy_code",
                "quality_score",
                "approved_contacts_count",
                "publication_version",
            ]
            writer = csv.DictWriter(sbuf, fieldnames=cols, extrasaction="ignore")
            writer.writeheader()
            for r in rows:
                writer.writerow(r)
            payload_bytes = sbuf.getvalue().encode("utf-8")
        else:
            schema = pa.schema(
                [
                    ("canonical_org_id", pa.string()),
                    ("canonical_name", pa.string()),
                    ("primary_domain", pa.string()),
                    ("normalized_phone", pa.string()),
                    ("country_code", pa.string()),
                    ("state_code", pa.string()),
                    ("city", pa.string()),
                    ("primary_industry", pa.string()),
                    ("taxonomy_code", pa.string()),
                    ("quality_score", pa.float64()),
                    ("approved_contacts_count", pa.int64()),
                ]
            )
            pq_rows = [
                {
                    "canonical_org_id": r["canonical_org_id"],
                    "canonical_name": r["canonical_name"],
                    "primary_domain": r.get("primary_domain"),
                    "normalized_phone": r.get("normalized_phone"),
                    "country_code": r.get("country_code"),
                    "state_code": r.get("state_code"),
                    "city": r.get("city"),
                    "primary_industry": r.get("primary_industry"),
                    "taxonomy_code": r.get("taxonomy_code"),
                    "quality_score": float(r.get("quality_score", 0.0)),
                    "approved_contacts_count": int(r.get("approved_contacts_count", 0)),
                }
                for r in rows
            ]
            bbuf = io.BytesIO()
            pq.write_table(pa.Table.from_pylist(pq_rows, schema=schema), bbuf, compression="snappy")
            payload_bytes = bbuf.getvalue()

        digest = hashlib.sha256(payload_bytes).hexdigest()
        filename = f"companies_{digest[:12]}.{fmt}"
        out_path = tenant_dir / filename
        out_path.write_bytes(payload_bytes)

        job = ServingProjectionRepository(session).create_export_job(
            tenant_id=tenant_id,
            export_format=fmt,
            row_count=len(rows),
            file_path=str(out_path),
            sha256=digest,
            filter_json={
                "query": search_params.query,
                "country_code": search_params.country_code,
                "state_code": search_params.state_code,
                "min_quality_score": search_params.min_quality_score,
            },
        )
        AuditProvenanceRepository(session).record_event(
            actor=f"tenant:{tenant_id}",
            action="dataset_exported",
            resource_type="data_export",
            resource_id=str(job.id),
            tenant_id=tenant_id,
            metadata_json={"format": fmt, "row_count": len(rows), "sha256": digest},
        )
        return ExportGenerationResult(job=job, file_path=out_path)

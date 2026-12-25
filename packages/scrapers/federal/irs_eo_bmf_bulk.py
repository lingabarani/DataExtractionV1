"""
DataExtraction — IRS Exempt Organizations Business Master File (EO BMF) Bulk Loader
==================================================================================
Supports official IRS regional bulk CSVs (eo1..eo4) and state CSVs (e.g., eo_dc.csv)
via UnifiedBulkDownloader + constant-memory streaming ingestion into
`staging_dataextraction.staging_companies`.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any, Dict, List, Optional

from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
from packages.database.repositories.staging_writer import bulk_upsert_staging_records

IRS_EO_BMF_REGIONAL_URLS: Dict[str, str] = {
    "eo1": "https://www.irs.gov/pub/irs-soi/eo1.csv",
    "eo2": "https://www.irs.gov/pub/irs-soi/eo2.csv",
    "eo3": "https://www.irs.gov/pub/irs-soi/eo3.csv",
    "eo4": "https://www.irs.gov/pub/irs-soi/eo4.csv",
}


def stream_irs_eo_bmf_to_pg(
    conn: Any,
    csv_path: Path,
    *,
    batch_size: int = 500,
    limit: Optional[int] = None,
) -> Dict[str, int]:
    """Streams an IRS EO BMF CSV into `staging_dataextraction.staging_companies`."""
    total_read = 0
    persisted = 0
    skipped = 0
    batch: List[Dict[str, Any]] = []

    with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            if limit is not None and persisted + len(batch) >= limit:
                break
            total_read += 1
            ein = (row.get("EIN") or "").strip()
            name = (row.get("NAME") or "").strip()
            if not ein or not name:
                skipped += 1
                continue

            status_code = (row.get("STATUS") or "").strip()
            ntee = (row.get("NTEE_CD") or "").strip() or None
            batch.append(
                {
                    "id": f"irs_{ein}",
                    "company_id": f"irs_{ein}",
                    "name": name,
                    "legal_name": name,
                    "ein": ein,
                    "city": (row.get("CITY") or "").strip() or None,
                    "state_code": (row.get("STATE") or "").strip() or None,
                    "zip_code": (row.get("ZIP") or "").strip() or None,
                    "country": "United States",
                    "industry": f"Nonprofit (NTEE {ntee})" if ntee else "Nonprofit Organization",
                    "company_quality_score": 80,
                    "raw_payload": {
                        "ein": ein,
                        "ntee_code": ntee,
                        "irs_status": status_code,
                        "classification": (row.get("CLASSIFICATION") or "").strip() or None,
                        "subsection": (row.get("SUBSECTION") or "").strip() or None,
                    },
                }
            )
            if len(batch) >= batch_size:
                with conn.cursor() as cur:
                    n_comp, _ = bulk_upsert_staging_records(cur, batch, source="IRS_EO_BMF")
                conn.commit()
                persisted += n_comp
                batch.clear()

    if batch:
        with conn.cursor() as cur:
            n_comp, _ = bulk_upsert_staging_records(cur, batch, source="IRS_EO_BMF")
        conn.commit()
        persisted += n_comp
        batch.clear()

    return {"total_read": total_read, "persisted": persisted, "skipped": skipped}

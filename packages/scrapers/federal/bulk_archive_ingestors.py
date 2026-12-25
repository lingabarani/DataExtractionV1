"""
DataExtraction — Streaming Bulk Archive Ingestors (SEC EDGAR, CMS NPPES, GLEIF)
===============================================================================
Constant-memory streaming parsers + batch PostgreSQL writers for:
  1. SEC EDGAR `submissions.zip` (CIK*.json members)
  2. CMS NPPES `npidata_pfile_*.csv` inside ZIP (org-only filtering & deactivation handling)
  3. GLEIF Golden Copy CSV/ZIP & JSON:API delta files
"""

from __future__ import annotations

import csv
import io
import json
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from packages.infrastructure.bulk_downloader import safe_validate_zip
from packages.database.repositories.staging_writer import bulk_upsert_staging_records


def stream_sec_submissions_zip_to_pg(
    conn: Any,
    zip_path: Path,
    *,
    batch_size: int = 500,
    limit: Optional[int] = None,
) -> Dict[str, int]:
    """Streams `CIK*.json` members from SEC `submissions.zip` into `staging_companies`."""
    safe_validate_zip(zip_path)
    read_count = 0
    persisted = 0
    skipped = 0
    batch: List[Dict[str, Any]] = []

    with zipfile.ZipFile(zip_path, "r") as zf:
        for name in zf.namelist():
            if not name.upper().endswith(".JSON") or "CIK" not in name.upper():
                continue
            if limit is not None and persisted + len(batch) >= limit:
                break
            read_count += 1
            with zf.open(name, "r") as fh:
                try:
                    data = json.load(fh)
                except Exception:
                    skipped += 1
                    continue
            cik = str(data.get("cik") or "").strip().zfill(10)
            comp_name = (data.get("name") or "").strip()
            if not cik.strip("0") or not comp_name:
                skipped += 1
                continue
            biz_addr = ((data.get("addresses") or {}).get("business")) or {}
            sic = str(data.get("sic") or "").strip() or None
            batch.append(
                {
                    "id": f"sec_{cik}",
                    "company_id": f"sec_{cik}",
                    "name": comp_name,
                    "legal_name": comp_name,
                    "cik": cik,
                    "ein": (data.get("ein") or "").strip() or None,
                    "city": biz_addr.get("city"),
                    "state_code": biz_addr.get("stateOrCountry"),
                    "zip_code": biz_addr.get("zipCode"),
                    "country": "United States",
                    "industry": data.get("sicDescription") or "Public Company",
                    "company_quality_score": 90,
                    "raw_payload": {
                        "cik": cik,
                        "tickers": data.get("tickers") or [],
                        "classification_system": "SIC" if sic else None,
                        "classification_code": sic,
                        "state_of_incorporation": data.get("stateOfIncorporation"),
                        "entity_type": data.get("entityType"),
                    },
                }
            )
            if len(batch) >= batch_size:
                with conn.cursor() as cur:
                    n, _ = bulk_upsert_staging_records(cur, batch, source="SEC_EDGAR")
                conn.commit()
                persisted += n
                batch.clear()

    if batch:
        with conn.cursor() as cur:
            n, _ = bulk_upsert_staging_records(cur, batch, source="SEC_EDGAR")
        conn.commit()
        persisted += n
        batch.clear()

    return {"read": read_count, "persisted": persisted, "skipped": skipped}


def stream_cms_nppes_zip_to_pg(
    conn: Any,
    zip_path: Path,
    *,
    orgs_only: bool = True,
    persist_individuals: bool = False,
    batch_size: int = 1000,
    limit: Optional[int] = None,
) -> Dict[str, int]:
    """
    Streams CMS NPPES CSV from ZIP, filtering deactivated NPIs.
    Organizations (Entity Type Code == 2) -> `staging_companies`.
    Individual providers (Entity Type Code == 1) -> `staging_people` when `persist_individuals=True`.
    """
    safe_validate_zip(zip_path)
    read_count = 0
    persisted_orgs = 0
    persisted_individuals = 0
    skipped_deactivated = 0
    skipped_individual = 0
    org_batch: List[Dict[str, Any]] = []
    ind_batch: List[Dict[str, Any]] = []

    def _flush_orgs():
        nonlocal persisted_orgs
        if not org_batch:
            return
        with conn.cursor() as cur:
            n, _ = bulk_upsert_staging_records(cur, org_batch, source="CMS_NPI")
        conn.commit()
        persisted_orgs += n
        org_batch.clear()

    def _flush_inds():
        nonlocal persisted_individuals
        if not ind_batch:
            return
        with conn.cursor() as cur:
            _, np_count = bulk_upsert_staging_records(cur, ind_batch, source="CMS_NPI")
        conn.commit()
        persisted_individuals += np_count
        ind_batch.clear()

    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_members = [m for m in zf.namelist() if m.lower().endswith(".csv") and "fileheader" not in m.lower()]
        for member in csv_members:
            with zf.open(member, "r") as bin_fh:
                text_fh = io.TextIOWrapper(bin_fh, encoding="utf-8", errors="replace", newline="")
                for row in csv.DictReader(text_fh):
                    if limit is not None and (persisted_orgs + persisted_individuals + len(org_batch) + len(ind_batch)) >= limit:
                        break
                    read_count += 1
                    if (row.get("NPI Deactivation Date") or "").strip() and not (row.get("NPI Reactivation Date") or "").strip():
                        skipped_deactivated += 1
                        continue
                    etype = (row.get("Entity Type Code") or "").strip()
                    npi = (row.get("NPI") or "").strip()
                    if not npi:
                        continue
                    tax = (row.get("Healthcare Provider Taxonomy Code_1") or "").strip() or None
                    city = (row.get("Provider Business Practice Location Address City Name") or "").strip() or None
                    state_code = (row.get("Provider Business Practice Location Address State Name") or "").strip()[:10] or None
                    zip_code = ((row.get("Provider Business Practice Location Address Postal Code") or "").strip()[:5] or None)
                    phone = (row.get("Provider Business Practice Location Address Telephone Number") or "").strip() or None

                    if etype == "1":
                        if not persist_individuals or orgs_only:
                            skipped_individual += 1
                            continue
                        first = (row.get("Provider First Name") or "").strip()
                        last = (row.get("Provider Last Name (Legal Name)") or "").strip()
                        if not last:
                            continue
                        full_name = f"{first} {last}".strip()
                        ind_batch.append(
                            {
                                "id": f"npi_ind_{npi}",
                                "person_id": f"npi_ind_{npi}",
                                "company_id": f"npi_prac_{npi}",
                                "first_name": first or None,
                                "last_name": last,
                                "full_name": full_name,
                                "title": (row.get("Provider Credential Text") or "").strip() or "Healthcare Provider",
                                "city": city,
                                "state_code": state_code,
                                "country": "United States",
                                "phone": phone,
                                "raw_payload": {"npi": npi, "entity_type_code": "1", "taxonomy": tax},
                            }
                        )
                        if len(ind_batch) >= batch_size:
                            _flush_inds()
                        continue

                    org_name = (row.get("Provider Organization Name (Legal Business Name)") or "").strip()
                    if not org_name:
                        continue
                    org_batch.append(
                        {
                            "id": f"npi_{npi}",
                            "company_id": f"npi_{npi}",
                            "name": org_name,
                            "legal_name": org_name,
                            "phone": phone,
                            "city": city,
                            "state_code": state_code,
                            "zip_code": zip_code,
                            "country": "United States",
                            "industry": "Healthcare Provider Organization",
                            "company_quality_score": 85,
                            "raw_payload": {
                                "npi": npi,
                                "entity_type_code": etype,
                                "classification_system": "NUCC_TAXONOMY" if tax else None,
                                "classification_code": tax,
                            },
                        }
                    )
                    if len(org_batch) >= batch_size:
                        _flush_orgs()

    _flush_orgs()
    _flush_inds()

    return {
        "read": read_count,
        "persisted": persisted_orgs,
        "persisted_individuals": persisted_individuals,
        "skipped_deactivated": skipped_deactivated,
        "skipped_individual": skipped_individual,
    }


def stream_gleif_golden_copy_to_pg(
    conn: Any,
    source_path: Path,
    *,
    batch_size: int = 500,
    limit: Optional[int] = None,
) -> Dict[str, int]:
    """Streams GLEIF Golden Copy CSV/ZIP or JSON:API delta file into `staging_companies`."""
    read_count = 0
    persisted = 0
    batch: List[Dict[str, Any]] = []

    def _flush():
        nonlocal persisted
        if not batch:
            return
        with conn.cursor() as cur:
            n, _ = bulk_upsert_staging_records(cur, batch, source="GLEIF")
        conn.commit()
        persisted += n
        batch.clear()

    if source_path.suffix.lower() == ".json":
        payload = json.loads(source_path.read_text(encoding="utf-8"))
        for item in payload.get("data", []):
            if limit is not None and persisted + len(batch) >= limit:
                break
            read_count += 1
            lei = item.get("id")
            ent = (item.get("attributes") or {}).get("entity") or {}
            reg = (item.get("attributes") or {}).get("registration") or {}
            lname = (ent.get("legalName") or {}).get("name")
            addr = ent.get("legalAddress") or {}
            if lei and lname:
                batch.append(
                    {
                        "id": f"gleif_{lei}",
                        "company_id": f"gleif_{lei}",
                        "name": lname,
                        "legal_name": lname,
                        "city": addr.get("city"),
                        "state_code": (addr.get("region") or "")[:10] or None,
                        "country": addr.get("country") or "US",
                        "company_quality_score": 90,
                        "raw_payload": {
                            "lei": lei,
                            "entity_kind": "legal_entity",
                            "jurisdiction": ent.get("jurisdiction"),
                            "registration_status": reg.get("status"),
                            "last_update_date": reg.get("lastUpdateDate"),
                        },
                    }
                )
        _flush()
        return {"read": read_count, "persisted": persisted}

    def _iter_csv(text_fh):
        nonlocal read_count
        for row in csv.DictReader(text_fh):
            if limit is not None and persisted + len(batch) >= limit:
                break
            read_count += 1
            lei = (row.get("LEI") or "").strip()
            lname = (row.get("Entity.LegalName") or "").strip()
            if not lei or not lname:
                continue
            batch.append(
                {
                    "id": f"gleif_{lei}",
                    "company_id": f"gleif_{lei}",
                    "name": lname,
                    "legal_name": lname,
                    "city": (row.get("Entity.LegalAddress.City") or "").strip() or None,
                    "state_code": (row.get("Entity.LegalAddress.Region") or "").strip()[:10] or None,
                    "country": (row.get("Entity.LegalAddress.Country") or "US").strip(),
                    "company_quality_score": 90,
                    "raw_payload": {
                        "lei": lei,
                        "entity_kind": "legal_entity",
                        "jurisdiction": (row.get("Entity.LegalJurisdiction") or "").strip() or None,
                        "registration_status": (row.get("Registration.RegistrationStatus") or "").strip() or None,
                    },
                }
            )
            if len(batch) >= batch_size:
                _flush()

    if source_path.suffix.lower() == ".zip":
        safe_validate_zip(source_path)
        with zipfile.ZipFile(source_path, "r") as zf:
            for member in zf.namelist():
                if member.lower().endswith(".csv"):
                    with zf.open(member, "r") as bin_fh:
                        _iter_csv(io.TextIOWrapper(bin_fh, encoding="utf-8", errors="replace", newline=""))
    else:
        with open(source_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
            _iter_csv(fh)

    _flush()
    return {"read": read_count, "persisted": persisted}

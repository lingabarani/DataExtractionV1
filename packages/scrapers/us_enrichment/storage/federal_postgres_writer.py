"""
DataExtraction — Federal & Open Data Canonical Staging Persistence Writer
========================================================================
Routes federal & open-data registry records (SAM.gov, Census CBP, openFDA,
BLS, BEA, EIA, USGS, Data.gov, OpenDirectories) into canonical
`staging_dataextraction.staging_companies` and `staging_dataextraction.staging_people`
via `packages.infrastructure.staging_writer.upsert_staging_record()`.

Legacy unqualified `businesses` / `people` writes have been eliminated.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from packages.database.repositories.staging_writer import upsert_staging_record

logger = logging.getLogger("dataextraction.federal_postgres_writer")


def _extract_domain(url: Optional[str]) -> Optional[str]:
    """Extracts registered domain from URL."""
    if not url:
        return None
    url = url.strip()
    if not url or url.lower() in ("null", "none", "n/a"):
        return None
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    try:
        parsed = urlparse(url)
        netloc = parsed.netloc.lower()
        if netloc.startswith("www."):
            netloc = netloc[4:]
        return netloc.split(":")[0] if netloc else None
    except Exception:
        return None


def upsert_federal_businesses(
    conn: Any,
    records: List[Dict[str, Any]],
    default_source: str = "federal_open_data",
) -> Dict[str, int]:
    """
    Batch upserts federal/open-data establishments into canonical
    `staging_dataextraction.staging_companies`.
    """
    if not records:
        return {"total": 0, "inserted_or_updated": 0, "failed": 0}

    inserted = 0
    failed = 0
    cur = conn.cursor()
    try:
        for r in records:
            company_id = r.get("company_id") or r.get("id")
            name = r.get("name") or r.get("legal_name")
            if not company_id or not name:
                failed += 1
                continue

            website = r.get("website_url") or r.get("website")
            canonical_rec = {
                **r,
                "id": str(company_id),
                "company_id": str(company_id),
                "name": str(name),
                "legal_name": r.get("legal_name") or str(name),
                "website": website,
                "domain": r.get("domain") or _extract_domain(website),
                "company_quality_score": r.get("data_quality_score", r.get("company_quality_score", 80)),
            }
            source = str(r.get("source") or default_source)
            try:
                cur.execute("SAVEPOINT federal_biz_row")
                upsert_staging_record(cur, canonical_rec, source=source)
                cur.execute("RELEASE SAVEPOINT federal_biz_row")
                inserted += 1
            except Exception as row_err:
                cur.execute("ROLLBACK TO SAVEPOINT federal_biz_row")
                logger.debug("Row upsert skipped for company %s: %s", company_id, row_err)
                failed += 1

        conn.commit()
    except Exception as exc:
        conn.rollback()
        logger.error("Transaction error in upsert_federal_businesses: %s", exc)
        raise
    finally:
        cur.close()

    logger.info("Persisted %d federal businesses to staging_dataextraction (failed=%d)", inserted, failed)
    return {"total": len(records), "inserted_or_updated": inserted, "failed": failed}


def upsert_federal_people(
    conn: Any,
    contacts: List[Dict[str, Any]],
    default_source: str = "federal_open_data",
) -> Dict[str, int]:
    """
    Batch upserts federal agency / vendor Points of Contact into canonical
    `staging_dataextraction.staging_people`.
    """
    if not contacts:
        return {"total": 0, "inserted": 0, "failed": 0}

    inserted = 0
    failed = 0
    cur = conn.cursor()
    try:
        for c in contacts:
            company_id = c.get("company_id")
            full_name = c.get("full_name") or c.get("name")
            if not company_id or not full_name:
                failed += 1
                continue

            person_id = c.get("person_id") or f"{company_id}_{full_name.lower().replace(' ', '_')[:32]}"
            parts = full_name.split()
            canonical_rec = {
                **c,
                "company_id": str(company_id),
                "person_id": str(person_id),
                "full_name": str(full_name),
                "first_name": c.get("first_name") or (parts[0] if parts else ""),
                "last_name": c.get("last_name") or (" ".join(parts[1:]) if len(parts) > 1 else ""),
                "title": c.get("title") or "Point of Contact",
                "email": c.get("work_email") or c.get("email"),
                "phone": c.get("direct_phone") or c.get("phone"),
            }
            source = str(c.get("source") or default_source)
            try:
                cur.execute("SAVEPOINT federal_person_row")
                upsert_staging_record(cur, canonical_rec, source=source)
                cur.execute("RELEASE SAVEPOINT federal_person_row")
                inserted += 1
            except Exception as row_err:
                cur.execute("ROLLBACK TO SAVEPOINT federal_person_row")
                logger.debug("Row upsert skipped for person %s: %s", person_id, row_err)
                failed += 1

        conn.commit()
    except Exception as exc:
        conn.rollback()
        logger.error("Transaction error in upsert_federal_people: %s", exc)
        raise
    finally:
        cur.close()

    logger.info("Persisted %d federal personnel to staging_dataextraction (failed=%d)", inserted, failed)
    return {"total": len(contacts), "inserted": inserted, "failed": failed}

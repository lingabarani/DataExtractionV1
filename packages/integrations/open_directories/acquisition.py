"""Source-specific official API and bulk archive execution.

Existing registered clients and ingestion routines remain authoritative. This
module contains no Temporal imports; the activity supplies callbacks for
heartbeat, structured logging and pooled database connections.
"""
from dataclasses import dataclass
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional

from packages.core.exceptions import ConfigurationError, DatabaseUnavailableError


@dataclass(frozen=True)
class AcquisitionContext:
    logger: Any
    heartbeat: Callable[[str], None]
    acquire: Callable[[], Any]
    release: Callable[[Any], None]

    def require_db(self):
        conn = self.acquire()
        if conn is None:
            raise DatabaseUnavailableError("Open-directory persistence database is unavailable")
        return conn


def sam_gov_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Executes SAM.gov federal entity and vendor contractor extraction.
    Persists vendors to `businesses` and Point of Contact (POC) executives to `people`.
    """
    act_logger = ctx.logger
    act_logger.info("Starting SAM.gov extraction")

    limit = int(args.get("limit", 100))
    naics = args.get("naics", "541511")
    dry_run = bool(args.get("dry_run", False))

    if dry_run:
        return {"source": "SAM_GOV", "mode": "dry_run", "limit": limit, "status": "SUCCESS"}

    ctx.heartbeat("Initializing SAM.gov client")
    from packages.scrapers.us_enrichment.connectors.sam_client import SamGovClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses, upsert_federal_people

    client = SamGovClient()
    ctx.heartbeat(f"Querying SAM.gov entities for NAICS {naics}")

    # Fetch entities
    companies, dm_records = client.fetch_entities_for_naics(naics, max_records=limit)
    ctx.heartbeat(f"Fetched {len(companies)} vendors from SAM.gov")

    # Map canonical models to dicts
    biz_records = []
    people_records = []

    for c in companies:
        biz_records.append({
            "company_id": f"sam_{c.uei or c.cage_code or c.ein}",
            "name": c.legal_name,
            "legal_name": c.legal_name,
            "uei": c.uei,
            "cage_code": c.cage_code,
            "ein": c.ein,
            "naics_code": c.primary_naics,
            "industry": c.industry,
            "city": c.primary_address.city if c.primary_address else None,
            "state_code": c.primary_address.state if c.primary_address else None,
            "zip_code": c.primary_address.postal_code if c.primary_address else None,
            "source": "sam_gov",
            "data_quality_score": 90,
        })

    for dm in dm_records:
        people_records.append({
            "company_id": f"sam_{dm.company_id}",
            "full_name": dm.full_name,
            "title": dm.title,
            "work_email": dm.email,
            "direct_phone": dm.phone,
            "source": "sam_gov",
        })

    # Persist to PostgreSQL
    pg_inserted = 0
    conn = ctx.require_db()
    if conn:
        try:
            res_biz = upsert_federal_businesses(conn, biz_records, default_source="sam_gov")
            pg_inserted = res_biz.get("inserted_or_updated", 0)
            if people_records:
                upsert_federal_people(conn, people_records, default_source="sam_gov")
        finally:
            ctx.release(conn)

    ctx.heartbeat(f"Finished: {len(biz_records)} vendors, {len(people_records)} POCs stored in Postgres")
    return {
        "source": "SAM_GOV",
        "records_fetched": len(biz_records),
        "people_fetched": len(people_records),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 2: US Census Bureau County Business Patterns (CBP) ──────────────


def census_cbp_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Executes US Census County Business Patterns extraction.
    Pulls establishment counts, employee size bands, and payroll benchmarks by NAICS.
    """
    act_logger = ctx.logger
    act_logger.info("Starting Census CBP extraction")

    state = args.get("state", "06")  # California FIPS default
    naics = args.get("naics", "5415")
    dry_run = bool(args.get("dry_run", False))

    if dry_run:
        return {"source": "CENSUS_CBP", "mode": "dry_run", "state": state, "status": "SUCCESS"}

    ctx.heartbeat("Initializing Census Bureau client")
    from packages.scrapers.us_enrichment.connectors.census_client import CensusClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = CensusClient()
    ctx.heartbeat(f"Querying Census CBP for state FIPS {state}")

    records = client.get_county_business_patterns(year="2022", state=state, naics=naics)
    biz_records = []

    for r in records:
        fips = r.get("state_code", "")
        naics_code = r.get("naics_code", "")
        biz_records.append({
            "company_id": f"census_cbp_{fips}_{naics_code}",
            "name": f"{r.get('state_name', 'US')} NAICS {naics_code} Industry Establishment Group",
            "state_code": fips,
            "naics_code": naics_code,
            "employee_count_band": f"{r.get('employee_count')} total employees across {r.get('establishment_count')} establishments",
            "industry": "Census Business Establishment",
            "source": "census_cbp",
            "data_quality_score": 70,
        })

    pg_inserted = 0
    conn = ctx.require_db()
    if conn:
        try:
            res = upsert_federal_businesses(conn, biz_records, default_source="census_cbp")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            ctx.release(conn)

    return {
        "source": "CENSUS_CBP",
        "records_fetched": len(biz_records),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 3: openFDA Medical Device & Life Sciences Establishments ────────


def openfda_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Executes openFDA medical device establishment and drug registration extraction.
    Persists regulated life sciences facilities to `businesses`.
    """
    act_logger = ctx.logger
    act_logger.info("Starting openFDA extraction")

    limit = int(args.get("limit", 50))
    state = args.get("state")
    dry_run = bool(args.get("dry_run", False))

    if dry_run:
        return {"source": "OPENFDA", "mode": "dry_run", "limit": limit, "status": "SUCCESS"}

    ctx.heartbeat("Initializing openFDA client")
    from packages.scrapers.us_enrichment.connectors.openfda_client import OpenFDAClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = OpenFDAClient()
    ctx.heartbeat("Querying openFDA medical device establishments")

    records = client.get_device_establishments(state=state, limit=limit)
    pg_inserted = 0
    conn = ctx.require_db()
    if conn:
        try:
            res = upsert_federal_businesses(conn, records, default_source="openfda")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            ctx.release(conn)

    return {
        "source": "OPENFDA",
        "records_fetched": len(records),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 4: Bureau of Labor Statistics (BLS) Employment Observations ─────


def bls_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Queries BLS timeseries labor and employment series.
    """
    act_logger = ctx.logger
    act_logger.info("Starting BLS extraction")

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "BLS", "mode": "dry_run", "status": "SUCCESS"}

    ctx.heartbeat("Querying BLS API")
    from packages.scrapers.us_enrichment.connectors.bls_client import BLSClient

    client = BLSClient()
    series = client.get_industry_employment_series(
        series_ids=args.get("series_ids"),
        start_year=args.get("start_year", 2023),
        end_year=args.get("end_year", 2024),
    )

    return {
        "source": "BLS",
        "series_observations": len(series),
        "status": "SUCCESS",
    }


# ── Activity 5: Bureau of Economic Analysis (BEA) Regional GDP ───────────────


def bea_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Queries BEA regional economic accounts.
    """
    act_logger = ctx.logger
    act_logger.info("Starting BEA extraction")

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "BEA", "mode": "dry_run", "status": "SUCCESS"}

    ctx.heartbeat("Querying BEA API")
    from packages.scrapers.us_enrichment.connectors.bea_client import BEAClient

    client = BEAClient()
    data = client.get_regional_gdp_by_industry(
        geo_fips=args.get("geo_fips", "STATE"),
        year=args.get("year", "2023"),
    )

    return {
        "source": "BEA",
        "records_fetched": len(data),
        "status": "SUCCESS",
    }


# ── Activity 6: Energy Information Administration (EIA) Utilities ────────────


def eia_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Extracts commercial energy providers and utility data.
    """
    act_logger = ctx.logger
    act_logger.info("Starting EIA extraction")

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "EIA", "mode": "dry_run", "status": "SUCCESS"}

    ctx.heartbeat("Querying EIA API")
    from packages.scrapers.us_enrichment.connectors.eia_client import EIAClient

    client = EIAClient()
    providers = client.get_commercial_electricity_providers(
        state=args.get("state"),
        limit=int(args.get("limit", 50)),
    )

    return {
        "source": "EIA",
        "providers_fetched": len(providers),
        "status": "SUCCESS",
    }


# ── Activity 7: USGS Water Monitoring Facilities ─────────────────────────────


def usgs_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Extracts active water resources infrastructure facilities from USGS.
    Persists facilities directly to PostgreSQL `businesses`.
    """
    act_logger = ctx.logger
    act_logger.info("Starting USGS extraction")

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "USGS", "mode": "dry_run", "status": "SUCCESS"}

    ctx.heartbeat("Querying USGS Water Services")
    from packages.scrapers.us_enrichment.connectors.usgs_client import USGSClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = USGSClient()
    facilities = client.get_monitoring_facilities(
        state_code=args.get("state", "CA"),
        limit=int(args.get("limit", 50)),
    )

    pg_inserted = 0
    conn = ctx.require_db()
    if conn:
        try:
            res = upsert_federal_businesses(conn, facilities, default_source="usgs")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            ctx.release(conn)

    return {
        "source": "USGS",
        "facilities_fetched": len(facilities),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 8: Data.gov Federal Educational Institutions ─────────────────────


def datagov_extraction(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Extracts higher educational institutions and universities from Data.gov.
    Persists institutions directly to PostgreSQL `businesses`.
    """
    act_logger = ctx.logger
    act_logger.info("Starting Data.gov extraction")

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "DATA_GOV", "mode": "dry_run", "status": "SUCCESS"}

    ctx.heartbeat("Querying Data.gov API")
    from packages.scrapers.us_enrichment.connectors.datagov_client import DataGovClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = DataGovClient()
    institutions = client.get_educational_institutions(
        state=args.get("state", "CA"),
        limit=int(args.get("limit", 50)),
    )

    pg_inserted = 0
    conn = ctx.require_db()
    if conn:
        try:
            res = upsert_federal_businesses(conn, institutions, default_source="data_gov")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            ctx.release(conn)

    return {
        "source": "DATA_GOV",
        "institutions_fetched": len(institutions),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 9: Unified Streaming Bulk Download ──────────────────────────────


def bulk_download(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Executes a resumable, checksum-verified streaming bulk download with
    persistent checkpointing in `raw_dataextraction.bulk_download_checkpoints`.
    """
    from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader, BULK_SOURCE_SPECS

    source_id = str(args["source_id"])
    url = str(args.get("url") or BULK_SOURCE_SPECS[source_id].default_url)
    dest_path = Path(args["dest_path"])
    dataset_version = str(args.get("dataset_version", "latest"))
    expected_sha256 = args.get("expected_sha256")
    force = bool(args.get("force", False))

    if bool(args.get("dry_run", False)):
        return {"source": source_id, "mode": "dry_run", "url": url, "status": "SUCCESS"}

    conn = ctx.require_db()
    try:
        downloader = UnifiedBulkDownloader(conn=conn)
        ctx.heartbeat(f"Downloading bulk archive for {source_id}")
        res = downloader.download(
            source_id=source_id,
            url=url,
            dest_path=dest_path,
            dataset_version=dataset_version,
            expected_sha256=expected_sha256,
            force=force,
            progress_callback=lambda b, t: ctx.heartbeat(f"{source_id}: {b}/{t or '?'} bytes"),
        )
        return {
            "source": res.source_id,
            "dataset_version": res.dataset_version,
            "local_path": str(res.local_path),
            "bytes_downloaded": res.bytes_downloaded,
            "sha256": res.sha256,
            "resumed": res.resumed,
            "skipped_cached": res.skipped_cached,
            "status": "SUCCESS",
        }
    finally:
        ctx.release(conn)


# ── Activity 10: INEGI DENUE Bulk PostgreSQL Ingestion ───────────────────────


def denue_bulk_ingestion(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Streams an INEGI DENUE bulk CSV/ZIP archive directly into canonical
    PostgreSQL staging and observation provenance tables.
    """
    from packages.scrapers.mexico.storage.denue_postgres_writer import DenuePostgresWriter

    source_path = Path(args["source_path"])
    dataset_version = str(args.get("dataset_version", "latest"))
    batch_size = int(args.get("batch_size", 500))
    limit = int(args["limit"]) if args.get("limit") is not None else None

    if bool(args.get("dry_run", False)):
        return {"source": "MX:denue_bulk", "mode": "dry_run", "source_path": str(source_path), "status": "SUCCESS"}

    conn = ctx.require_db()
    if not conn:
        raise RuntimeError("PostgreSQL connection unavailable for DENUE bulk ingestion")

    try:
        writer = DenuePostgresWriter(
            conn,
            batch_size=batch_size,
            tenant_id=str(args.get("tenant_id", "default")),
            dataset_version=dataset_version,
        )
        stats = writer.ingest_file(
            source_path,
            limit=limit,
            artifact_ref=args.get("artifact_ref"),
            source_url=args.get("source_url"),
            progress_callback=lambda n: ctx.heartbeat(f"DENUE ingested {n} rows"),
        )
        return {
            "source": "MX:denue_bulk",
            "dataset_version": stats.dataset_version,
            "total_rows_read": stats.total_rows_read,
            "valid_rows": stats.valid_rows,
            "skipped_invalid": stats.skipped_invalid_id_or_name,
            "upserted_staging": stats.upserted_staging,
            "recorded_observations": stats.recorded_observations,
            "status": "SUCCESS",
        }
    finally:
        ctx.release(conn)


# ── Activity 11-13: Unified MCP Lookup, Enrichment & Health Check ────────────


def durable_bulk_acquisition(args: dict, ctx: AcquisitionContext) -> dict:
    """
    Durable, resumable bulk acquisition activity with:
      - Disk-space pre-flight validation
      - Streaming Range-resumable download with heartbeats
      - Streaming PostgreSQL ingestion + `source_watermarks` tracking
    """
    import shutil
    from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
    from packages.scrapers.federal.bulk_archive_ingestors import (
        stream_cms_nppes_zip_to_pg,
        stream_gleif_golden_copy_to_pg,
        stream_sec_submissions_zip_to_pg,
    )
    from packages.scrapers.federal.irs_eo_bmf_bulk import stream_irs_eo_bmf_to_pg

    source_id = str(args["source_id"])
    if source_id not in {"sec_edgar", "cms_npi", "gleif", "irs_eo_bmf"}:
        raise ConfigurationError("Unsupported durable bulk ingestion source")
    url = str(args["url"])
    dest_path = Path(args["dest_path"])
    dataset_version = str(args.get("dataset_version", "latest"))
    acquisition_mode = str(args.get("acquisition_mode", "initial_snapshot"))
    min_free_gb = float(args.get("min_free_gb", 5.0))
    if args.get("db_dsn"):
        raise ConfigurationError("Database credentials must be configured on the worker, not passed in a workflow")

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    free_gb = shutil.disk_usage(dest_path.parent).free / (1024 ** 3)
    if free_gb < min_free_gb:
        raise RuntimeError(f"Insufficient disk space ({free_gb:.2f} GB < {min_free_gb:.2f} GB) at {dest_path.parent}")

    if bool(args.get("dry_run", False)):
        return {"source": source_id, "mode": "dry_run", "free_gb": round(free_gb, 2), "status": "SUCCESS"}

    conn = ctx.require_db()
    try:
        if conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO raw_dataextraction.source_watermarks (
                        source_id, acquisition_mode, dataset_version, status, started_at, updated_at
                    ) VALUES (%s, %s, %s, 'in_progress', NOW(), NOW())
                    ON CONFLICT (source_id, acquisition_mode) DO UPDATE SET
                        dataset_version = EXCLUDED.dataset_version,
                        status = 'in_progress',
                        started_at = NOW(),
                        updated_at = NOW();
                    """,
                    (source_id, acquisition_mode, dataset_version),
                )
            conn.commit()

        dl = UnifiedBulkDownloader(conn=conn, chunk_size=262144, enforce_ssrf=True, max_retries=6)
        last_hb = [0.0]

        def _hb(downloaded: int, total: Optional[int]) -> None:
            now = time.monotonic()
            if now - last_hb[0] >= 5.0:
                last_hb[0] = now
                ctx.heartbeat(f"{source_id}: {downloaded}/{total or '?'} bytes")

        ctx.heartbeat(f"Downloading {source_id}")
        dl_res = dl.download(
            source_id=source_id,
            url=url,
            dest_path=dest_path,
            dataset_version=dataset_version,
            progress_callback=_hb,
        )

        ctx.heartbeat(f"Ingesting {source_id} ({dl_res.bytes_downloaded} bytes)")
        if source_id == "sec_edgar":
            ing_stats = stream_sec_submissions_zip_to_pg(conn, dl_res.local_path, batch_size=1000)
        elif source_id == "cms_npi":
            ing_stats = stream_cms_nppes_zip_to_pg(conn, dl_res.local_path, orgs_only=False, persist_individuals=True, batch_size=1000)
        elif source_id == "gleif":
            ing_stats = stream_gleif_golden_copy_to_pg(conn, dl_res.local_path, batch_size=2500)
        elif source_id == "irs_eo_bmf":
            ing_stats = stream_irs_eo_bmf_to_pg(conn, dl_res.local_path, batch_size=2500)
        else:
            raise ConfigurationError("Unsupported durable bulk ingestion source")

        persisted = int(ing_stats.get("persisted", 0))
        if conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE raw_dataextraction.source_watermarks
                    SET status = 'completed',
                        records_persisted = %s,
                        artifact_sha256 = %s,
                        watermark_value = %s,
                        completed_at = NOW(),
                        updated_at = NOW()
                    WHERE source_id = %s AND acquisition_mode = %s;
                    """,
                    (persisted, dl_res.sha256, dataset_version, source_id, acquisition_mode),
                )
            conn.commit()

        return {
            "source": source_id,
            "acquisition_mode": acquisition_mode,
            "dataset_version": dataset_version,
            "bytes_downloaded": dl_res.bytes_downloaded,
            "sha256": dl_res.sha256,
            "resumed": dl_res.resumed,
            "stats": ing_stats,
            "status": "SUCCESS",
        }
    finally:
        ctx.release(conn)

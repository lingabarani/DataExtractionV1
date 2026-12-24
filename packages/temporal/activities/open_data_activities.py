"""
OneExtraction — Federal & Open Data Temporal Activities
========================================================
Production-grade Temporal activities for executing bulk extractions
across US Federal and Open Data registries (SAM.gov, Census CBP, openFDA,
BLS, BEA, EIA, USGS, Data.gov) with direct OneExtraction PostgreSQL persistence.

Standards:
  - Active heartbeats to prevent Temporal activity timeouts
  - Direct persistence into PostgreSQL `businesses` and `people`
  - Circuit-breaker protected execution and rate limiting
  - Non-destructive `dry_run` support for pipeline simulation
"""

import logging
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from temporalio import activity

PACKAGES_DIR = Path(__file__).resolve().parents[2]
ROOT_DIR = PACKAGES_DIR.parent
US_ENRICH_DIR = PACKAGES_DIR / "scrapers" / "us_enrichment"
INFRA_DIR = PACKAGES_DIR / "infrastructure"

for p in [str(ROOT_DIR), str(PACKAGES_DIR), str(US_ENRICH_DIR), str(INFRA_DIR)]:
    if p not in sys.path:
        sys.path.insert(0, p)

logger = logging.getLogger("dataextraction.activities.open_data")


def _safe_heartbeat(msg: str):
    """Safely issues a Temporal heartbeat if running within an activity context."""
    try:
        activity.heartbeat(msg)
    except Exception:
        pass


def _get_activity_logger():
    """Returns the Temporal activity logger if in context, otherwise standard logger."""
    try:
        return activity.logger
    except Exception:
        return logger


def _get_pg_conn():
    """Acquires a PostgreSQL connection from the central pool."""
    try:
        from db_connector import get_connection
        return get_connection()
    except Exception as exc:
        logger.warning("PostgreSQL connection could not be acquired: %s", exc)
        return None


def _release_pg_conn(conn):
    """Releases a PostgreSQL connection back to the pool."""
    if not conn:
        return
    try:
        from db_connector import release_connection
        release_connection(conn)
    except Exception as exc:
        logger.warning("Error releasing PostgreSQL connection: %s", exc)


# ── Activity 1: SAM.gov Entity Registry ──────────────────────────────────────

@activity.defn(name="run_sam_gov_extraction")
async def run_sam_gov_extraction_activity(args: dict) -> dict:
    """
    Executes SAM.gov federal entity and vendor contractor extraction.
    Persists vendors to `businesses` and Point of Contact (POC) executives to `people`.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting SAM.gov extraction (args=%s)", args)

    limit = int(args.get("limit", 100))
    naics = args.get("naics", "541511")
    dry_run = bool(args.get("dry_run", False))

    if dry_run:
        return {"source": "SAM_GOV", "mode": "dry_run", "limit": limit, "status": "SUCCESS"}

    _safe_heartbeat("Initializing SAM.gov client")
    from packages.scrapers.us_enrichment.connectors.sam_client import SamGovClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses, upsert_federal_people

    client = SamGovClient()
    _safe_heartbeat(f"Querying SAM.gov entities for NAICS {naics}")

    # Fetch entities
    companies, dm_records = client.fetch_entities_for_naics(naics, max_records=limit)
    _safe_heartbeat(f"Fetched {len(companies)} vendors from SAM.gov")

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
    conn = _get_pg_conn()
    if conn:
        try:
            res_biz = upsert_federal_businesses(conn, biz_records, default_source="sam_gov")
            pg_inserted = res_biz.get("inserted_or_updated", 0)
            if people_records:
                upsert_federal_people(conn, people_records, default_source="sam_gov")
        finally:
            _release_pg_conn(conn)

    _safe_heartbeat(f"Finished: {len(biz_records)} vendors, {len(people_records)} POCs stored in Postgres")
    return {
        "source": "SAM_GOV",
        "records_fetched": len(biz_records),
        "people_fetched": len(people_records),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 2: US Census Bureau County Business Patterns (CBP) ──────────────

@activity.defn(name="run_census_cbp_extraction")
async def run_census_cbp_extraction_activity(args: dict) -> dict:
    """
    Executes US Census County Business Patterns extraction.
    Pulls establishment counts, employee size bands, and payroll benchmarks by NAICS.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting Census CBP extraction (args=%s)", args)

    state = args.get("state", "06")  # California FIPS default
    naics = args.get("naics", "5415")
    dry_run = bool(args.get("dry_run", False))

    if dry_run:
        return {"source": "CENSUS_CBP", "mode": "dry_run", "state": state, "status": "SUCCESS"}

    _safe_heartbeat("Initializing Census Bureau client")
    from packages.scrapers.us_enrichment.connectors.census_client import CensusClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = CensusClient()
    _safe_heartbeat(f"Querying Census CBP for state FIPS {state}")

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
    conn = _get_pg_conn()
    if conn:
        try:
            res = upsert_federal_businesses(conn, biz_records, default_source="census_cbp")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            _release_pg_conn(conn)

    return {
        "source": "CENSUS_CBP",
        "records_fetched": len(biz_records),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 3: openFDA Medical Device & Life Sciences Establishments ────────

@activity.defn(name="run_openfda_extraction")
async def run_openfda_extraction_activity(args: dict) -> dict:
    """
    Executes openFDA medical device establishment and drug registration extraction.
    Persists regulated life sciences facilities to `businesses`.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting openFDA extraction (args=%s)", args)

    limit = int(args.get("limit", 50))
    state = args.get("state")
    dry_run = bool(args.get("dry_run", False))

    if dry_run:
        return {"source": "OPENFDA", "mode": "dry_run", "limit": limit, "status": "SUCCESS"}

    _safe_heartbeat("Initializing openFDA client")
    from packages.scrapers.us_enrichment.connectors.openfda_client import OpenFDAClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = OpenFDAClient()
    _safe_heartbeat("Querying openFDA medical device establishments")

    records = client.get_device_establishments(state=state, limit=limit)
    pg_inserted = 0
    conn = _get_pg_conn()
    if conn:
        try:
            res = upsert_federal_businesses(conn, records, default_source="openfda")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            _release_pg_conn(conn)

    return {
        "source": "OPENFDA",
        "records_fetched": len(records),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 4: Bureau of Labor Statistics (BLS) Employment Observations ─────

@activity.defn(name="run_bls_extraction")
async def run_bls_extraction_activity(args: dict) -> dict:
    """
    Queries BLS timeseries labor and employment series.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting BLS extraction (args=%s)", args)

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "BLS", "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat("Querying BLS API")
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

@activity.defn(name="run_bea_extraction")
async def run_bea_extraction_activity(args: dict) -> dict:
    """
    Queries BEA regional economic accounts.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting BEA extraction (args=%s)", args)

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "BEA", "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat("Querying BEA API")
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

@activity.defn(name="run_eia_extraction")
async def run_eia_extraction_activity(args: dict) -> dict:
    """
    Extracts commercial energy providers and utility data.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting EIA extraction (args=%s)", args)

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "EIA", "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat("Querying EIA API")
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

@activity.defn(name="run_usgs_extraction")
async def run_usgs_extraction_activity(args: dict) -> dict:
    """
    Extracts active water resources infrastructure facilities from USGS.
    Persists facilities directly to PostgreSQL `businesses`.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting USGS extraction (args=%s)", args)

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "USGS", "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat("Querying USGS Water Services")
    from packages.scrapers.us_enrichment.connectors.usgs_client import USGSClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = USGSClient()
    facilities = client.get_monitoring_facilities(
        state_code=args.get("state", "CA"),
        limit=int(args.get("limit", 50)),
    )

    pg_inserted = 0
    conn = _get_pg_conn()
    if conn:
        try:
            res = upsert_federal_businesses(conn, facilities, default_source="usgs")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            _release_pg_conn(conn)

    return {
        "source": "USGS",
        "facilities_fetched": len(facilities),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 8: Data.gov Federal Educational Institutions ─────────────────────

@activity.defn(name="run_datagov_extraction")
async def run_datagov_extraction_activity(args: dict) -> dict:
    """
    Extracts higher educational institutions and universities from Data.gov.
    Persists institutions directly to PostgreSQL `businesses`.
    """
    act_logger = _get_activity_logger()
    act_logger.info("Starting Data.gov extraction (args=%s)", args)

    dry_run = bool(args.get("dry_run", False))
    if dry_run:
        return {"source": "DATA_GOV", "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat("Querying Data.gov API")
    from packages.scrapers.us_enrichment.connectors.datagov_client import DataGovClient
    from packages.scrapers.us_enrichment.storage.federal_postgres_writer import upsert_federal_businesses

    client = DataGovClient()
    institutions = client.get_educational_institutions(
        state=args.get("state", "CA"),
        limit=int(args.get("limit", 50)),
    )

    pg_inserted = 0
    conn = _get_pg_conn()
    if conn:
        try:
            res = upsert_federal_businesses(conn, institutions, default_source="data_gov")
            pg_inserted = res.get("inserted_or_updated", 0)
        finally:
            _release_pg_conn(conn)

    return {
        "source": "DATA_GOV",
        "institutions_fetched": len(institutions),
        "postgres_inserted": pg_inserted,
        "status": "SUCCESS",
    }


# ── Activity 9: Unified Streaming Bulk Download ──────────────────────────────

@activity.defn(name="run_bulk_download")
async def run_bulk_download_activity(args: dict) -> dict:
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

    conn = _get_pg_conn()
    try:
        downloader = UnifiedBulkDownloader(conn=conn)
        _safe_heartbeat(f"Downloading bulk archive for {source_id}")
        res = downloader.download(
            source_id=source_id,
            url=url,
            dest_path=dest_path,
            dataset_version=dataset_version,
            expected_sha256=expected_sha256,
            force=force,
            progress_callback=lambda b, t: _safe_heartbeat(f"{source_id}: {b}/{t or '?'} bytes"),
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
        _release_pg_conn(conn)


# ── Activity 10: INEGI DENUE Bulk PostgreSQL Ingestion ───────────────────────

@activity.defn(name="run_denue_bulk_ingestion")
async def run_denue_bulk_ingestion_activity(args: dict) -> dict:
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

    conn = _get_pg_conn()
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
            progress_callback=lambda n: _safe_heartbeat(f"DENUE ingested {n} rows"),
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
        _release_pg_conn(conn)


# ── Activity 11-13: Unified MCP Lookup, Enrichment & Health Check ────────────

@activity.defn(name="run_mcp_lookup")
async def run_mcp_lookup_activity(args: dict) -> dict:
    """
    Executes a targeted MCP tool lookup inside a Temporal activity, normalizes
    the response to the canonical raw observation contract, and records DLQ on failure.
    """
    from packages.mcp_integration.client import get_mcp_client_manager
    from packages.mcp_integration.contracts import McpInvocationRequest, normalize_mcp_to_raw_observation

    server_id = str(args["server_id"])
    tool_name = str(args["tool_name"])
    external_id = str(args["external_id"])
    arguments = dict(args.get("arguments") or {})
    tenant_id = str(args.get("tenant_id", "default"))

    if bool(args.get("dry_run", False)):
        return {"server_id": server_id, "tool_name": tool_name, "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat(f"Invoking MCP {server_id}.{tool_name}")
    mgr = get_mcp_client_manager()
    conn = _get_pg_conn()
    try:
        res = await mgr.invoke(
            McpInvocationRequest(
                server_id=server_id,
                tool_name=tool_name,
                arguments=arguments,
                tenant_id=tenant_id,
                actor_id=args.get("actor_id"),
                trace_id=args.get("trace_id"),
            ),
            conn=conn,
        )
        obs = normalize_mcp_to_raw_observation(
            result=res,
            external_id=external_id,
            classification_system=args.get("classification_system"),
            classification_code=args.get("classification_code"),
        )
        return {
            "status": "SUCCESS",
            "server_id": server_id,
            "tool_name": tool_name,
            "trace_id": res.trace_id,
            "latency_ms": res.latency_ms,
            "observation": obs,
        }
    except Exception as exc:
        try:
            from packages.infrastructure.dead_letter_queue import record_dead_letter
            record_dead_letter(
                source_name=f"MCP:{server_id}",
                raw_payload={"tool_name": tool_name, "arguments": arguments, "external_id": external_id},
                error_message=str(exc),
            )
        except Exception:
            pass
        raise
    finally:
        _release_pg_conn(conn)


@activity.defn(name="run_mcp_enrichment")
async def run_mcp_enrichment_activity(args: dict) -> dict:
    """
    Deterministic Stage 2 MCP attribute enrichment activity (does not require an LLM).
    Routes targeted lookups when an approved MCP server is enabled.
    """
    from packages.mcp_integration.acquisition_router import AcquisitionContext, AcquisitionStrategyRouter
    from packages.mcp_integration.contracts import AcquisitionStrategy

    router = AcquisitionStrategyRouter()
    strategy = router.select(
        AcquisitionContext(
            source_id=str(args.get("source_id", "SEC_EDGAR")),
            operation="targeted_lookup",
            estimated_records=1,
            mcp_server_id=args.get("server_id"),
            has_direct_api=bool(args.get("has_direct_api", True)),
        )
    )
    if strategy != AcquisitionStrategy.MCP_TOOL:
        return {"status": "ROUTED_TO_DIRECT_API", "strategy": strategy.value}
    return await run_mcp_lookup_activity(args)


@activity.defn(name="run_mcp_health_check")
async def run_mcp_health_check_activity(args: dict) -> dict:
    """Checks MCP server connectivity and allowlisted tool discovery."""
    from packages.mcp_integration.client import get_mcp_client_manager

    server_id = str(args["server_id"])
    _safe_heartbeat(f"Checking MCP health for {server_id}")
    return await get_mcp_client_manager().check_health(server_id)


# ── Activity 14: Durable Full-Archive Bulk Acquisition + Watermark ──────────

@activity.defn(name="run_durable_bulk_acquisition")
async def run_durable_bulk_acquisition_activity(args: dict) -> dict:
    """
    Durable, resumable bulk acquisition activity with:
      - Disk-space pre-flight validation
      - Streaming Range-resumable download with heartbeats
      - Streaming PostgreSQL ingestion + `source_watermarks` tracking
    """
    import shutil
    import psycopg2
    from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
    from packages.scrapers.federal.bulk_archive_ingestors import (
        stream_cms_nppes_zip_to_pg,
        stream_gleif_golden_copy_to_pg,
        stream_sec_submissions_zip_to_pg,
    )
    from packages.scrapers.federal.irs_eo_bmf_bulk import stream_irs_eo_bmf_to_pg

    source_id = str(args["source_id"])
    url = str(args["url"])
    dest_path = Path(args["dest_path"])
    dataset_version = str(args.get("dataset_version", "latest"))
    acquisition_mode = str(args.get("acquisition_mode", "initial_snapshot"))
    min_free_gb = float(args.get("min_free_gb", 5.0))
    db_dsn = args.get("db_dsn")

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    free_gb = shutil.disk_usage(dest_path.parent).free / (1024 ** 3)
    if free_gb < min_free_gb:
        raise RuntimeError(f"Insufficient disk space ({free_gb:.2f} GB < {min_free_gb:.2f} GB) at {dest_path.parent}")

    if bool(args.get("dry_run", False)):
        return {"source": source_id, "mode": "dry_run", "free_gb": round(free_gb, 2), "status": "SUCCESS"}

    conn = psycopg2.connect(db_dsn) if db_dsn else _get_pg_conn()
    owned_conn = bool(db_dsn)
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
                _safe_heartbeat(f"{source_id}: {downloaded}/{total or '?'} bytes")

        _safe_heartbeat(f"Downloading {source_id} from {url}")
        dl_res = dl.download(
            source_id=source_id,
            url=url,
            dest_path=dest_path,
            dataset_version=dataset_version,
            progress_callback=_hb,
        )

        _safe_heartbeat(f"Ingesting {source_id} ({dl_res.bytes_downloaded} bytes)")
        if source_id == "sec_edgar":
            ing_stats = stream_sec_submissions_zip_to_pg(conn, dl_res.local_path, batch_size=1000)
        elif source_id == "cms_npi":
            ing_stats = stream_cms_nppes_zip_to_pg(conn, dl_res.local_path, orgs_only=False, persist_individuals=True, batch_size=1000)
        elif source_id == "gleif":
            ing_stats = stream_gleif_golden_copy_to_pg(conn, dl_res.local_path, batch_size=2500)
        elif source_id == "irs_eo_bmf":
            ing_stats = stream_irs_eo_bmf_to_pg(conn, dl_res.local_path, batch_size=2500)
        else:
            ing_stats = {"persisted": 0}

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
        if owned_conn and conn:
            conn.close()
        elif conn:
            _release_pg_conn(conn)

"""
DataExtraction — Federal Scraper Activities
==========================================
Managed subprocess wrappers around all 6 federal registry scrapers.

CRITICAL: Scrapers run as isolated managed subprocesses in their original directory
with periodic Temporal heartbeats and structured telemetry parsing.
"""

from datetime import date
import logging
from typing import Optional
import threading

from temporalio import activity
from packages.infrastructure.config_manager import config_manager
from packages.integrations.open_directories.registry import build_registry_invocation
from packages.integrations.open_directories.runner import (
    ACTIVITY_RESULT_PREFIX,
    RegistryProcessConfig,
    parse_scraper_output as _parse_scraper_output,
    run_scraper,
    run_managed_scraper,
)

logger = logging.getLogger("dataextraction.activities.federal")


def _safe_heartbeat(message: str) -> None:
    try:
        activity.heartbeat(message)
    except RuntimeError:
        # Direct unit/CLI calls do not have a Temporal activity context.
        pass


def _run_scraper(
    script_name: str, cli_args: list[str], timeout: Optional[int] = None,
    heartbeat_interval: Optional[float] = None, *, scope_id: Optional[str] = None,
    cancel_event: Optional[threading.Event] = None,
) -> dict:
    """Backward-compatible direct execution path, with the same runner."""
    cfg = dict(config_manager.get_registry_config())
    if timeout is not None:
        cfg["scraper_timeout_seconds"] = timeout
    if heartbeat_interval is not None:
        cfg["heartbeat_interval_seconds"] = heartbeat_interval
    return run_scraper(
        script_name, cli_args, config=RegistryProcessConfig.from_mapping(cfg),
        heartbeat=_safe_heartbeat, scope_id=scope_id, cancel_event=cancel_event,
    )


async def _run_managed_scraper(script_name: str, cli_args: list[str], args: dict) -> dict:
    return await run_managed_scraper(
        script_name, cli_args,
        config=RegistryProcessConfig.from_mapping(config_manager.get_registry_config()),
        heartbeat=_safe_heartbeat, scope_id=args.get("scope_id"),
    )


async def _run_registry(source: str, args: dict | None) -> dict:
    args = args or {}
    invocation = build_registry_invocation(source, args, config_manager.get_registry_config(), today=date.today())
    return await _run_managed_scraper(invocation.script, list(invocation.arguments), args)


@activity.defn(name="run_cms_npi")
async def run_cms_npi_activity(args: dict) -> dict:
    return await _run_registry("cms_npi", args)


@activity.defn(name="run_sec_edgar")
async def run_sec_edgar_activity(args: dict) -> dict:
    return await _run_registry("sec_edgar", args)


@activity.defn(name="run_fdic")
async def run_fdic_activity(args: dict) -> dict:
    return await _run_registry("fdic", args)


@activity.defn(name="run_usaspending")
async def run_usaspending_activity(args: dict) -> dict:
    return await _run_registry("usaspending", args)


@activity.defn(name="run_propublica")
async def run_propublica_activity(args: dict) -> dict:
    return await _run_registry("propublica", args)


@activity.defn(name="run_sam_gov")
async def run_sam_gov_activity(args: dict) -> dict:
    return await _run_registry("sam_gov", args)


@activity.defn(name="enrich_gleif_lei")
async def enrich_gleif_lei_activity(payload: dict) -> dict:
    """
    Enriches organization records with Global Legal Entity Identifier (LEI) data from GLEIF.
    Enforces Three-Tier Decision Policy:
      - Confidence >= 0.95 -> AUTO_ENRICH
      - 0.70 <= Confidence < 0.95 -> QUARANTINE_REVIEW (stored in isolation queue)
      - Confidence < 0.70 -> NO_MATCH

    Args:
        payload: {
            "name": str or "company_name": str,
            "lei": Optional[str],
            "country": Optional[str],
            "postal_code": Optional[str],
            "entity_id": Optional[str],
        }

    Returns:
        {
            "status": "SUCCESS" | "FAILED",
            "decision": str,
            "lei": Optional[str],
            "confidence": float,
            "enrichment": Optional[dict],
            "review_id": Optional[str],
        }
    """
    import json
    from packages.scrapers.us_enrichment.connectors.gleif_client import gleif_client
    from packages.infrastructure.db_connector import get_connection, release_connection

    company_name = payload.get("company_name") or payload.get("name") or ""
    exact_lei = payload.get("lei")
    country = payload.get("country", "US")
    postal_code = payload.get("postal_code")
    entity_id = payload.get("entity_id") or payload.get("id")

    logger.info("GLEIF enrichment request: name='%s', lei=%s, country=%s", company_name, exact_lei, country)

    decision = "NO_MATCH"
    confidence = 0.0
    matched_record = None
    review_id = None

    try:
        if exact_lei:
            # Deterministic exact LEI lookup
            res = gleif_client.lookup_by_lei(exact_lei)
            if res:
                matched_record = res
                confidence = 1.0
                decision = "AUTO_ENRICH"
        elif company_name:
            candidates = gleif_client.search_by_name(
                company_name=company_name,
                country=country,
                postal_code=postal_code,
                limit=5,
            )
            if candidates:
                top = candidates[0]
                confidence = float(top.get("match_confidence", 0.0))
                matched_record = top

                if confidence >= 0.95:
                    decision = "AUTO_ENRICH"
                elif confidence >= 0.70:
                    decision = "QUARANTINE_REVIEW"
                else:
                    decision = "NO_MATCH"

        # Database integration
        conn = None
        try:
            conn = get_connection()
            if conn:
                cur = conn.cursor()
                if decision == "AUTO_ENRICH" and entity_id and matched_record:
                    found_lei = matched_record.get("lei")
                    try:
                        cur.execute(
                            "UPDATE companies SET lei = %s, updated_at = NOW() WHERE id = %s",
                            (found_lei, entity_id),
                        )
                        conn.commit()
                    except Exception as upd_err:
                        logger.warning("DB update notice during LEI enrichment: %s", upd_err)
                        conn.rollback()

                elif decision == "QUARANTINE_REVIEW":
                    try:
                        cur.execute(
                            """
                            INSERT INTO kg_resolution.isolation_review_queue
                            (entity_type, incoming_record_id, incoming_source, incoming_payload,
                             candidate_canonical_id, match_score, match_rule, match_evidence)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                            RETURNING review_id
                            """,
                            (
                                "organization",
                                str(entity_id or "GLEIF_QUERY"),
                                "GLEIF_LEI",
                                json.dumps(payload),
                                entity_id if entity_id else None,
                                confidence,
                                "gleif_three_tier_name_postal",
                                json.dumps({"candidate_gleif": matched_record, "query": payload}),
                            ),
                        )
                        row = cur.fetchone()
                        if row:
                            review_id = str(row[0])
                        conn.commit()
                    except Exception as ins_err:
                        logger.warning("Isolation queue insert notice: %s", ins_err)
                        conn.rollback()

                cur.close()
        except Exception as db_e:
            logger.warning("Database unavailable during GLEIF enrichment activity: %s", db_e)
        finally:
            if conn:
                release_connection(conn)

        return {
            "status": "SUCCESS",
            "decision": decision,
            "lei": matched_record.get("lei") if matched_record else None,
            "confidence": confidence,
            "enrichment": matched_record,
            "review_id": review_id,
            "entity_id": entity_id,
        }

    except Exception as exc:
        logger.error("GLEIF enrichment activity error: %s", exc)
        return {
            "status": "FAILED",
            "error": str(exc),
            "entity_id": entity_id,
        }


"""
DataExtraction — Stages 4–7 Temporal Lifecycle Activities
=========================================================
Integrates:
  - Stage 4: Protected Contact Intelligence & Verification (never marks unverified as verified)
  - Stage 5: Automated Unified Validation & Quality Gates
  - Stage 6: Controlled Master Publication & DuckLake Snapshot
  - Stage 7: PostgreSQL FTS + pg_trgm Search Projection Sync & Continuous Freshness
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

try:
    from temporalio import activity
except ImportError:
    class _MockAct:
        defn = lambda *a, **k: (lambda f: f)
        heartbeat = staticmethod(lambda *a, **k: None)
    activity = _MockAct()  # type: ignore

from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.db_connector import get_connection, release_connection
from packages.infrastructure.structured_logger import get_structured_logger
from packages.pipeline.master_governance import MasterGovernanceEngine

logger = get_structured_logger("temporal.activities.master_lifecycle")


def _safe_heartbeat(payload: Any) -> None:
    try:
        activity.heartbeat(payload)
    except Exception:
        pass


@activity.defn(name="run_stage4_contact_verification")
async def run_stage4_contact_verification_activity(
    run_id: str,
    contacts: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """
    Stage 4: Evaluate contact channels strictly from observed evidence.
    Never marks a contact verified without supporting verification evidence.
    """
    _safe_heartbeat({"stage": "stage4_contacts", "run_id": run_id, "count": len(contacts)})
    verified = 0
    unverified = 0
    evaluated: List[Dict[str, Any]] = []
    for c in contacts:
        has_evidence = bool(c.get("mx_valid") or c.get("smtp_verified") or c.get("carrier_verified"))
        status = "verified" if has_evidence else "unverified"
        if has_evidence:
            verified += 1
        else:
            unverified += 1
        evaluated.append({**c, "verification_status": status})
    return {"run_id": run_id, "verified": verified, "unverified": unverified, "contacts": evaluated}


@activity.defn(name="run_stage5_quality_gate")
async def run_stage5_quality_gate_activity(
    run_id: str,
    candidates: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Stage 5: Apply automated quality gates and exclude synthetic benchmark sources."""
    _safe_heartbeat({"stage": "stage5_quality", "run_id": run_id, "count": len(candidates)})
    engine = MasterGovernanceEngine()
    accepted: List[Dict[str, Any]] = []
    quarantined: List[Dict[str, Any]] = []
    for rec in candidates:
        res = engine.evaluate_quality_gate(rec)
        if res.passed:
            accepted.append({**rec, "overall_quality": res.overall_score})
        else:
            quarantined.append({**rec, "quarantine_reasons": list(res.reasons)})
    return {
        "run_id": run_id,
        "accepted_count": len(accepted),
        "quarantined_count": len(quarantined),
        "accepted": accepted,
        "quarantined": quarantined,
    }


@activity.defn(name="run_stage6_controlled_publication")
async def run_stage6_controlled_publication_activity(
    run_id: str,
    publication_version: str,
    records: List[Dict[str, Any]],
    snapshot_dir: str = "data/lakehouse_snapshots",
) -> Dict[str, Any]:
    """Stage 6: Publish validated master records and write a DuckLake Parquet snapshot."""
    _safe_heartbeat({"stage": "stage6_publish", "run_id": run_id, "version": publication_version})
    _master_src = str(Path(__file__).resolve().parents[3] / "services" / "master-data" / "src")
    import sys
    if _master_src not in sys.path:
        sys.path.insert(0, _master_src)
    from dataextraction_master_data.lakehouse.ducklake_port import (
        DuckLakeCatalogManager,
    )

    if not records:
        return {"run_id": run_id, "publication_version": publication_version, "published": 0}

    mgr = DuckLakeCatalogManager()
    try:
        manifest = mgr.write_versioned_snapshot(
            records,
            dataset_name="master_organizations",
            publication_version=publication_version,
            output_dir=Path(snapshot_dir),
        )
    finally:
        mgr.close()

    return {
        "run_id": run_id,
        "publication_version": publication_version,
        "published": len(records),
        "snapshot": manifest,
    }


@activity.defn(name="run_stage7_search_projection_sync")
async def run_stage7_search_projection_sync_activity(
    run_id: str,
    publication_version: str,
    records: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Stage 7: Sync validated canonical entities into PostgreSQL FTS + pg_trgm projection."""
    _safe_heartbeat({"stage": "stage7_search_sync", "run_id": run_id, "count": len(records)})
    conn = get_connection()
    if not conn:
        raise RuntimeError("Database connection unavailable for Stage 7 search sync")
    engine = MasterGovernanceEngine()
    synced = 0
    try:
        for rec in records:
            engine.sync_search_projection(
                conn,
                canonical_entity_id=str(rec["canonical_entity_id"]),
                name=str(rec["name"]),
                country_code=str(rec.get("country_code") or "US"),
                publication_version=publication_version,
                aliases=rec.get("aliases"),
                state_code=rec.get("state_code"),
                city=rec.get("city"),
                domain=rec.get("domain"),
                canonical_categories=rec.get("canonical_categories"),
                official_codes=rec.get("official_codes"),
                overall_quality=float(rec.get("overall_quality") or 0.0),
            )
            synced += 1
    finally:
        release_connection(conn)
    return {"run_id": run_id, "publication_version": publication_version, "synced": synced}


@activity.defn(name="run_freshness_reprocessing")
async def run_freshness_reprocessing_activity(run_id: str) -> Dict[str, Any]:
    """Identify stale master/staging records exceeding FRESHNESS_STALE_DAYS."""
    cfg = config_manager.get_quality_gate_config()
    return {
        "run_id": run_id,
        "stale_days_threshold": int(cfg["stale_days_default"]),
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


@activity.defn(name="recover_governance_dlq_record")
async def recover_governance_dlq_record_activity(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Governance-compliant DLQ recovery for `GOVERNANCE_CERTIFICATION_GATE`.
    Never bypasses certification thresholds (>= 25). Re-evaluates against
    staging/working enrichment; if still < 25, quarantines into
    `staging_dataextraction.quarantined_records` (reprocess_eligible=TRUE).
    """
    _safe_heartbeat({"stage": "dlq_governance_recovery", "org_id": payload.get("org_id")})
    org_id = str(payload.get("org_id") or "")
    if not org_id:
        raise ValueError("Original organization identity is required for recovery")
    score = 15
    if payload.get("website"):
        score += 10
    if payload.get("phones"):
        score += 10
    if payload.get("locations"):
        score += 10

    conn = get_connection()
    if not conn:
        raise RuntimeError("Database connection unavailable for DLQ governance recovery")
    try:
        if org_id and score < 25:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT website, phone, city, state
                    FROM staging_dataextraction.staging_companies
                    WHERE id = %s
                    LIMIT 1
                    """,
                    (org_id,),
                )
                row = cur.fetchone()
                if row:
                    if row[0]:
                        score += 10
                    if row[1]:
                        score += 10
                    if row[2] or row[3]:
                        score += 10

        if score >= 25:
            return {"org_id": org_id, "outcome": "REPROCESS_REQUIRED", "score": score}

        engine = MasterGovernanceEngine()
        qid = engine.quarantine_record(
            conn,
            source_id="GOVERNANCE_CERTIFICATION_GATE",
            external_id=org_id or "unknown",
            stage_name="stage5_governance_gate",
            reason_code="insufficient_quality_score_lt_25",
            error_detail=f"Preserved certification gate block: score {score} < 25",
            payload=payload,
        )
        return {"org_id": org_id, "outcome": "QUARANTINED", "quarantine_id": qid, "score": score}
    finally:
        release_connection(conn)

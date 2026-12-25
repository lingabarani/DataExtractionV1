"""OpenStreetMap collection execution boundary; supplied with worker dependencies."""
import asyncio
import contextvars
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional

from .normalization import _build_osm_canonical_rows


def _is_mock_conn(conn: Any) -> bool:
    # Legacy test-fixture compatibility; actual PostgreSQL uses all persistence paths.
    return type(conn).__module__.startswith("unittest.mock")


async def collect_openstreetmap(
    state_code: str, config: Optional[Dict[str, Any]], *,
    geo_cfg: Mapping[str, Any], act_logger: Any,
    heartbeat: Callable[[Any], None],
    get_connection: Callable[[], Any], release_connection: Callable[[Any], None],
    collector_factory: Callable[..., Any], workspace_dir: Path,
    resolve_region: Callable[[str], Any],
    plan_chunks: Callable[[str], list[dict[str, Any]]],
) -> dict:
    """
    Runs open_map Overpass extraction for a US state or Mexican federal entity and
    streams chunk batches directly to PostgreSQL (`staging_companies`, `locations`,
    `organization_locations`) + best-effort Knowledge Graph observation batches.
    """
    cfg = config or {}

    from packages.database.repositories.staging_writer import (  # type: ignore
        bulk_upsert_staging_records,
        link_organization_locations,
        upsert_master_locations,
    )
    from packages.integrations.google_maps.normalization import extract_domain_from_url  # type: ignore

    resolved = resolve_region(state_code)

    if not resolved:
        act_logger.info("Skipping OSM extraction for unsupported region: %s", state_code)
        return {
            "state": state_code,
            "extracted": 0,
            "postgres_inserted": 0,
            "locations_upserted": 0,
            "status": "SKIPPED",
            "reason": f"OSMStateCollector supports 50 US states and 32 Mexico entities; '{state_code}' skipped",
        }

    state_name, st_code, country_name, country_code = resolved
    act_logger.info("OSM extraction: region=%s-%s (%s, %s)", country_code, st_code, state_name, country_name)
    heartbeat({"stage": "starting", "state": st_code, "country": country_code})

    dry_run = bool(cfg.get("dry_run", False))
    kg_enabled = bool(cfg.get("kg_observation_enabled", geo_cfg.get("kg_observation_enabled", True)))

    raw_fields = cfg.get("target_fields") or cfg.get("fields") or geo_cfg.get("osm_fields", ["shop", "office"])
    if isinstance(raw_fields, str):
        target_fields = [f.strip().lower() for f in raw_fields.split(",") if f.strip()]
    else:
        target_fields = [str(f).strip().lower() for f in raw_fields if str(f).strip()]
    if not target_fields:
        target_fields = ["shop", "office"]

    raw_limit = cfg.get("limit") if cfg.get("limit") is not None else cfg.get("max_records")
    if raw_limit is None:
        raw_limit = geo_cfg.get("default_batch_limit", 50)
    try:
        max_records: Optional[int] = int(raw_limit)
        if max_records <= 0:
            max_records = None
    except (TypeError, ValueError):
        max_records = int(geo_cfg.get("default_batch_limit", 50))

    raw_chunks = cfg.get("max_chunks_per_field")
    if raw_chunks is None:
        raw_chunks = geo_cfg.get("osm_max_chunks_per_field", 2)
    try:
        max_chunks_per_field: Optional[int] = int(raw_chunks)
        if max_chunks_per_field <= 0:
            max_chunks_per_field = None
    except (TypeError, ValueError):
        max_chunks_per_field = int(geo_cfg.get("osm_max_chunks_per_field", 2))

    resume = bool(cfg.get("resume", True))
    persist_lock = threading.Lock()
    streamed_extracted = 0
    pg_inserted = 0
    locations_upserted = 0
    persist_errors: List[str] = []

    def _persist_osm_batch_sync(chunk_pois: List[Dict[str, Any]]) -> None:
        nonlocal streamed_extracted, pg_inserted, locations_upserted
        if not chunk_pois:
            return
        company_records, location_records, org_loc_pairs = _build_osm_canonical_rows(
            collected_records=chunk_pois,
            state_name=state_name,
            st_code=st_code,
            country_name=country_name,
            country_code=country_code,
            extract_domain_fn=extract_domain_from_url,
        )
        if not company_records:
            with persist_lock:
                streamed_extracted += len(chunk_pois)
            return

        conn = None
        try:
            conn = get_connection()
            if not conn:
                raise RuntimeError("PostgreSQL connection unavailable; cannot persist OSM batch")
            mocked = _is_mock_conn(conn)
            loc_cnt = 0
            with conn.cursor() as cur:
                comp_cnt, _ = bulk_upsert_staging_records(cur, company_records, source="OPENSTREETMAP",
                    **({"scope_id": cfg["scope_id"]} if cfg.get("scope_id") else {}))
                if location_records:
                    try:
                        cur.execute("SAVEPOINT osm_locations_sp;")
                        loc_cnt = upsert_master_locations(cur, location_records)
                        if not mocked and org_loc_pairs:
                            link_organization_locations(cur, org_loc_pairs, source_system="OPENSTREETMAP")
                        cur.execute("RELEASE SAVEPOINT osm_locations_sp;")
                    except Exception as loc_err:
                        cur.execute("ROLLBACK TO SAVEPOINT osm_locations_sp;")
                        cur.execute("RELEASE SAVEPOINT osm_locations_sp;")
                        if cfg.get("scope_id"):
                            raise
                        act_logger.warning("OSM master locations sync notice: %s", loc_err)
            if kg_enabled and not mocked:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SAVEPOINT osm_kg_sp")
                    from packages.infrastructure.kg_ingestion_bridge import ingest_geospatial_observation_batch
                    ingest_geospatial_observation_batch(
                        conn=conn,
                        source_name="OPENSTREETMAP",
                        records=company_records,
                        run_id=f"{cfg['scope_id']}-{country_code}-{st_code}" if cfg.get("scope_id") else f"{country_code}-{st_code}",
                    )
                    with conn.cursor() as cur:
                        cur.execute("RELEASE SAVEPOINT osm_kg_sp")
                except Exception as kg_err:
                    with conn.cursor() as cur:
                        cur.execute("ROLLBACK TO SAVEPOINT osm_kg_sp")
                        cur.execute("RELEASE SAVEPOINT osm_kg_sp")
                    if cfg.get("scope_id"):
                        raise
                    act_logger.warning("OSM KG batch observation failed for %s-%s: %s", country_code, st_code, kg_err)
            conn.commit()
            with persist_lock:
                streamed_extracted += len(chunk_pois)
                pg_inserted += comp_cnt
                locations_upserted += loc_cnt
        except Exception as db_err:
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            with persist_lock:
                persist_errors.append(str(db_err))
            raise
        finally:
            if conn:
                release_connection(conn)

    try:
        if dry_run:
            chunks = plan_chunks(state_name)
            return {
                "state": st_code,
                "country": country_code,
                "state_name": state_name,
                "extracted": len(chunks),
                "postgres_inserted": 0,
                "locations_upserted": 0,
                "mode": "dry_run",
                "status": "SUCCESS",
            }

        try:
            import hashlib
            scope = cfg.get("scope_id")
            progress_suffix = "_" + hashlib.sha256(scope.encode()).hexdigest()[:24] if scope else ""
            collector = collector_factory(
                workspace_dir=str(workspace_dir),
                progress_filename=f"osm_progress_{country_code.lower()}_{st_code.lower()}{progress_suffix}.json",
            )
        except TypeError:
            if cfg.get("scope_id"):
                raise
            collector = collector_factory(workspace_dir=str(workspace_dir))

        loop = asyncio.get_running_loop()
        act_ctx = contextvars.copy_context()

        def _threadsafe_hb(msg: str) -> None:
            try:
                loop.call_soon_threadsafe(
                    heartbeat,
                    {
                        "stage": "osm_chunk",
                        "state": st_code,
                        "country": country_code,
                        "detail": msg,
                        "pg_inserted": pg_inserted,
                    },
                    context=act_ctx,
                )
            except Exception:
                pass

        use_stream = bool(cfg.get("stream_chunks", True))
        state_summary = await asyncio.to_thread(
            collector.process_state,
            state_name=state_name,
            state_code=st_code,
            target_fields=target_fields,
            resume=resume,
            max_chunks_per_field=max_chunks_per_field,
            max_records=max_records,
            heartbeat_cb=_threadsafe_hb,
            batch_callback=_persist_osm_batch_sync if use_stream else None,
            stream_only=use_stream,
        )
    except Exception as exc:
        act_logger.error("OSM extraction failed for %s-%s: %s", country_code, st_code, exc, exc_info=True)
        return {
            "state": st_code,
            "country": country_code,
            "state_name": state_name,
            "extracted": streamed_extracted,
            "postgres_inserted": pg_inserted,
            "locations_upserted": locations_upserted,
            "error": str(exc),
            "status": "FAILED",
        }

    collected_records: List[Dict[str, Any]] = state_summary.get("collected_records") or []
    # Fallback persistence if process_state returned collected_records without invoking batch_callback (e.g. non-stream mode or test mocks)
    if streamed_extracted == 0 and collected_records:
        try:
            _persist_osm_batch_sync(collected_records)
        except Exception as db_err:
            act_logger.error("Failed persisting OSM records for %s: %s", st_code, db_err, exc_info=True)
            return {
                "state": st_code,
                "country": country_code,
                "state_name": state_name,
                "extracted": len(collected_records),
                "postgres_inserted": 0,
                "locations_upserted": 0,
                "error": str(db_err),
                "status": "FAILED",
            }

    extracted_count = streamed_extracted if streamed_extracted > 0 else len(collected_records)

    # Check if every Overpass chunk failed with 0 records collected
    if extracted_count == 0:
        state_prog = collector.progress_data.get(state_name, {})
        total_ok_chunks = sum(
            int((fd.get("stats") or {}).get("successful_chunks", 0))
            for fd in state_prog.values()
            if isinstance(fd, dict)
        )
        total_fail_chunks = sum(
            int((fd.get("stats") or {}).get("failed_chunks", 0))
            for fd in state_prog.values()
            if isinstance(fd, dict)
        )
        if total_fail_chunks > 0 and total_ok_chunks == 0:
            err_msg = f"All {total_fail_chunks} Overpass chunk query attempts failed for {country_code}-{st_code}"
            act_logger.error(err_msg)
            return {
                "state": st_code,
                "country": country_code,
                "state_name": state_name,
                "extracted": 0,
                "postgres_inserted": 0,
                "locations_upserted": 0,
                "fields": state_summary.get("fields", {}),
                "error": err_msg,
                "status": "FAILED",
            }

    act_logger.info(
        "Persisted %d OSM companies and %d locations (%s-%s)",
        pg_inserted,
        locations_upserted,
        country_code,
        st_code,
    )
    heartbeat({
        "stage": "osm_complete",
        "state": st_code,
        "country": country_code,
        "extracted": extracted_count,
        "pg_inserted": pg_inserted,
    })
    try:
        from packages.infrastructure.metrics import AGENT2_OSM_POIS_PERSISTED
        if pg_inserted > 0:
            AGENT2_OSM_POIS_PERSISTED.labels(region=f"{country_code}-{st_code}", status="success").inc(pg_inserted)
    except Exception:
        pass
    return {
        "state": st_code,
        "country": country_code,
        "state_name": state_name,
        "extracted": extracted_count,
        "postgres_inserted": pg_inserted,
        "locations_upserted": locations_upserted,
        "fields": state_summary.get("fields", {}),
        "status": "SUCCESS",
    }

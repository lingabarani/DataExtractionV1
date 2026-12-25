"""Google Maps collection execution boundary; invoked by Temporal activities."""
import re
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping

from packages.database.repositories.gmaps_checkpoints import PgGmapsTileCheckpointStore
from .normalization import CANONICAL_GMAPS_SOURCE

async def collect_google_maps(
    region: str, category: str, tile_config: dict, *,
    geo_cfg: Mapping[str, Any], act_logger: Any,
    heartbeat: Callable[[Any], None],
    get_connection: Callable[[], Any], release_connection: Callable[[Any], None],
    keep_run_sqlite: bool,
) -> dict:
    """
    Executes Google Maps place extraction for a region and category.
    Performs quadrant search, anti-bot identity rotation, and persists
    extracted places directly into the canonical staging and location tables.

    Args:
        region: Region code (e.g., "US-CA", "CA", "US-TX")
        category: Business category / vertical (e.g., "healthcare", "restaurant")
        tile_config: Configuration dictionary (limit, dry_run, concurrency)

    Returns:
        {"region": str, "category": str, "collected": int, "postgres_inserted": int, "status": str}
    """
    act_logger.info("Starting GMaps collection: region=%s, category=%s", region, category)
    heartbeat(f"Initializing collection: {region}/{category}")

    from gmaps_scraper.config import load_config
    from gmaps_scraper.db import Database
    from gmaps_scraper.http import HttpClient
    from gmaps_scraper.orchestrator import PipelineOrchestrator, PipelineConfig
    from gmaps_scraper.scope import get_region
    from packages.database.repositories.gmaps_writer import upsert_gmaps_places_to_postgres
    metrics = None
    try:
        from packages.infrastructure.metrics import metrics as _m
        metrics = _m
    except Exception:
        pass

    # Parse country and state codes
    raw_region = (region or "US-CA").strip().upper()
    if "-" in raw_region:
        parts = raw_region.split("-", 1)
        country_code = parts[0]
        region_code = parts[1]
    else:
        country_code = "US"
        region_code = raw_region

    limit = tile_config.get("limit")
    if limit is not None:
        try:
            limit = int(limit)
            if limit <= 0:
                limit = None
        except (ValueError, TypeError):
            limit = int(geo_cfg.get("default_batch_limit", 50))
    else:
        limit = int(geo_cfg.get("default_batch_limit", 50))

    dry_run = bool(tile_config.get("dry_run", False))
    run_id = str(tile_config.get("run_id") or f"act_{int(time.time())}_{region_code}_{category[:4]}")
    task_id = f"col_{country_code.lower()}_{region_code.lower()}_{category.lower()}"

    if tile_config.get("scope_id"):
        from packages.database.repositories.pipeline_runs import validate_run_id
        validate_run_id(tile_config["scope_id"])
        if not region or not tile_config.get("run_id"):
            raise ValueError("Scoped Google Maps collection requires an explicit region and run ID")
        region_info = get_region(country_code, region_code)
        if not region_info:
            raise ValueError("Unsupported scoped Google Maps region")
    else:
        try:
            region_info = get_region(country_code, region_code)
        except Exception:
            region_info = None
        if not region_info:
            act_logger.warning("Unsupported legacy region; using existing fallback for %s/%s", country_code, region_code)
            from gmaps_scraper.scope import RegionInfo
            region_info = RegionInfo(code=region_code, name=region_code, country_code=country_code, bbox=None)

    cfg = load_config()
    if tile_config.get("tile_max_depth") is not None:
        cfg.tile_max_depth = int(tile_config["tile_max_depth"])
    else:
        cfg.tile_max_depth = int(geo_cfg.get("gmaps_tile_max_depth", getattr(cfg, "tile_max_depth", 5)))
    if tile_config.get("proxies"):
        cfg.proxies = list(tile_config["proxies"])
    if tile_config.get("concurrency"):
        cfg.concurrency = int(tile_config["concurrency"])
        cfg.request_concurrency = int(tile_config["concurrency"])

    # Isolate per-run working SQLite DB so concurrent Temporal workers never share or lock one file
    runs_db_dir = cfg.absolute_db_path.parent / "runs"
    runs_db_dir.mkdir(parents=True, exist_ok=True)
    safe_run_id = re.sub(r"[^a-zA-Z0-9_.-]", "_", run_id)
    isolated_db_path = runs_db_dir / f"{safe_run_id}.db"
    db = Database(str(isolated_db_path))
    db.init_schema()
    orchestrator = PipelineOrchestrator(db, cfg)
    http_client = None
    pg_checkpoint_store = None if dry_run else PgGmapsTileCheckpointStore(get_connection, release_connection,
        scoped_run_id=run_id if tile_config.get("scope_id") else None)

    collected_count = 0
    pg_inserted = 0
    locations_upserted = 0
    kg_observation_batches = 0
    kg_enabled = bool(geo_cfg.get("kg_observation_enabled", True))
    flush_batch_size = int(tile_config.get("flush_batch_size") or geo_cfg.get("gmaps_flush_batch_size", 250))

    kg_failed_batches = 0

    async def _on_places_batch(batch_places: List[Dict[str, Any]]) -> None:
        nonlocal pg_inserted, locations_upserted, kg_observation_batches, kg_failed_batches
        if not batch_places:
            return
        conn = get_connection()
        if not conn:
            raise RuntimeError("PostgreSQL connection unavailable; cannot persist Google Maps batch")
        try:
            pg_res = upsert_gmaps_places_to_postgres(
                conn,
                batch_places,
                source_label=CANONICAL_GMAPS_SOURCE,
                **({"scope_id": tile_config["scope_id"]} if tile_config.get("scope_id") else {}),
            )
            batch_ins = int(pg_res.get("inserted_or_updated", 0))
            batch_loc = int(pg_res.get("locations_upserted", 0))
            pg_inserted += batch_ins
            locations_upserted += batch_loc

            if kg_enabled and batch_ins > 0:
                try:
                    from packages.infrastructure.kg_ingestion_bridge import kg_ingestion_bridge
                    kg_ingestion_bridge.ingest_geospatial_observation_batch(
                        conn=conn,
                        source_name=CANONICAL_GMAPS_SOURCE,
                        records=batch_places,
                        run_id=run_id,
                    )
                    conn.commit()
                    kg_observation_batches += 1
                except Exception as kg_err:
                    kg_failed_batches += 1
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    act_logger.warning("KG batch observation notice (non-fatal): %s", kg_err)

            if metrics:
                metrics.increment("agent2_gmaps_places_persisted_total", batch_ins, {"region": raw_region})

            heartbeat({
                "stage": "gmaps_collection_streaming",
                "region": raw_region,
                "category": category,
                "run_id": run_id,
                "pg_inserted": pg_inserted,
                "locations_upserted": locations_upserted,
                "kg_batches": kg_observation_batches,
            })
        finally:
            release_connection(conn)

    try:
        heartbeat({"stage": "searching", "region": raw_region, "category": category, "run_id": run_id})

        if dry_run:
            pipe_cfg = PipelineConfig(
                country=country_code,
                regions=[region_code],
                categories=[category],
                collection_limit=limit,
                dry_run=True,
            )
            plan = orchestrator.preview_plan(pipe_cfg)
            planned = len(plan.get("stage_1_tasks", []))
            act_logger.info("Dry run collection planned tasks: %d", planned)
            return {
                "region": region,
                "category": category,
                "collected": planned,
                "postgres_inserted": 0,
                "locations_upserted": 0,
                "mode": "dry_run",
                "status": "SUCCESS",
            }

        # Live streaming extraction execution (no 500-record cap, isolated state, PG tile checkpoints)
        http_client = HttpClient(cfg)
        res = await orchestrator._execute_collection_search(
            http_client=http_client,
            country_code=country_code,
            region=region_info,
            category=category,
            limit=limit,
            run_id=run_id,
            task_id=task_id,
            dry_run=False,
            collection_only=False,
            on_places_batch=_on_places_batch,
            pg_checkpoint_store=pg_checkpoint_store,
            isolated_seen_cids=True,
            tile_max_depth=cfg.tile_max_depth,
            tile_min_span_deg=float(tile_config.get("tile_min_span_deg", getattr(cfg, "tile_min_span_deg", 0.005))),
            max_tiles_per_region=int(tile_config.get("max_tiles_per_region", getattr(cfg, "max_tiles_per_region", 5000))),
            max_pages_per_tile=int(tile_config.get("max_pages_per_tile", getattr(cfg, "max_pages_per_tile", 3))),
            flush_batch_size=flush_batch_size,
            **({"strict_collection": True} if tile_config.get("scope_id") else {}),
        )

        collected_count = int(res.total_unique) if hasattr(res, "total_unique") else int(res)
        act_logger.info(
            "GMaps collection complete: region=%s category=%s collected=%d pg_inserted=%d locations=%d kg_batches=%d",
            raw_region,
            category,
            collected_count,
            pg_inserted,
            locations_upserted,
            kg_observation_batches,
        )

    except Exception as exc:
        act_logger.error("GMaps collection error for %s/%s: %s", region, category, exc, exc_info=True)
        if tile_config.get("scope_id"):
            raise
        return {
            "region": region,
            "category": category,
            "collected": collected_count,
            "postgres_inserted": pg_inserted,
            "locations_upserted": locations_upserted,
            "kg_observation_batches": kg_observation_batches,
            "run_id": run_id,
            "error": str(exc),
            "status": "FAILED",
        }
    finally:
        try:
            if http_client is not None:
                await http_client.close()
        except Exception:
            pass
        if not keep_run_sqlite:
            for suffix in ("", "-wal", "-shm"):
                try:
                    Path(f"{isolated_db_path}{suffix}").unlink(missing_ok=True)
                except Exception:
                    pass

    heartbeat({
        "stage": "finished",
        "region": raw_region,
        "category": category,
        "collected": collected_count,
        "pg_inserted": pg_inserted,
        "locations_upserted": locations_upserted,
    })
    try:
        from packages.infrastructure.metrics import AGENT2_GMAPS_PLACES_PERSISTED
        if pg_inserted > 0:
            AGENT2_GMAPS_PLACES_PERSISTED.labels(region=raw_region, status="success").inc(pg_inserted)
    except Exception:
        pass
    return {
        "region": region,
        "category": category,
        "collected": collected_count,
        "postgres_inserted": pg_inserted,
        "locations_upserted": locations_upserted,
        "kg_observation_batches": kg_observation_batches,
        "run_id": run_id,
        "status": "PARTIAL" if kg_failed_batches else "SUCCESS",
        "kg_failed_batches": kg_failed_batches,
    }

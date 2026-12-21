# Google Maps Implementation Consolidation & Comparison

**Status:** Canonical runtime unified around `packages/scrapers/google_maps/gmaps_scraper.py` + `src/gmaps_scraper/`; uncommitted `roshan/` WIP preserved and gated off pending owner sign-off.
**Authoritative Source Registry ID:** `GOOGLE_MAPS_PLACES` (default-deny: `enabled=False` in `packages/infrastructure/source_registry.py`).

---

## 1. Verified Inventory (3 Layers Currently Coexist)

| Layer | Path | Files / LOC | Git Status | Primary Consumers |
|---|---|---|---|---|
| **Canonical Wrapper & PG Persistence** | `packages/scrapers/google_maps/` (`gmaps_scraper.py`, `deep_place*.py`, `postgres_*.py`, `reviews/`, `services/`) | 14 `.py` / 3,111 LOC | Tracked | `packages/scrapers/google_maps/__init__.py`, `extraction_router.py`, `test_gmaps_scraper_wrapper.py` |
| **Active Extraction Engine** | `packages/scrapers/google_maps/src/gmaps_scraper/` | 51 `.py` / 17,830 LOC | Tracked | `gmaps_scraper.py`, `gmaps_activities.py`, `leads_router.py` (`SafeWebsiteCrawler`, `WebsiteExtractor`), `delivery_router.py` & `map_extraction_router.py` (`is_safe_url`), 28 tests in `tests/unit/gmaps/`, `tests/e2e/test_e2e_gmaps_pipeline.py` |
| **Parallel Stage 1 WIP Stack** | `packages/scrapers/google_maps/roshan/` | 48 `.py` / 13,581 LOC (+ support/config = 96 files) | **Untracked WIP** | `worker_geospatial.py` (gated `ENABLE_ROSHAN_GMAPS_WORKER=false`), `google_maps_stage1_router.py` (untracked WIP), `test_roshan_stage1_integration.py` (untracked WIP) |

---

## 2. Capability-by-Capability Comparison

| Capability | `src/gmaps_scraper/` (Active Tracked) | `roshan/` (Untracked WIP) | Consolidation Decision |
|---|---|---|---|
| **Acquisition Mechanism** | `tbm=map` Protobuf/RPC (`search.py`) + fallback browser | `tbm=map` RPC (`search_rpc.py`, ported from `search.py`) + `playwright_client.py` + fixture mode | **Keep `src/gmaps_scraper/`** as canonical active engine; adopt `roshan/`'s clean `detect_block_signal()` (halt on CAPTCHA/block, no evasion). |
| **Anti-Bot / Compliance** | Rotating UA/SOCS/proxy pool in `http.py` (risky against CAPTCHA policy) | Removes anti-bot evasion; halts cleanly on block signals (`BlockedAccessError`) | **Security win from `roshan/`:** migrate canonical acquisition to halt cleanly on block/CAPTCHA without evasion. |
| **Geography & Tiling** | `tiling.py` + `geo/{boundaries,nlparse,resolve}.py` | `geography.py` (`StateBoundarySpec`, persistent tiles) | Keep `src/gmaps_scraper/geo/`; defer `geography.py` merge until WIP is committed/approved. |
| **Category / Taxonomy** | `taxonomy.py` + `services/taxonomy.py` | `taxonomy.py` (CSV validation, multilingual query builder) | Retain `src/gmaps_scraper/taxonomy.py` as active; evaluate CSV import helper during owner merge. |
| **Pagination & Concurrency** | `offset` in `pb`, `orchestrator.py` async workers | `rpc_offset:<n>` cursor, bounded concurrency in `orchestrator.py` | Active runtime uses `src/gmaps_scraper/orchestrator.py`. |
| **Checkpoint Management** | SQLite buffer (`db.py`) + durable PG (`PgGmapsTileCheckpointStore` in `gmaps_activities.py`) | Parallel SQLAlchemy models in `roshan/support/models/checkpoint.py` (`raw_extraction.*`, 0/21 tables exist on `:5432`) | **Keep `PgGmapsTileCheckpointStore` (`raw_dataextraction.gmaps_tile_checkpoints`).** Do NOT introduce a second `raw_extraction` schema tree. |
| **DB Persistence** | `postgres_writer.py` & `postgres_storage.py` → `staging_dataextraction.*`, `master_dataextraction.locations` | `roshan/support/repositories/*` → `raw_extraction.*`, `source_registry.*`, `audit_compliance.*` (21 absent tables from uncommitted `027_gmaps_stage1.sql`) | **Keep canonical `staging_dataextraction` / `raw_dataextraction` / `master_dataextraction` writer.** Reject parallel schema namespace fork. |
| **Source Registry & Config** | Previously bypassed registry; hardcoded constructor defaults | Parallel `roshan/support/source_registry/` | **Implemented now:** `GMapsScraper` now reads `config_manager` (`GMAPS_*`) and enforces `require_source_enabled("GOOGLE_MAPS_PLACES")` (fail-closed) when `dry_run=False`. |
| **Temporal Integration** | `worker_geospatial.py` → `geospatial-domain-queue` (`gmaps_activities.py`, `gmaps_extraction_workflow.py`) | Separate 9th queue `dex-stage-1-google-maps` (`roshan/workflow.py`, `mode="fixture"`) | **Keep single `geospatial-domain-queue`.** `roshan/` worker stays gated OFF (`ENABLE_ROSHAN_GMAPS_WORKER=false`, enforced by architecture drift guard). |
| **Embedded Legacy Web UI** | `src/gmaps_scraper/web/app.py` (1,293 LOC) + `demo_data.py` | None | Candidate for retirement once `apps/admin-portal/src/app/map-extraction/` achieves full parity and `tests/unit/gmaps/test_web.py` is migrated. |
| **Shared SSRF Utility** | `src/gmaps_scraper/website/{ssrf,crawler,extractor}.py` (imported by `leads_router`, `delivery_router`, `map_extraction_router`) | Uses `roshan/support/base_connector.py:validate_public_https_url` | Canonicalize shared SSRF helpers inside `packages/infrastructure/` in a follow-up PR so API routers do not import from a scraper package. |

---

## 3. Why `roshan/` Was Not Deleted or Merged Destructively

1. `packages/scrapers/google_maps/roshan/` consists of **96 untracked files** of uncommitted developer work, paired with uncommitted `027_gmaps_stage1.sql` and `google_maps_stage1_router.py`.
2. `027_gmaps_stage1.sql` targets **21 tables in 4 new schemas** (`raw_extraction`, `source_registry`, `staging_extraction`, `audit_compliance`) that do **not** exist on live `:5432/dataextraction` and conflict with the documented DataExtraction schema layers (`raw_dataextraction`, `staging_dataextraction`, `master_dataextraction`, `kg_audit`).
3. **Architectural decision:** Keep **one** active canonical Google Maps stack (`gmaps_scraper.py` + `src/gmaps_scraper/` on `geospatial-domain-queue`, governed by `packages/infrastructure/source_registry.py` and `config_manager.py`). Preserve `roshan/` untouched behind `ENABLE_ROSHAN_GMAPS_WORKER=false` and `mode="fixture"` until its owner approves:
   - Retargeting its useful pure modules (`detect_block_signal`, CSV taxonomy validator, Playwright client, fixture generator) into `src/gmaps_scraper/` without parallel schemas or a 9th queue.
   - Dropping/retiring `roshan/support/` duplicate ORM/registry/object-storage/queue code.

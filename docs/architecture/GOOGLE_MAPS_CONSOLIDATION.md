# Google Maps Implementation Consolidation & Completion Report

- **Priority Status (Google Maps Unification):** **`COMPLETE (Local Runtime Verified; Live Schema Cutover Pending Approval)`**
- **Canonical Stack:** `packages/scrapers/google_maps/gmaps_scraper.py` + `packages/scrapers/google_maps/src/gmaps_scraper/`
- **Authoritative Source Registry ID:** `GOOGLE_MAPS_PLACES` (`enabled=False` default-deny in `packages/infrastructure/source_registry.py`)
- **Single Temporal Queue:** `geospatial-domain-queue` (`packages/temporal/workers/worker_geospatial.py`)
- **Recoverable WIP Snapshot:** `gmaps_roshan_wip_20261222.zip` (`430,185` bytes, `SHA256=EC190326992FB643EB10D756A91AB32A651D4C3536861DFC15CDD3F8F2B30FC0`) + `wip_diffs.patch` (archived in conversation artifact scratch directory before any removal).

---

## 1. Consolidated Capabilities (Integrated from `roshan/` into Canonical `src/gmaps_scraper/`)

| Capability | Source | Canonical Destination | Notes |
|---|---|---|---|
| **Block / CAPTCHA Signal Detection** | `roshan/search_rpc.py` | `src/gmaps_scraper/search.py:detect_block_signal()` (reused by `http.py:_is_blocked_response()`) | Halts cleanly on `sorry/index`, `/sorry/`, `recaptcha`, `unusual traffic`, `detected unusual`, `accounts.google.com` without evasion. |
| **Taxonomy CSV Validator & Multilingual Queries** | `roshan/taxonomy.py` | `src/gmaps_scraper/taxonomy_csv.py` | Pure stdlib implementation (zero SQLAlchemy / zero parallel schema deps): `validate_taxonomy_csv_rows`, `parse_taxonomy_csv_bytes`, `extract_csv_from_bytes`, `build_localized_search_query` (US `en`/`us`, MX `es`/`mx`). |
| **US (50) & Mexico (32) State Boundaries** | `roshan/geography.py` | `src/gmaps_scraper/state_boundaries.py` | Pure stdlib implementation: `StateBoundarySpec`, `STATE_BOUNDARIES` (82 entities), irregular polygons (TX/CA/FL/AK/MI/BCN/YUC), `list_states_for_country`, `resolve_state_boundary`, `haversine_km`, `point_in_state_boundary`. |
| **Central Config & Authoritative Source Registry** | New hardening | `packages/scrapers/google_maps/gmaps_scraper.py` + `packages/infrastructure/source_registry.py` | Reads `GMAPS_RATE_LIMIT_RPS`, `GMAPS_CIRCUIT_FAILURE_THRESHOLD`, `GMAPS_CIRCUIT_COOLDOWN_SECONDS` from `config_manager`; fails closed (`SourceNotEnabledError`) when `dry_run=False`. |
| **Shared SSRF Security Utility** | `src/gmaps_scraper/website/ssrf.py` | `packages/infrastructure/ssrf.py` | Moved out of scraper package; all 9 external consumers (including API routers) migrated to `packages.infrastructure.ssrf`. |

---

## 2. Retired Competing Runtime & Schema Proposal

| Retired Item | Disposition | Verification |
|---|---|---|
| `packages/scrapers/google_maps/roshan/` (96 files, 13,581 LOC) | Archived in SHA-256 verified zip & removed from active tree | `test_no_competing_roshan_runtime_or_ninth_queue` passes |
| `packages/api/routers/google_maps_stage1_router.py` & `schemas/google_maps_stage1.py` | Archived & removed; wiring removed from `packages/api/main.py` | Live probe: `GET /api/stage1/google-maps/health` → `HTTP 404` |
| `ENABLE_ROSHAN_GMAPS_WORKER` / 9th queue `dex-stage-1-google-maps` | Removed from `packages/temporal/workers/worker_geospatial.py` | `WORKER_GEOSPATIAL_IMPORT_OK=True`; single queue `geospatial-domain-queue` |
| `packages/infrastructure/migrations/027_gmaps_stage1.sql` | Moved to [retired_027_gmaps_stage1_proposal.sql](../database/retired_027_gmaps_stage1_proposal.sql) | Authoritative `migrations/` clean (`001`–`026`) with zero parallel schema forks |
| `tests/unit/gmaps/test_roshan_stage1_integration.py` | Replaced by canonical `tests/unit/gmaps/test_gmaps_unified_stage1.py` | Tests `state_boundaries`, `taxonomy_csv`, `detect_block_signal`, `ssrf`, and fail-closed `GMapsScraper` |

---

## 3. Reconciliation of `027_gmaps_stage1.sql` Against Canonical Schemas

`027_gmaps_stage1.sql` proposed **21 tables in 4 parallel schemas** (`raw_extraction`, `source_registry`, `staging_extraction`, `audit_compliance`) — **0/21 existed on live `:5432/dataextraction`**. Mapping to canonical architecture:
- `raw_extraction.gmaps_geo_tiles` / `collection_checkpoints` → existing `raw_dataextraction.gmaps_tile_checkpoints` (`PgGmapsTileCheckpointStore`).
- `source_registry.sources` / `source_policies` → authoritative `packages/infrastructure/source_registry.py`.
- `staging_extraction.dead_letter_records` → existing `ops_dataextraction` DLQ (`packages/infrastructure/dead_letter_queue.py`).
- `audit_compliance.field_provenance` → existing `kg_audit` + `kg_lineage` + `LocalEvidenceRepository` SHA-256 manifests.
- `raw_extraction.gmaps_discovered_businesses` / deep tables → existing `staging_dataextraction.*` & `master_dataextraction.locations` (`postgres_writer.py`).

No live database schema changes were executed.

---

## 4. Remaining Deferred Items (Non-Blocking for Unification)

- `src/gmaps_scraper/web/app.py` (1,293 LOC legacy embedded web UI) — retire after confirming `apps/admin-portal` `/map-extraction` parity and migrating `tests/unit/gmaps/test_web.py`.
- `SafeWebsiteCrawler` / `WebsiteExtractor` (still imported by `leads_router.py` and `website_intelligence_activities.py`) — extract to `packages/enrichment/` or `packages/infrastructure/` in a follow-up PR.
- Actual live Google Maps scraping remains disabled (`default_deny`) until source-rights approval is recorded.


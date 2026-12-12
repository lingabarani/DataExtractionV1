# Google Maps Stage 1 – Complete End-to-End & Deep Profile Architecture

## 1. Overview
Stage 1 Source A (`google_maps`) implements policy-authorized, resumable B2B business discovery and deep per-company profile extraction across **United States (all 50 states)** and **Mexico (all 32 federal entities)** driven dynamically from the versioned CSV taxonomy (`data/taxonomy/global_b2b_google_maps_taxonomy_v2_expanded.csv`).

- **No Google Places API Keys or GCP Billing**: Uses the `search_rpc` (`https://www.google.com/search?tbm=map&...&pb=...`) discovery adapter, public HTTPS place detail / reviews adapters, or offline `fixture` mode (`GOOGLE_MAPS_COLLECTION_MODE`). Official Google Places API v1 (`LIVE_API`) is removed and rejected cleanly.
- **No Anti-Bot Evasion or OpenStreetMap/Overpass**: `IdentityRotator` / fingerprint spoofing are prohibited and omitted. HTTP `401`/`403`, redirects to `sorry/index` or `accounts.google.com`, or body block signals (`recaptcha`, `unusual traffic`) raise `BlockedAccessError` immediately. OpenStreetMap/Overpass remain blocked unconditionally by `SourcePolicyError`.
- **No Cross-Source Merging or Website Crawling**: Stage 1 preserves all raw business occurrences and deep extractions per `(task_id, place_id)` inside `raw_extraction.*`, `audit_compliance.field_provenance`, and `data/raw/google_maps/`. Cross-source merging belongs to Stage 3; website crawling belongs to Stage 2.

---

## 2. Execution Flow & Sequencing

```text
Country Sequence (configurable, default: US -> MX)
 └─ State / Federal Entity (sequential: AL -> AK -> ... -> WY, then AGU -> ... -> ZAC)
     ├─ Step A: Resolve State Boundary & Prepare Deterministic Geo Tiles (internal DB only)
     └─ Step B: Sequential Approved Main Categories (CAT001 .. CAT080)
          ├─ Target 0: General Search (*_GEN) across all state tiles (bounded asyncio.Semaphore concurrency)
          ├─ Targets 1..N: Active Country-Applicable Subcategories & Level 3 rows across all state tiles
          ├─ For Each Discovered Business (automatic via orchestrator or standalone Temporal activity):
          │    ├─ Persist immutable raw discovery JSONL + raw_extraction.raw_observations
          │    ├─ Fetch Business Details (A-E, G-J) -> persist raw detail JSONL BEFORE parsing
          │    ├─ Paginate Reviews (cursor-based, incremental per-page persistence & dedupe)
          │    └─ Persist structured child rows + field provenance + 10-section completeness & checkpoints
          ├─ Adaptive Quadtree Subdivision (depth < max_subdivision_depth when threshold met; leaf marked limit_reached)
          └─ Wait for ALL tasks & child tiles in current Category to reach terminal status before starting next Category
```

---

## 3. Search Discovery & Deep Detail / Reviews Parsing
- **Discovery Modules**: `packages/agents/stage_1_discovery/google_maps/search_rpc.py`, `parser.py`, `connector.py`.
- **Deep Extraction Modules**:
  - `packages/agents/stage_1_discovery/google_maps/deep_models.py`: Typed Pydantic schemas (`BusinessDetailExtraction`, `ReviewsPageResult`, `ExtractedReviewItem`, `ExtractedServiceItem`, `ExtractedProductItem`, `ExtractedAttributeItem`, `ExtractedMediaItem`) and `compute_completeness_percent` / `derive_overall_detail_status`.
  - `packages/agents/stage_1_discovery/google_maps/deep_parser.py`: Parses fixture detail payloads, Schema.org `LocalBusiness` JSON-LD HTML (`parse_business_detail_payload`, `gmaps_detail_v1`), and paginated review payloads (`parse_reviews_page_payload`, `gmaps_reviews_v1`) with strict `BlockedAccessError` detection and zero field fabrication.
  - `packages/agents/stage_1_discovery/google_maps/deep_extractor.py`: Checkpointed per-business coordinator (`enrich_discovered_business_deep`) that executes detail fetch, incremental review pagination, transient retry backoff, and isolated blocked/parse-failure handling without failing sibling businesses or states.
- **Supported Sections & Extracted Fields**:
  - **Basic Info**: `business_name`, `primary_category`, `additional_categories`, `description`, `business_type`, `business_status`, `establishment_info`, `listing_url`, `place_id`, `cid`, `ftid`.
  - **Address & Location**: `address`, `street_address`, `street_number`, `street_name`, `city`, `county_district`, `state_code`, `postal_code`, `country_code`, `latitude`, `longitude`, `location_map_url`, `plus_code`, `branch_info`.
  - **Contacts**: `phone`, `additional_phones_json`, `international_phone`, `website`, `appointment_url`, `booking_url`, `contact_url`, `emails_json` (only if exposed by permitted source; never fabricated).
  - **Operating Hours & Pricing**: `opening_hours_json`, `timezone`, `is_open_now`, `temporarily_closed`, `permanently_closed`, `special_hours_json`, `holiday_hours_json`, `price_info`.
  - **Ratings & Reviews**: `rating`, `review_count`, `rating_distribution_json` (`5`..`1`), plus normalized paginated rows in `gmaps_business_reviews` with owner responses, likes, reviewer profile links, photos, and publication timestamps.
  - **Services, Products, Attributes, Media & Extras**: Normalized tables `gmaps_business_services`, `gmaps_business_products`, `gmaps_business_attributes`, `gmaps_business_media` (`exterior`, `interior`, `service`, `product`, `team`, `customer`, `other`), plus `popular_times_json`, `live_busyness_json`, `questions_answers_json`, `highlights_json`, `announcements_json`, `related_businesses_json`.

---

## 4. Boundary Resolution & Adaptive Geographic Tiling
- **Module**: `packages/agents/stage_1_discovery/google_maps/geography.py`
- Supports all **50 US states** and **32 Mexican federal entities**.
- `generate_state_tiles(...)` prepares root coverage tiles (`depth=0`) validated by `validate_state_tile_coverage(...)`.
- Tiles remain strictly internal in `raw_extraction.gmaps_geo_tiles` and are **never exposed as visible folders in `/api/v1/google-maps/storage` or `/google-maps`**.

---

## 5. PostgreSQL Storage, Provenance & Completeness (`0009_gmaps_deep_extraction`)
- **Primary & Child Tables (`raw_extraction` schema)**:
  - `gmaps_discovered_businesses` (extended with structured address, contacts, hours, rating distribution, extras, `detail_extraction_status`, `completeness_percent`, `section_statuses_json`, `extraction_metrics_json`, `detail_raw_observation_id`, `extracted_at`)
  - `gmaps_business_reviews` (unique per `(discovered_business_id, review_id)`)
  - `gmaps_business_services` (unique per `(discovered_business_id, service_category, service_name)`)
  - `gmaps_business_products` (unique per `(discovered_business_id, product_category, product_name)`)
  - `gmaps_business_attributes` (unique per `(discovered_business_id, attribute_group, attribute_key)`)
  - `gmaps_business_media` (unique per `(discovered_business_id, photo_id)`)
  - `gmaps_extraction_section_checkpoints` (per-section pagination cursors, available/collected counts, page counters, retry counters, and errors)
- **Raw & Audit Lineage**: Every search page, detail response, and review page is written as immutable JSONL under `data/raw/google_maps/<source_key>/<run_id>/` and indexed in `raw_extraction.raw_observations`, with traced field lineage stored in `audit_compliance.field_provenance`.

---

## 6. Temporal Orchestration, APIs & Dashboard
- **Temporal Workflow**: `GoogleMapsDiscoveryWorkflow` (`stage_1_google_maps_discovery`, task queue `dex-stage-1-google-maps`) supports `collect_deep_details` & `max_review_pages` on `GoogleMapsWorkflowInput` / `RunCategoryTilesInput`, exposes deep rollup counters in `get_progress`, and registers standalone `run_google_maps_business_deep_extraction_activity` (`stage_1_google_maps_deep_extract`).
- **Visible Storage & Deep Profile Endpoints**:
  - `POST /api/v1/google-maps/taxonomy/import`: Validate & import taxonomy CSV idempotently.
  - `GET /api/v1/google-maps/taxonomy`: Inspect active country categories & subcategories.
  - `GET /api/v1/google-maps/runs/{run_id}/progress`: Country / State / Category / Subcategory progress.
  - `GET /api/v1/google-maps/storage`: Browse `Country -> State -> Category -> Businesses` plus `deep_counters` summary.
  - `GET /api/v1/google-maps/businesses/{business_id}`: Full 12-section company profile including reviews, services, products, attributes, categorized media, section checkpoints, and field provenance.
- **Next.js Dashboard View**: `/google-maps` (`apps/frontend/app/google-maps/page.tsx`) displays top-level deep extraction counters, the Country -> State -> Category tree, per-business status & completeness %, and an expandable 12-section company detail inspector.

---

## 7. Verification Commands & Known Limitations
```powershell
# Alembic migration & static checks
.\.venv\Scripts\alembic.exe upgrade head
.\.venv\Scripts\ruff.exe check packages apps tests
.\.venv\Scripts\mypy.exe packages apps

# Full offline unit, API & Temporal workflow suites
.\.venv\Scripts\pytest.exe tests/unit apps/api/tests tests/workflows -q

# Live PostgreSQL + Temporal + MinIO Stage 1 tests
.\.venv\Scripts\pytest.exe tests/integration/test_gmaps_stage1_orchestrated_live.py tests/integration/test_phase8_stage1_live.py -v
```
- **Known Limitations**: Undocumented Google Maps internal detail/reviews/services/photos binary protobuf RPC payloads are not guessed or fabricated without verified saved fixtures; `search_rpc` detail fetch currently supports structured JSON/JSON-LD public pages while fixture mode exercises full 10-section deep extraction, paginated reviews, and partial recovery.

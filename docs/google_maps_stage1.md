# Google Maps Stage 1 – Complete End-to-End & Deep Profile Architecture

## 1. Overview
Stage 1 Source A (`google_maps`) implements policy-authorized, resumable B2B business discovery, Option A per-business deep profile extraction, and 7-table CSV export across **United States (all 50 states)** and **Mexico (all 32 federal entities)** driven dynamically from the versioned CSV taxonomy (`data/taxonomy/global_b2b_google_maps_taxonomy_v2_expanded.csv` or uploaded CSV/ZIP via `/api/v1/google-maps/taxonomy/upload`).

- **No Google Places API Keys or GCP Billing**: Uses the `search_rpc` (`https://www.google.com/search?tbm=map&...&pb=...`) discovery adapter, HTTPX + policy-compliant Chromium Playwright fallback (`GoogleMapsPlaywrightClient`), or offline `fixture` mode (`GOOGLE_MAPS_COLLECTION_MODE`). Official Google Places API v1 (`LIVE_API`) is removed and rejected cleanly.
- **No Anti-Bot Evasion or OpenStreetMap/Overpass**: `IdentityRotator` / fingerprint spoofing are prohibited and omitted. HTTP `401`/`403`, redirects to `sorry/index` or `accounts.google.com`, or body block signals (`recaptcha`, `unusual traffic`) raise `BlockedAccessError` immediately. OpenStreetMap/Overpass remain blocked unconditionally by `SourcePolicyError`.
- **No Cross-Source Merging or Website Crawling**: Stage 1 preserves all raw business occurrences and deep extractions per `(task_id, place_id)` inside `raw_extraction.*`, `audit_compliance.field_provenance`, and `data/raw/google_maps/`. Cross-source merging belongs to Stage 3; website crawling belongs to Stage 2.

---

## 2. Execution Flow & Sequencing

```text
Uploaded / Imported Taxonomy -> Geography (US -> MX)
 └─ State / Federal Entity (sequential: AL -> AK -> ... -> WY, then AGU -> ... -> ZAC)
     ├─ Step A: Prepare & Persist State Geo Tiles ONCE (reused across all categories; internal DB only)
     └─ Step B: Sequential Approved Main Categories (CAT001 .. CAT080, pinned taxonomy_version_id)
          ├─ Target 0: General Search (*_GEN) across reused state tiles (bounded asyncio.Semaphore concurrency)
          ├─ Targets 1..N: Active Country-Applicable Subcategories & Level 3 rows across state tiles
          ├─ Option A Per-Business Pipeline inside each tile (with exact max_businesses enforcement):
          │    ├─ Persist immutable raw discovery JSONL + raw_extraction.raw_observations -> businesses.csv
          │    ├─ Fetch Business Details (HTTPX -> APP_INITIALIZATION_STATE / JSON-LD -> Playwright DOM fallback)
          │    ├─ Persist raw detail payload BEFORE HTTP/parse validation -> preserve failed/404 raw HTML
          │    ├─ Paginate Reviews (cursor-based incremental DB + raw JSONL)
          │    └─ Persist structured child rows + field provenance + 7 coordinated CSVs + section checkpoints
          ├─ Adaptive Quadtree Subdivision (depth < max_subdivision_depth when threshold met; leaf marked limit_reached)
          └─ Resume incomplete businesses even when parent tile task already reached completed/limit_reached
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

## 5. PostgreSQL & 7-CSV Storage (`0009` + `0010_gmaps_csv_and_resume`)
- **Primary & Child Tables (`raw_extraction` schema)**:
  - `gmaps_discovered_businesses` (extended with structured address, contacts, hours, rating distribution, extras, `detail_extraction_status`, `completeness_percent`, `section_statuses_json`, `extraction_metrics_json`, `detail_raw_observation_id`, `extracted_at`, `csv_export_status`, `csv_exported_sections_json`)
  - `gmaps_scrape_tasks` (includes `taxonomy_version_id` pinning)
  - `gmaps_business_reviews` (unique per `(discovered_business_id, review_id)`)
  - `gmaps_business_services` (unique per `(discovered_business_id, service_category, service_name)`)
  - `gmaps_business_products` (unique per `(discovered_business_id, product_category, product_name)`)
  - `gmaps_business_attributes` (unique per `(discovered_business_id, attribute_group, attribute_key)`)
  - `gmaps_business_media` (unique per `(discovered_business_id, photo_id)`)
  - `gmaps_extraction_section_checkpoints` (per-section pagination cursors, available/collected counts, page counters, retry counters, and errors)
- **Coordinated 7-CSV Persistence**: `GoogleMapsCsvExporter` writes idempotent, coroutine-locked CSV tables per `(country_code, state_code, category_id)` under `data/processed/google_maps/<country>/<state>/<category_id>/`: `businesses.csv`, `business_details.csv`, `reviews.csv`, `services.csv`, `products.csv`, `attributes.csv`, `media.csv`, linked by `(business_id, place_id, collection_run_id, country_code, state_code, category_id, tile_id, collected_at)`.
- **Raw & Audit Lineage**: Every search page, detail response (including failed/404 payloads), and review page is written as immutable JSONL under `data/raw/google_maps/<source_key>/<run_id>/` and indexed in `raw_extraction.raw_observations`, with traced field lineage stored in `audit_compliance.field_provenance`.

---

## 6. Temporal Orchestration, APIs & Dashboard
- **Unified Stage 1 Workflow**: `Stage1DiscoveryWorkflow` (`stage_1_discovery` on `dex-stage-1-discovery`) delegates live runs (`dry_run=False`) to child workflow `GoogleMapsDiscoveryWorkflow` (`stage_1_google_maps_discovery` on `dex-stage-1-google-maps`) with unified worker roles `--role stage_1 stage_1_google_maps`.
- **Visible Storage & Deep Profile Endpoints**:
  - `POST /api/v1/google-maps/taxonomy/import`: Validate & import default taxonomy CSV idempotently.
  - `POST /api/v1/google-maps/taxonomy/upload`: Upload & activate a custom taxonomy `.csv` or `.zip` file.
  - `POST /api/v1/google-maps/runs`: Start the unified Stage 1 Temporal job in one API call.
  - `GET /api/v1/google-maps/taxonomy`: Inspect active country categories & subcategories.
  - `GET /api/v1/google-maps/runs/{run_id}/progress`: Country / State / Category / Subcategory progress.
  - `GET /api/v1/google-maps/storage`: Browse `Country -> State -> Category -> Businesses` plus `deep_counters` (`csv_exports_completed`).
  - `GET /api/v1/google-maps/businesses/{business_id}`: Full 12-section company profile including reviews, services, products, attributes, categorized media, section checkpoints, and field provenance.
- **Next.js Dashboard View**: `/google-maps` (`apps/frontend/app/google-maps/page.tsx`) displays top-level deep & CSV counters, custom taxonomy CSV/ZIP uploader, single Stage 1 job launcher, Country -> State -> Category tree, per-business CSV badge & completeness %, and expandable 12-section company detail inspector.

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
.\.venv\Scripts\pytest.exe tests/integration/test_gmaps_stage1_orchestrated_live.py tests/integration/test_phase8_stage1_live.py tests/integration/test_phase7_temporal.py -v
```
- **Known Limitations**: Undocumented Google Maps internal detail/reviews binary protobuf RPC endpoints (`/maps/preview/review/listentitiesreviews`) can return HTTP 404 or client-rendered HTML shells without JSON-LD; `GoogleMapsPlaywrightClient` provides a policy-compliant rendered DOM fallback when `enable_playwright_fallback=True`, and raw responses (including failures/404s) are preserved prior to parsing. CAPTCHA/anti-bot gates still trigger immediate `BlockedAccessError` termination without bypass.

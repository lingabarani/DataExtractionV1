# External Repository Analysis & Selective Integration Plan — `dev/roshan`

- **External Source:** `https://git.onedatasoftware.com/Kapil/data-extraction.git` (branch `dev/roshan`)
- **Local Downloaded Path:** `D:\Roshan\data-extraction-dev-roshan\data-extraction-dev-roshan`
- **Baseline Compared Against:** `DataExtraction` (`feature/data` @ commit `332ff8a`) + [STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md](STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md)
- **Analysis Mode:** Strictly read-only (no files modified in either repo)
- **Date:** 2026-12-22

---

## 1. Executive Summary

`dev/roshan` is a **complete, parallel 7-stage B2B monorepo** (~297 files across `apps/`, `packages/`, `deployment/`, `tests/`), **not** a thin patchset. It contains **significantly newer Google Maps P0 reliability work (`0011_gmaps_p0_reliability.py`)** plus real, non-stub implementations of **Stage 2 enrichment, SearXNG search, website crawling, Ollama structured JSON extraction, and Stages 3–7** — alongside serious architectural, schema, and API-security incompatibilities.

### Verdict: **SELECTIVE ADAPTATION ONLY — DO NOT MERGE**
- **Do NOT merge/pull `dev/roshan` into `feature/data`:** It uses a completely different directory layout, SQLAlchemy/Alembic migration tree (`0001`–`0011`), 10-schema namespace (`raw_extraction`, `staging_extraction`, etc.), 11 `dex-*` Temporal queues, and an API with critical unauthenticated/header-bypass routes.
- **DO selectively adapt** its verified, high-value modules into our **frozen canonical `DataExtraction` architecture** (`packages/scrapers/`, `packages/discovery/`, `packages/enrichment/`, `packages/temporal/`, `packages/infrastructure/`).
- **Preserve untouched:** All of our US/Mexico open-directory connectors, OSM/Overpass integration, `packages/infrastructure/source_registry.py`, `config_manager.py`, `packages/infrastructure/ssrf.py`, and raw SQL migration authority (`001`–`026`).

---

## 2. External Repository Architecture & Tech Stack Overview

| Dimension | `dev/roshan` (`D:\Roshan\...`) | Our `DataExtraction` (`feature/data` @ `332ff8a`) |
|---|---|---|
| **Directory Layout** | `apps/{api,frontend}`, `packages/{core,database,workflows,agents,integrations,services}` | `packages/{api,temporal,scrapers,discovery,chatbot,domain,pipeline,infrastructure,enrichment,leadintel,shared-ui}`, `apps/{customer-portal,admin-portal}`, `infra/` |
| **Python / API / ORM** | Python `3.12`, FastAPI `0.166`, Pydantic `2.14`, **SQLAlchemy `2.0.59` + Alembic `1.20.1`** | Python `3.12`, FastAPI, Pydantic, **`psycopg2` pool + raw SQL migrations `001`–`026`** |
| **Database & Port** | `postgis/postgis:16-3.4` (`:5433`), **10 schemas** (`source_registry`, `raw_extraction`, `staging_extraction`, `identity_resolution`, `contact_intelligence`, `validation_quality`, `publication_ledger`, `search_projections`, `audit_compliance`, `freshness_ops`) | Docker `postgres:16` (`:5434`) + Host `PG 18.6` (`:5432`), canonical `raw_dataextraction`, `staging_dataextraction`, `master_dataextraction`, `kg_*`, `ops_dataextraction`, `discovery_dataextraction` |
| **Temporal** | `temporalio==1.38.0`, namespace `dataextraction`, **11 queues** (`dex-master`, `dex-freshness`, `dex-stage-1..7`, `dex-stage-1-google-maps`, `dex-stage-1-open-directories`). Note: `--role all` omits Stage 1 channel workers. | `temporalio`, **8 canonical queues** (`registry-ingestion-queue`, `geospatial-domain-queue`, etc.) + legacy aliases |
| **Object Storage / Lakehouse** | `boto3` (`coollabsio/minio:latest` unpinned!), `duckdb==2.0.0`, `ducklake==0.1.1`, `pyarrow==26.0.1` | `storage_lakehouse.py` (MinIO/S3 Parquet w/ outbox bugs), `LocalEvidenceRepository` (unused), `s3_client.py` stub |
| **Search Discovery** | **Real `SearXNGClient`** + `searxng/searxng:latest` in `docker-compose.yml` (`127.0.0.1:8080`, `limiter: false`, hardcoded dev secret) | `services/discovery/.../searxng_client.py` is a **1-line stub**; no SearXNG container; `packages/discovery/` uses Brave → Tavily → DDG HTML |
| **Local AI / LLM** | `OllamaClient` (`llama3.1:8b`, native JSON Schema `format` + Pydantic validation). Not in Compose. | `packages/infrastructure/ollama_client.py` |
| **Observability** | Prometheus `v2.50.1` + Grafana `10.4.1` in Compose, `BoundLogger` w/ `RedactingFilter` | `log_redaction.py`, `audit_middleware.py`, K8s/monitoring Compose |
| **Hygiene Caveat** | `README.md:1-59` has unresolved git merge conflict markers (`<<<<<<< HEAD`). | Clean canonical docs. |

---

## 3. Module-Wise Analysis

### 3.1 Google Maps Stage 1 (`packages/agents/stage_1_discovery/google_maps/`)
Real, production-oriented implementations — **newer than the previously archived `roshan/` WIP** because it includes **`0011_gmaps_p0_reliability.py`**:
- **Acquisition (`search_rpc.py` 381 LOC, `connector.py` 754 LOC, `playwright_client.py` 425 LOC):**
  - Strictly disables paid Places API (`CollectionMode.LIVE_API` rejected). Supports `fixture` and `search_rpc` (`tbm=map`).
  - **Compliance-first halting (NO anti-bot evasion):** zero UA rotation, zero `SOCS` cookie rotation, zero proxy rotation, zero TLS impersonation. Raises `BlockedAccessError` immediately on 3xx redirect, 401/403, or `BLOCK_SIGNALS` (`sorry/index`, `/sorry/`, `recaptcha`, `unusual traffic`, `detected unusual`, `accounts.google.com`). Honest UA on RPC (`DataExtractionB2B-Stage1/1.0`); single static Chrome 126 UA on Playwright.
  - Note: `source_registry/policy.py:12-17,35-55` **unconditionally blocks OSM/Overpass** — do **NOT** import that policy into our repo!
- **Geography & Tiling (`geography.py` 699 LOC, `orchestrator.py` 1,273 LOC):**
  - 50 US + 32 MX states with irregular polygons (TX, CA, FL, AK, MI, BCN, YUC). Reusable state tiles across categories.
  - Adaptive quadtree subdivision (`max_subdivision_depth=2`), leaf coverage status (`max_depth_reached`), child tile rehydration on resume.
- **P0 Reliability (`0011_gmaps_p0_reliability.py`):**
  - `gmaps_search_pages`: page-by-page pagination ledger (`page_number`, `offset_or_cursor`, `http_status`, `response_sha256`, `pagination_status`, `has_more`, `raw_observation_id`).
  - `gmaps_run_budgets` & `gmaps_business_reservations`: atomic cross-worker dedup/budget reservation (`UNIQUE(run_id, category_id, place_id)`).
  - `gmaps_csv_export_ledger`: per-business recovery ledger (`UNIQUE(discovered_business_id, csv_filename)`).
  - PostGIS `geom geometry(Polygon, 4326)` + GiST index on `gmaps_geo_tiles`.
- **Deep Extraction & Raw Storage (`deep_extractor.py` 817 LOC, `deep_parser.py` 753 LOC, `deep_models.py` 226 LOC, `raw_storage.py` 163 LOC, `storage.py` 109 LOC):**
  - **Raw-first immutable capture:** Writes JSONL/HTML (including 4xx/failed responses) **before** status check or parsing, with path-traversal guards (`is_relative_to`) and optional MinIO mirroring.
  - **Canonical SHA-256:** Hashes sorted canonical JSON (`sort_keys=True, separators=(",", ":")`).
  - **10 tracked sections** with honest completeness scoring (`completed=1.0`, `partial=0.5`, else `0.0`), `derive_overall_detail_status()`, and `partial_reason`.
- **7-CSV Exporter (`csv_exporter.py` 658 LOC):** Dual-locked (`asyncio.Lock` + `threading.Lock`), Windows `PermissionError` retry, 8 shared linking fields across `businesses/business_details/reviews/services/products/attributes/media.csv`. *(Caveat: in-memory `_load_seen_keys()` grows with category size.)*
- **Open Directories (`open_directories/`):** Only 2 thin connectors (`inegi_denue.py`, `sec_edgar.py`) with fixture records — **ignore and keep our US/MX connectors**.

### 3.2 Stage 2 Enrichment, SearXNG, Crawler & Ollama (`packages/agents/stage_2_enrichment/` — all 9 files real)
| Module | LOC | Key Capabilities | Identified Defects / Gaps |
|---|---:|---|---|
| `schemas.py` | 125 | Pydantic v2 contracts (`WebsiteDiscoveryCandidate`, `CrawledPageArtifact`, `ExtractedCompanyProfile`, `EnrichmentResult`). | Unused `"fixture"` Literal value. |
| `website_discovery.py` | 212 | Checks Stage 1 URL hints → filters social/directory domains → offline `tldextract` → `SearXNGClient.search(limit=6)` → token-overlap scoring → `HEAD`/`GET` reachability check (3 redirects max). | Naive space-joined query (no quotes/exclusions/locale). |
| `crawler.py` | 185 | `httpx(follow_redirects=False)`, manual redirect hop validation, `robots.txt` check, anti-bot gate (401/403 + 5 markers), primary + up to 2 subpages. | **No Playwright/JS rendering**; `robots.txt` **fails open** & uncached per subpage; `resp.text[:_MAX_HTML_BYTES]` downloads full body into RAM before slicing! |
| `html_extractor.py` | 260 | BS4/lxml: title, meta, JSON-LD, internal subpage links, SHA-256 content hash, emails (`mailto:` + role-prefix filter), phones (US/MX regex), `linkedin.com/company/`, leadership cues, 10 tech signatures. | Only LinkedIn social link; no address extraction; naive substring tech matching (`"react"`, `"stripe"` false positives). |
| `taxonomy.py` | 145 | Deterministic keyword-scoring NAICS-2022 mapper (5 industries + 4 SIC prefixes). | Falls back to `"541990"` default. |
| `confidence.py` | 54 | Weighted heuristic confidence across 6 dimensions + crawl/AI boosts. | Fixed heuristic weights (not calibrated). |
| `ai_extractor.py` | 250 | Hybrid BS4/JSON-LD + optional `OllamaClient.generate_structured()`; silent fallback to deterministic HTML on LLM error. | **No grounding check** (LLM facts not verified against HTML); **no prompt-injection defense** for untrusted web text. |
| `pipeline.py` | 330 | Orchestrates discovery → crawl → local JSON + optional MinIO mirror → repo persist → field-level provenance → DLQ on failure. | Depends on Roshan's SQLAlchemy repos. |
| `integrations/searxng/client.py` | 97 | Real async `httpx` GET `{base_url}/search?format=json`, filters hits via `validate_public_https_url`. | No retry/backoff, no connection pooling, no rate limit, no `resp.json()` guard. |
| `integrations/llm/ollama.py` | 156 | Real `/api/chat` w/ native JSON Schema `format`, `temperature=0.0`, fence stripper, Pydantic `model_validate_json()`. | No retry/backoff loop. |

### 3.3 Stages 3–7 Overview (All Real Implementations, Non-Stub)
- **Stage 3 (`stage_3_identity/`, 7 files):** `Splink 5.0` + `DuckDBAPI` + `RapidFuzz` hybrid matching, blocking, clustering.
- **Stage 4 (`stage_4_contacts/`, 6 files):** `PrivacyPolicyEngine`, role classification, email/phone validation & scoring.
- **Stage 5 (`stage_5_validation/`, 8 files):** Field, provenance, freshness, duplicate, business-rule checks + `QuarantineManager`.
- **Stage 6 (`stage_6_publication/`, 4 files):** Idempotent manifest/Parquet/outbox publisher + real `DuckLakePublicationAdapter` (`ducklake==0.1.1`). *(Note: SQL string interpolation on `alias`.)*
- **Stage 7 (`stage_7_serving/`, 5 files):** `PostgresSearchService` (tenant-isolated, GIN FTS + `pg_trgm`, Redis versioned cache), `AIChatAndLiveQueryService` (Ollama structured query planner + deterministic fallback), exports.

### 3.4 Tests & CI Readiness
- **Real & Valuable:** 15 unit tests (`test_gmaps_p0_reliability.py` uses SQLite `:memory:` ATTACH schemas), 1 workflow test, 1 API test, **13 live integration tests** (incl. `test_gmaps_stage1_orchestrated_live.py` running real Temporal worker + `Replayer` determinism check).
- **Empty:** `tests/contracts/`, `tests/end_to_end/`, `tests/security/` have only `__init__.py`.

---

## 4. Security & Risk Assessment of `dev/roshan` (Must Fix Before Reusing)

1. **CRITICAL API Auth Bypass (`apps/api/app/dependencies/tenant.py:55-63`):** Without an `Authorization` header, sending `X-Tenant-ID` + `X-Admin-Role: admin` grants **`is_admin=True` even in `staging`/`production`**. Also `/api/v1/sources` and ALL `/api/v1/google-maps/*` routes have **no auth/tenant/admin dependency**.
2. **SSRF Fail-Open on DNS Error (`base_connector.py:144-145`):** `except OSError: return url` allows failed DNS lookups through; also allows `http://` despite function name `validate_public_https_url` and lacks IP pinning against DNS rebinding.
3. **Unbounded HTML Download (`crawler.py:131,166`):** Slices `resp.text[:_MAX_HTML_BYTES]` after buffering full response body in RAM.
4. **Hardcoded Secrets / Unpinned Images:** `deployment/local/searxng/settings.yml:4` hardcodes `"dex-local-searxng-dev-secret-key"`; `docker-compose.yml` uses `:latest` tags for `searxng`, `coollabsio/minio` (community fork!), and `temporalio/admin-tools`. `validate_runtime_security()` omits `minio_secret_key` and `redis_password`.
5. **OSM/Overpass Hard Block (`source_registry/policy.py:12-17,35-55`):** Would break our existing OSM/Overpass integration if imported blindly.
6. **LLM Grounding & Prompt Injection (`ai_extractor.py:229-250`):** Untrusted scraped text goes straight into prompt with no post-hoc verification against source text.

---

## 5. Which `STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md` Gaps Does `dev/roshan` Help Solve?

| Our Stage 1 Gap (from `STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md`) | Solved / Accelerated by `dev/roshan`? | How to Reuse |
|---|---|---|
| **Active GMaps anti-bot evasion (`gmaps_scraper/http.py`) & silent block swallowing (`orchestrator.py`)** | **YES — Directly solves** | Port `search_rpc.py` + `connector.py`'s compliance-first `httpx(follow_redirects=False)` + immediate `BlockedAccessError` halting (no UA/SOCS/proxy rotation). |
| **Raw-first immutable capture & SHA-256 provenance** | **YES — Directly solves** | Adapt `raw_storage.py` (write-once JSONL before parse) + canonical `compute_payload_sha256` into `packages/infrastructure/` + `LocalEvidenceRepository`. |
| **GMaps pagination, budget, dedup & CSV recovery (`0011_gmaps_p0_reliability.py`)** | **YES — Blueprint + logic** | Translate the 4 reliability table designs (`search_pages`, `run_budgets`, `business_reservations`, `csv_export_ledger`) into **new canonical SQL migrations** targeting `raw_dataextraction.*` / `staging_dataextraction.*` (NOT Alembic `raw_extraction.*`). |
| **GMaps deep extraction (10 sections + completeness % + bounded Playwright)** | **YES — Directly solves** | Adapt `deep_models.py`, `deep_parser.py`, `playwright_client.py` into `packages/scrapers/google_maps/`. |
| **SearXNG 1-line stub (`services/discovery/.../searxng_client.py`)** | **YES — Reference impl** | Adapt `integrations/searxng/client.py` + `settings.yml` + Compose block (pinned tag, env secret, connection pooling, retry/backoff, rate limit, `resp.json()` guard). |
| **Stage 2 website discovery, crawler, HTML/AI extractor & Ollama structured output** | **YES — Strong upgrade** | Adapt `stage_2_enrichment/*` + `integrations/llm/ollama.py` (replacing `validate_public_https_url` with our `packages/infrastructure/ssrf.py`, streaming byte reads, `robots.txt` cache/fail-closed, LLM grounding check). |
| **Temporal determinism / `Replayer` test pattern** | **YES — Test pattern** | Reuse `test_gmaps_stage1_orchestrated_live.py` pattern inside our `tests/integration/temporal/`. |
| **Partition cliff (`2027-01-01`), synthetic MX/US generators, `fetch_sam_gov` key leak, `discovery_router` IDOR, `DLQReplayWorkflow` bug, `compliance_manager` purge, Admin Portal UI** | **NO — Still ours to fix** | Keep executing Wave 0–3 from `STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md`. |

---

## 6. Controlled Selective Integration Strategy

**Branching:** Create an isolated integration branch from `feature/data` @ `332ff8a` (e.g. `feat/selective-roshan-gmaps-stage2`) after owner confirmation. Never bulk-merge `dev/roshan`.

### Phase A — Google Maps Compliance & P0 Reliability (Target: `packages/scrapers/google_maps/` & canonical SQL migration)
1. Replace `gmaps_scraper/http.py` UA/SOCS/proxy rotation with compliance-first `httpx(follow_redirects=False)` halting (`BlockedAccessError`) from `dev/roshan`'s `search_rpc.py` + `connector.py:333-388`.
2. Add `_is_blocked_response()` / `BlockedAccessError` enforcement in `gmaps_scraper/orchestrator.py`.
3. Port raw-first immutable page capture + canonical SHA-256 helper (`raw_storage.py`, `compute_payload_sha256`) integrated with our `LocalEvidenceRepository` / MinIO outbox.
4. Port `deep_models.py`, `deep_parser.py`, `playwright_client.py` (using **our** `packages/infrastructure/ssrf.py`, never Roshan's fail-open DNS validator).
5. Create **one canonical raw SQL migration** (e.g. after reconciling `027+`) adding `gmaps_search_pages`, `gmaps_run_budgets`, `gmaps_business_reservations`, `gmaps_csv_export_ledger` inside `raw_dataextraction` / `staging_dataextraction`.
6. Wire into our **existing** `geospatial-domain-queue` (`GMapsExtractionWorkflow`) — **do NOT** add `dex-stage-1-google-maps`.

### Phase B — SearXNG & Stage 2 Enrichment (Only after Wave 0/1 Stabilization)
1. Add pinned `searxng/searxng` service to `infra/docker-compose.yml` with env-sourced `SEARXNG_SECRET_KEY` (no hardcoded dev key).
2. Port `integrations/searxng/client.py` (with pooled `AsyncClient`, retry/backoff, rate limit, `resp.json()` guard, and our `ssrf.py`) into `packages/discovery/` or `services/discovery/`.
3. Port `integrations/llm/ollama.py` structured-output helper and `stage_2_enrichment` pipeline (with streaming byte cap, cached fail-closed `robots.txt`, tightened tech regexes, and grounding checks verifying LLM facts against HTML).

### Explicitly DO NOT Import
- `apps/api/app/dependencies/tenant.py` (auth bypass) or unauthenticated `google_maps.py`/`sources.py` routes.
- `packages/agents/stage_1_discovery/source_registry/policy.py` (blocks OSM/Overpass).
- `packages/agents/stage_1_discovery/open_directories/` (preserve our US/MX connectors).
- `packages/database/migrations/` Alembic tree, `packages/core/config.py` placeholders, `packages/workflows/` 11-queue tree, or `coollabsio/minio:latest` unpinned image.

---

## 7. Post-Integration Validation & Regression Plan
1. Run `tests/architecture` & `tests/contract` to confirm zero parallel schemas/queues/trees reintroduced.
2. Run `tests/security` verifying SSRF fail-closed on DNS error, zero `X-Admin-Role` bypass, and immediate `BlockedAccessError` halting on mock 429/CAPTCHA.
3. Run unit tests ported from `test_gmaps_p0_reliability.py` & `test_gmaps_deep_extraction.py` against canonical `DataExtraction` tables/contracts.
4. Run isolated Docker PG 16 + Temporal `Replayer` determinism + idempotency + retry-recovery acceptance test (plus SearXNG `/search?format=json` smoke test when container is added).
5. Re-update `STAGE_1_IMPLEMENTATION_GAP_ANALYSIS.md` marking solved GMaps/raw-storage/SearXNG items complete and re-baselining remaining effort estimates.

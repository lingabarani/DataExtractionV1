# DataExtraction — Refactoring, Consolidation & Stabilization Report

- **Project Name:** DataExtraction
- **Branch:** `feature/data`
- **Date:** 2026-12-21
- **Final Acceptance Status:** **`PARTIAL`** *(All targeted P0/P1 security, Temporal routing, DLQ, fabricated-data, frontend, and infra/config fixes were implemented and verified with automated tests and production Next.js builds. Full V1→V2 structural convergence, live Temporal/Docker stack health checks, database schema consolidation across 22 live schemas, DuckLake/S3 publication, and PostgreSQL-native search migration remain pending architect/owner approval and live runtime bring-up.)*

---

## 1. Independent Architectural Assessment & Conflicts Surfaced

Before modifying code, we independently verified the repository against `project_analysis.md`, `AGENTS.md`, `ARCHITECTURE.md`, `DATABASE.md`, `SECURITY.md`, `API.md`, `TASKS.md`, `docs/operations/v2-implementation-status.md`, and ADRs `0001`–`0005`/`0008`.

Key tensions flagged honestly:
1. **Incremental stabilization vs. big-bang V1/V2 merge:** `packages/` holds **117,936 LOC** of active V1 runtime code, while `services/*` (85%+ 1-line scaffolds), `orchestration/temporal/` (41/42 scaffolds), `apps/api` (35/38 scaffolds), `apps/publication-adapter` (12/13 scaffolds), and `infrastructure/` (65/65 Terraform/Ansible stubs) are mostly target skeletons. Deleting `packages/` in one pass would break the working platform and violate §8.
2. **Pre-existing uncommitted developer WIP on `feature/data`:** `git status` showed **17 modified files** and **14 untracked entries** (Google Maps Stage 1 `roshan/` import, Mexico DENUE/SIEM refactor, `027_gmaps_stage1.sql`, docs). All pre-existing WIP was preserved untouched and excluded from our commits. Two files (`packages/api/main.py` and `.env.example`) carry both pre-existing WIP and our targeted fixes (CORS/middleware order + security headers; `0.a85 -> 0.85` typo) and were intentionally left unstaged for joint commit with the owner.
3. **Database migration integrity vs. live DB drift:** Read-only inspection of live PostgreSQL at `127.0.0.1:5432/dataextraction` revealed **22 live schemas** while `public.schema_migrations` tracks only **5 migrations (`001`–`005`)**. Rewriting or dropping schemas without backups and owner sign-off is unsafe; migrations `001`–`027` were left intact to preserve SHA-256 checksums.
4. **Superseded technology removal vs. parity:** OpenSearch (`opensearch_cdc_sync.py`) and MinIO/S3 Parquet (`storage_lakehouse.py`) remain active runtime dependencies because PostgreSQL FTS/trigram projection writes and DuckLake snapshots are not yet implemented. Per §4, OpenSearch and MinIO were **retained** (with insecure defaults hardened) until replacements achieve verified parity.

---

## 2. Before-and-After Repository Structure

Structural directories were intentionally **preserved** (no parallel V3 tree created, no destructive deletions of working code). Key structural changes:

- **Before:**
  - `config/workers.yaml` and `configuration/workers.yaml` listed only 6 legacy queues (missing Agents 8, 3, and 6).
  - `packages/temporal/workers/__init__.py` omitted `worker_website_intelligence`; `packages/temporal/workflows/__init__.py` omitted 6 active workflows.
  - `workers/src/dataextraction_workers/__init__.py` contained a duplicate docstring and overwritten `__all__`.
  - Root `package.json` pointed to non-existent `@dataextraction/web`; `pnpm-workspace.yaml` listed non-existent `frontend`.
  - `infra/k8s/07-distributed-workers-deployment.yaml` deployed only 7 workers (missing Agent 8).
  - `manage.ps1` lacked `worker:email-enrichment` and `worker:website-intelligence`, pointed to legacy `OneExtraction\.venv`, and printed unconditional `PASSED GREEN`.
- **After:**
  - `config/workers.yaml` and `configuration/workers.yaml` match identically and list all **8 active agent queues** (with legacy queue mapping documented alongside target `configuration/worker-pools/defaults.yaml`).
  - `packages/temporal/workers/__init__.py` and `workflows/__init__.py` export all active workers (8) and workflows.
  - `workers/src/dataextraction_workers/__init__.py` cleaned to one canonical definition.
  - Root `package.json` and `pnpm-workspace.yaml` target the real `apps/customer-portal` and `apps/admin-portal` packages.
  - `infra/k8s/07-distributed-workers-deployment.yaml` deploys all **8** workers.
  - `manage.ps1` checks `$LASTEXITCODE` on every suite, adds Agents 7 & 8 launchers, and removes the legacy `OneExtraction` path.
  - Added regression test suite: `tests/security/test_refactoring_security_regressions.py`.

---

## 3. Retained, Merged, Migrated, and Removed Components

| Area | Action | Details |
|---|---|---|
| `packages/api/` | Retained & Hardened | Fixed SQLi, auth/RBAC, SSRF, path traversal, subprocess env, middleware order, security headers, rate limiter, audit redaction. |
| `packages/enterprise_v2/` | Retained | Cleanest tenant-isolated local slice (`ENABLE_LOCAL_V2_API=false` by default, blocked in prod). |
| `packages/temporal/` + `packages/agents/` + `packages/supervisor/` | Retained & Stabilized | Fixed `data-pipeline` worker gap, DLQ resolution bug, OSM `run_id=` kwarg, `cancel_phase` scope, `PLANNER_DRY_RUN` default, `QualityMonitor`/`ResourceMonitor`/`PipelineCoordinatorAgent` bugs. |
| `packages/scrapers/`, `packages/discovery/`, `packages/domain/`, `packages/leadintel/` | Retained & Hardened | Removed fabricated MDM/trust-engine fields, fixed `BaseScraper` circuit breaker, `company_domain` `lstrip` bug, ATS `rowcount` + `commit()`, LinkedIn shared client breaker, `open_map/connector.py` fallbacks, `suppression.py` fail-closed. |
| `apps/customer-portal/` & `apps/admin-portal/` | Retained & Honesty-Hardened | Removed hardcoded telemetry/DLQ/log defaults and fabricated contextual chat fallback; fixed `admin-portal/Dockerfile` port, distinct health service names, sidebar active match, `use-auth.ts` URL defaults. |
| `infra/nginx/`, `infra/k8s/`, `infra/docker/`, `infra/docker-compose.yml` | Retained & Fixed | Fixed Nginx port `8000` + `/metrics` ACL, K8s DB name (`dataextraction`), port `8000`, `/healthz`/`/readyz` probes, removed truncated SCRAM hash from `ConfigMap`, added Worker 8, fixed `Dockerfile.frontend` flag, resolved duplicate `dex-ollama` container name. |
| Hardcoded mock data & insecure defaults | **Removed** | `DEFAULT_WORKING_LAYER`, `DEFAULT_PROMOTION_TELEMETRY`, `DEFAULT_FRESHNESS`, `DEFAULT_DLQ_RECORDS`, `DEFAULT_LOGS`, `generateSmartContextualReply` calls, `onereach-prod-secret-token`, `minioadmin`/`admin` prod fallbacks, `213129`/`65029`/`50208`/`210450` fake counts, fabricated `info@domain` & `{first}.{last}@{domain}` emails. |
| `opensearch_cdc_sync.py` & `storage_lakehouse.py` | Retained (Pending Replacement) | Defaults hardened (`verify_certs=True`, no hardcoded `admin`/`admin`); removal deferred until PG FTS/trigram and DuckLake reach parity. |

---

## 4. Duplicate Code & Configuration Findings (Remaining Technical Debt)

Verified duplicates not yet merged (tracked to avoid destructive regressions in this pass):
- **Two Google Maps stacks:** Active `packages/scrapers/google_maps/src/gmaps_scraper/` vs. isolated uncommitted colleague stack `packages/scrapers/google_maps/roshan/`.
- **Two migration trees:** `data/migrations/onprem-postgres/` (`001`–`026`) and `packages/infrastructure/migrations/` (`001`–`027`, byte-identical on `001`–`026`; `027_gmaps_stage1.sql` is untracked pre-existing WIP).
- **36 identical frontend files** copy-pasted across `apps/customer-portal/src` and `apps/admin-portal/src` (UI primitives, `lib/*`, `place-detail`, etc.).
- **Dual V1/V2 infrastructure & domain forks:** `domain/deduplication.py` vs `pipeline/deduplicator.py` (38 diff lines), `domain/splink_engine.py` vs `pipeline/splink_identity_linker.py` (100 diff lines), diverged `normalizer.py` (1,116 diff lines), 3 `AsyncTokenBucket` copies, 3 tech-stack detectors, 2 noisy-OR quality/trust engines with divergent priors.
- **Four task-queue vocabularies:** 8 active `*-queue` queues (`packages/temporal/config.py`), 5 legacy polled queues (`federal-ingestion`, `gmaps-extraction`, `osm-extraction`, `data-pipeline`, `storage-ops`), `config/workers.yaml` (now aligned to the 8 active queues), and V2 target `dex-*` queues (`configuration/worker-pools/defaults.yaml`).
- **Scaffolded V2 Compose copies:** `deployments/local/docker-compose.yml` and `deployments/onprem/compose/docker-compose.yml` still contain broken relative paths; `deployments/local/compose.yaml` is the clean minimal foundation file.
- **Unused / scaffolded directories:** `infrastructure/` (65 stubs), `deployments/aws/`+`release/` (7 stubs), `scripts/*.sh` (8 stubs), `.github/workflows/` (13 echo scaffolds + 3 stub actions), `tools/` (14 stubs), `tests/frontend/` (4 stubs).

---

## 5. Database Migration & Live State Findings

- **No destructive schema changes or migration rewrites were executed.**
- **Read-only live PostgreSQL check (`127.0.0.1:5432/dataextraction`):**
  - **22 schemas present:** `chat_dataextraction`, `discovery_dataextraction`, `identity_resolution`, `kg_audit`, `kg_core`, `kg_graph`, `kg_lineage`, `kg_observation`, `kg_quality`, `kg_resolution`, `kg_search`, `master`, `master_dataextraction`, `ops_dataextraction`, `public`, `raw`, `raw_dataextraction`, `resolution`, `search`, `search_dataextraction`, `staging`, `staging_dataextraction`.
  - **`public.schema_migrations` ledger:** contains only 5 entries (`001`–`005`).
  - **Estimated row counts (`reltuples`):**
    - `staging_dataextraction.staging_companies`: ~303,977
    - `master_dataextraction.organizations`: ~286,414
    - `master_dataextraction.persons`: ~64,164
    - `discovery_dataextraction.organizations`: ~2,212
  - **`enterprise_v2` schema:** not present on local `:5432`.
- **SQL-vs-Python drift:** `007_schema_layer_standardization.sql` creates empty schemas and runs `GRANT CREATE ... TO PUBLIC`; actual relocation logic resides in `apply_007_migration.py` (not invoked by `migration_manager.py`). Reconciling this ledger requires a backup and human DB-owner approval.

---

## 6. Security Fixes Implemented

1. **SQL Injection (`leads_router.py`):** Allowlisted `table` against `ALLOWED_TABLES` **before** DB connection acquisition in `get_company_intelligence`, fixing both SQLi and an `except Exception:` bug that previously swallowed `HTTPException(400)`.
2. **Unauthenticated Router / SSRF / Path Traversal / Subprocess Env (`map_extraction_router.py`):** Enforced `require_admin` on all 12 routes; SSRF-checked `/mirrors/test` and `PUT /config` endpoints with `allow_redirects=False`; enforced resolved path containment (`_ensure_contained_path`) on `/ingest` and `/export/{state}/{field}` (re-raising `HTTPException` cleanly); narrowed subprocess env to an explicit key allowlist (`_SUBPROCESS_ENV_KEYS`).
3. **SSRF & TLS Hardening:**
   - `leads_router.py`: `SafeWebsiteCrawler(..., check_dns=True)`.
   - `packages/scrapers/web/email_crawler.py`: `follow_redirects=False` + `_safe_get()` validating every hop with `is_safe_url(..., check_dns=True)`.
   - `packages/temporal/activities/website_intelligence_activities.py`: `follow_redirects=False` + per-hop `is_safe_url(..., check_dns=True)` + fixed DB connection leak.
   - `packages/domain/onereach_delivery_service.py` & `delivery_router.py`: `is_safe_url` check + `allow_redirects=False` + fail closed if signing secret unset.
   - `packages/scrapers/technographics/technographic_sniffer.py`: removed `ssl=False`, added `is_safe_url`, `allow_redirects=False`.
   - `packages/enrichment/website/deep_intelligence.py`: added `is_safe_url` before raw TLS socket connect.
   - `packages/api/routers/ai_router.py`: validated `baseURL` scheme/host/credentials; masked `apiKey` in `POST /settings/integrations`.
4. **RBAC & Access Control:** Added `require_admin` to `duplicates_router` (`/clean`, `/clean-all`), `governance_router` (`/promotion/trigger`, `/revalidation/sweep`), `dlq_router` (`/replay`, `/discard`, `/drain-fallback`), `delivery_router` (`/config`, `/onereach/dispatch`), `prospecting_router` (`/push-onereach`), `ai_router` (`/settings/*`), and `chat_router` (`/reviews*`), plus session ownership checks in `chat_router:/cancel` and `discovery_router`.
5. **Secrets, Defaults & Redaction:**
   - Removed hardcoded `"onereach-prod-secret-token"`, `minioadmin`/`miniopassword`, and `admin`/`admin` defaults.
   - `config_manager.py`: blocked `AUTH_REQUIRED=false` in `staging` as well as `production`; changed `AUTH_LOCAL_OPERATOR_ADMIN` default to `"false"`.
   - `log_redaction.py`: added redaction for bare JWTs (`eyJ...`), sensitive query params (`?token=...`), and URL-embedded passwords (including empty-username `redis://:pass@`).
   - `audit_middleware.py`: redacted sensitive query params before writing `kg_audit.access_logs`.
   - `rate_limiter.py`: stopped logging full `redis_url`, added unique Redis `zadd` member IDs, added `threading.Lock` on `_LocalRateLimiter` & `_get_limiter()`, added `/health/live` & `/health/ready` exemptions.
   - `packages/discovery/suppression.py`: changed DB error behavior from fail-open to **fail-closed** with `threading.Lock`.
   - `packages/api/main.py` *(unstaged alongside pre-existing WIP)*: reversed middleware registration so `CORSMiddleware` wraps `429` responses, added `X-Content-Type-Options` / `X-Frame-Options` / `Referrer-Policy` headers, stopped reflecting arbitrary `Origin` with `Allow-Credentials: true` when `*` is configured.
6. **Note on Remaining Security Work:** No user DB table / durable IdP / tenant-membership RBAC exists outside `enterprise_v2`; `packages/api/dependencies.py` still accepts `?token=<jwt>` for SSE (`EventSource`); `/api/auth/me` still mints a fresh JWT on each call; `packages/api/routers/export_router.py` and `discovery_router.py` CSV formula neutralization and `audit_middleware.py` async DB offloading remain open.

---

## 7. Temporal Integration & Supervisor Changes

- `packages/temporal/workers/worker_executive.py`: registered `normalize_batch_activity`, `deduplicate_batch_activity`, `validate_tax_ids_activity`, and `validate_geo_activity` on the `data-pipeline` worker so `LeadEnrichmentWorkflow` and `FederalIngestionWorkflow` no longer hang waiting for unregistered activities.
- `packages/infrastructure/dead_letter_queue.py` & `packages/temporal/activities/storage_activities.py`: added `resolve_dead_letter()` so `RESOLVED` DLQ records are marked `RESOLVED` instead of `DISCARDED`.
- `packages/temporal/activities/osm_activities.py`: fixed `region_code=` → `run_id=` kwarg bug on `ingest_geospatial_observation_batch()` and upgraded silent `DEBUG` catch to `WARNING`.
- `packages/temporal/workflows/master_orchestrator.py`: scoped `cancel_phase(phase)` to cancel only the requested phase (`ALL`/`*` cancels globally); stopped overwriting `self._phase_results["enrichment"]` with Agent 8 results; removed hardcoded `"Confidence: 94%."`.
- `packages/temporal/workflows/w5_governance_workflow.py` & `packages/domain/trust_engine.py`: aligned default promotion thresholds (`80`, `0.85`), wired `min_quality_override` / `min_trust_override` through `evaluate_organization()`, and removed fabricated `info@domain.com` fallback.
- `packages/agents/orchestration_agents/autonomy_planner.py`: changed unset `PLANNER_DRY_RUN` default from `"false"` to `"true"` and made Temporal visibility failure **fail closed** (`DEFERRED`).
- `packages/agents/orchestration_agents/pipeline_coordinator.py`: fixed workflow query `"MasterOrchestrationWorkflow"` → `"MasterOrchestrator"`.
- `packages/supervisor/quality_monitor.py`: fixed config key `"dlq_auto_replay_threshold"` and target queue (`QUEUE_GOVERNANCE`).
- `packages/supervisor/tools/db_tool.py` & `metrics_tool.py`: aligned with real `get_dead_letter_stats()` keys (preserving legacy `pending_by_source` fallback) and removed nonexistent `dead_letter_queue` singleton import.
- `packages/supervisor/resource_monitor.py`: loads `config/agents.yaml`, reads `db_pool_alert_threshold`, and emits an actionable alert instead of sending an unhandled `throttle` signal to `Agent2GeospatialWorkflow`.

---

## 8. Test Commands & Actual Results

| Command | Actual Result | Notes |
|---|---|---|
| `python scripts/validation/validate_local_ready.py --env-file .env.local` *(baseline, sandboxed)* | `168 passed, 14 failed` | All 14 failures were `PermissionError: [WinError 5] Access is denied` on `os.link()` inside the Windows sandbox (`local_storage.py:55`). |
| `python -m pytest --basetemp=.tmp-pytest tests/contract tests/architecture -q --no-header -o addopts=""` | **`12 passed`** (`5.31s`, exit `0`) | Draft 2020-12 contracts & V2 import/workflow boundary checks green. |
| `python -m pytest --basetemp=.tmp-pytest tests/security tests/unit/federal/test_opendirectories_security.py tests/unit/discovery/test_source_adapters.py tests/unit/osm tests/unit/gmaps/test_roshan_stage1_integration.py tests/unit/scrapers -q --no-header -o addopts=""` | `108 passed, 2 failed` → **both fixed & re-verified** | Caught real `HTTPException(400)` swallow in `map_extraction_router.py` and offline DNS mock in `test_post_mirrors_test`. |
| `python -m pytest --basetemp=.tmp-pytest tests/unit/osm/test_phase2_phase3_integration.py tests/unit/test_enterprise_v2_pipeline.py tests/unit/test_agent8_website_intelligence.py tests/unit/backend/test_phase1_security_config.py tests/unit/backend/test_phase5_orchestration_dlq.py tests/unit/backend/test_phase6_api.py tests/unit/backend/test_phase6_delivery.py tests/unit/backend/test_supervisor.py tests/unit/backend/test_temporal_orchestration.py tests/unit/backend/test_worker_email_enrichment.py -q --no-header -o addopts=""` | `130 passed, 2 failed` → **both fixed & re-verified** | `db_tool.py` legacy fallback + `test_orchestrator_signals` updated to verify scoped phase cancellation. |
| `python -m pytest --basetemp=.tmp-pytest tests/security tests/unit/backend/test_supervisor.py tests/unit/backend/test_temporal_orchestration.py -q --no-header -o addopts=""` | **`33 passed`** (`14.34s`, exit `0`) | Includes all **11 new regression tests** in `tests/security/test_refactoring_security_regressions.py`. |
| `npm --prefix apps/customer-portal run typecheck` | **exit `0`** | Fixed `last_successful_run: undefined` type match in `use-telemetry-cache.ts`. |
| `npm --prefix apps/admin-portal run typecheck` | **exit `0`** | Clean. |
| `npm --prefix apps/customer-portal run lint` | **exit `0`** (`0 errors, 6 warnings`) | Pre-existing `react-hooks` warnings only. |
| `npm --prefix apps/admin-portal run lint` | **exit `0`** (`0 errors, 0 warnings`) | Clean. |
| `npm --prefix apps/customer-portal run build` | **exit `0`** (`15/15` static pages) | Next.js `16.2.9` standalone production build. |
| `npm --prefix apps/admin-portal run build` | **exit `0`** (`11/11` static pages) | Next.js `16.2.9` standalone production build. |

---

## 9. Local Runtime Verification & Stage 1 Smoke Test

- **Local Port Probe (`127.0.0.1`):** PostgreSQL `:5432` **OPEN** (verified read-only via `db_connector`); `:5433`, `:6379` (Redis), `:7233` (Temporal), `:8000` (API), `:9000` (MinIO), `:9200` (OpenSearch), `:11434` (Ollama), `:3000`, `:3001` **closed**.
- **Docker Desktop:** Daemon **not running** (`//./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified`), so Compose stack health checks were **not** executed (`BLOCKED` pending Docker Desktop start).
- **Stage 1 Real-Source Smoke Test:** Executed read-only HTTP request against the authorized public **FDIC BankFind API** (`GET https://banks.data.fdic.gov/api/institutions?limit=1` with `User-Agent: DataExtractionSmokeTest/1.0`):
  - Sandboxed attempt: `HTTP 403` (blocked by sandbox outbound network policy).
  - Unsandboxed host read-only attempt: **`HTTP 200`, `RECORDS: 1`, `FIRST_NAME: Northeast Bank of Sanford`**.

---

## 10. Git Commit Summary (`feature/data`)

1. `b8b2739` — `fix(security): remediate API SQLi, SSRF, auth, RBAC, and secret leaks` (22 files, `+490/-142`)
2. `69e8b10` — `fix(temporal): stabilize queue routing, DLQ replay, OSM bridge, and supervisors` (16 files, `+163/-50`)
3. `d951d1d` — `fix(data): remove fabricated outputs and harden scraper/discovery bugs` (9 files, `+61/-111`)
4. `23ff915` — `fix(frontend): remove fabricated fallback telemetry and align portal configs` (15 files, `+63/-303`)
5. `e9078c1` — `chore(infra): align worker queues, K8s/Nginx configs, and test runner checks` (15 files, `+196/-84`)
6. *(This commit)* — `docs: sync README and add refactoring stabilization report`

**Intentionally left unstaged (pre-existing developer WIP preserved verbatim):**
- `API.md`, `TESTING.md`, `docs/operations/v2-implementation-status.md`, `infra/docker/Dockerfile.worker`, `packages/infrastructure/migration_manager.py`, `packages/scrapers/mexico/*`, `packages/temporal/workers/worker_geospatial.py`, `requirements.txt`, plus untracked `google_maps/roshan/`, `google_maps_stage1_router.py`, `027_gmaps_stage1.sql`, etc.
- `packages/api/main.py` and `.env.example` *(contain both pre-existing WIP and our targeted security/typo patches — review and commit with the WIP owner)*.
- `apps/*/next-env.d.ts` *(regenerated automatically by `next build`)*.

---

## 11. Remaining Blockers & Outstanding Stage 1 Issues

### Platform Blockers (for `PASS` / Production)
1. **Docker Desktop & Temporal runtime:** Start Docker Desktop, run `validate_local_ready.py --env-file .env.local` outside sandbox (for `os.link` and Docker checks), and run live workflow/worker smoke tests across all 8 queues.
2. **Database migration ledger drift:** Reconcile `public.schema_migrations` (`001`–`005` recorded) against the 22 live schemas on `:5432` after full backup; ratify physical schema ownership and apply `007`/`024`–`027` cleanly on disposable DBs.
3. **Architecture sign-off gates (`v2-implementation-status.md`):** Ratify ADRs `0001`–`0005` & `0008`, select one canonical Google Maps stack (`src/gmaps_scraper/` vs `roshan/`), build DuckLake/S3 Stage 6 commit protocol, migrate OpenSearch CDC to PostgreSQL FTS/trigram, and implement durable IdP + tenant membership RBAC.
4. **CI gaps:** Wire `contract-tests.yml` and `python-ci.yml` onto `main`, align `ci-backend.yml` PostGIS `15`→`16`, fix `pyproject.toml` `mypy` overrides (`packages.temporal.*`), and expand `playwright.config.ts` beyond `portal-smoke.spec.ts`.
5. **Auth & frontend follow-ups:** Add real `/login` & `/register` UI pages, replace SSE `?token=` query auth with short-lived cookie/ticket auth, extract shared frontend packages (`packages/ui`) to remove 36 duplicated files, and add CSV formula neutralization on export endpoints.

### Outstanding Stage 1 Issues (Next Phase)
- `packages/scrapers/us_enrichment/config/sources.py`: all 12 `US_SOURCES` entries remain `enabled=False`, and `OPENDIRECTORIES` is unregistered (plus unused `directory` param, hardcoded `naics_code="621111"`, no pagination past 100 rows).
- `packages/scrapers/us_enrichment/storage/federal_postgres_writer.py:62` still writes to legacy unqualified `businesses` table.
- `packages/scrapers/mexico/connectors/*`: 7 connectors still emit fixture/synthetic data (`amcham.py:73–86` unreachable); only DENUE and CKAN catalog are live.
- `packages/temporal/activities/open_data_activities.py` (8 activities) and `OpenDataIngestionWorkflow` remain unregistered on all workers (3 discard fetched responses).
- `packages/scrapers/federal/*` thin wrappers still bypass `BaseScraper.fetch()` rate limiting and circuit breaker.
- `services/discovery/src/dataextraction_discovery/adapters/search/searxng_client.py` remains a 1-line scaffold with no SearXNG container configured.
- `packages/infrastructure/migrations/007_schema_layer_standardization.sql:32–36` still contains `GRANT CREATE ... TO PUBLIC` (requires new migration to tighten, never rewriting applied SQL).
- `packages/temporal/workers/worker_geospatial.py` and `packages/scrapers/google_maps/roshan/` remain uncommitted WIP pending source-use approval.

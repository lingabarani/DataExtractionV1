# DataExtraction — Refactoring, Consolidation & Stabilization Report

- **Project Name:** DataExtraction
- **Branch:** `feature/data`
- **Date:** 2026-12-21
- **Final Acceptance Status:** **`PARTIAL`** *(All foundational security, Temporal routing/DLQ, fabricated-data removal, shared frontend extraction (`packages/shared-ui/`), unified read-only source registry, config precedence, architecture drift guards, migration reconciliation plan, startup script checks, and a real end-to-end FDIC + Temporal + SHA-256 provenance + PostgreSQL-rollback Stage 1 smoke test succeeded. Full acceptance remains `PARTIAL` because Docker Desktop daemon is stopped—blocking MinIO/Redis/OpenSearch/Compose health checks—live migration-ledger reconciliation awaits backup + owner approval, `SearXNG` is a 1-line scaffold, and V1→V2 structural convergence / DuckLake / PG FTS / durable IdP remain pending.)*

---

## 1. Independent Architectural Assessment & Conflicts Surfaced

Before modifying code, we independently verified the repository against `project_analysis.md`, `AGENTS.md`, `ARCHITECTURE.md`, `DATABASE.md`, `SECURITY.md`, `API.md`, `TASKS.md`, `docs/operations/v2-implementation-status.md`, and ADRs `0001`–`0005`/`0008`.

Key engineering conflicts surfaced explicitly:
1. **Incremental stabilization vs. big-bang V1/V2 merge:** `packages/` holds **117,936 LOC** of active V1 runtime code, while `services/*` (85%+ 1-line scaffolds), `orchestration/temporal/` (41/42 scaffolds), `apps/api` (35/38 scaffolds), `apps/publication-adapter` (12/13 scaffolds), and `infrastructure/` (65/65 Terraform/Ansible stubs) are mostly target skeletons. Removing `packages/` in one pass would break the working platform and violate §8.
2. **Pre-existing uncommitted developer WIP on `feature/data`:** Preserved 100% untouched (`roshan/` Google Maps Stage 1, Mexico DENUE/SIEM refactor, `027_gmaps_stage1.sql`, `migration_manager.py`, docs). Our security/typo hunks in `packages/api/main.py` and `.env.example` were surgically committed via `git apply --cached --unidiff-zero` (`8353486`), leaving all developer WIP unstaged.
3. **Database migration integrity vs. dual-ledger drift:** Live PostgreSQL (`127.0.0.1:5432/dataextraction`, **PostgreSQL 18.6**) has **22 schemas** because **two** migration ledgers exist (`public.schema_migrations`: `001`–`005`; deprecated `ops_dataextraction.schema_migrations`: `001`–`021`). No applied migration SQL was rewritten and no ledger rows were mutated.
4. **Google Maps stack duality:** `packages/scrapers/google_maps/src/gmaps_scraper/` vs uncommitted WIP `packages/scrapers/google_maps/roshan/` (`GoogleMapsWorkflowInput.mode` defaults to `"fixture"`, defines a separate 9th queue `dex-stage-1-google-maps`). Left unmerged pending owner sign-off; drift guard locks default mode to `"fixture"`.
5. **Superseded technology removal vs. parity:** OpenSearch (`opensearch_cdc_sync.py`) and MinIO/S3 Parquet (`storage_lakehouse.py`) remain active dependencies until PostgreSQL FTS/trigram and DuckLake reach parity. Defaults were hardened without deleting active runtime code.

---

## 2. Before-and-After Repository Structure

- **Frontend shared package (`packages/shared-ui/`):**
  - **Before:** 25 identical UI/lib files duplicated across `apps/customer-portal/src/` and `apps/admin-portal/src/`, plus dead 1-line stubs (`api-client.ts`, `auth.ts`), unused cross-portal AI copies (`ai-keys-panel.tsx`, `autonomy-panel.tsx`, `place-detail.tsx`), and unused `styles/globals.css`.
  - **After:** Extracted all **25 identical files** into `packages/shared-ui/src/` (`@dataextraction/shared-ui`: 18 `components/ui/*.tsx`, `theme-provider.tsx`, `theme-toggle.tsx`, 5 `lib/*.ts`), deleted duplicates/stubs/unused copies (`-2,538` lines), wired `tsconfig.json` paths + `next.config.ts` `externalDir` & webpack `resolve.modules` + `tailwind.config.ts` content globs + `pnpm-workspace.yaml` + root-context standalone Dockerfiles & `infra/docker-compose.yml` (`3001:3001` for `admin-web`).
- **Unified configuration & source registry:**
  - `packages/infrastructure/config_manager.py`: changed `load_dotenv(..., override=True)` → `override=False` so OS env vars take precedence per ADR-0008 and the class docstring.
  - `packages/infrastructure/source_registry.py`: added single read-only facade aggregating `US_SOURCES` (12), `services/discovery` `USA_OPEN_SOURCES` (20), and `config/mexico_sources.yaml` (default-deny: `enabled=False`).
  - `tests/architecture/test_config_and_migration_consistency.py`: added 4 drift guards verifying the 5 mirrored YAMLs in `config/` & `configuration/`, exact 8-queue match between `config/workers.yaml` and `packages/temporal/config.py`, default-deny unified source registry, and `roshan/` default `"fixture"` mode.
- **Temporal, workers & scripts:**
  - `packages/temporal/config.py`: fixed stale `"Exactly 6"` comments to `"8 Standardized Agent Task Queues"`.
  - `packages/temporal/workers/__init__.py` & `workflows/__init__.py`: export all 8 workers and missing workflows.
  - `config/workers.yaml` & `configuration/workers.yaml`: aligned identically to all 8 active agent queues.
  - `scripts/db/apply_kg_migration.py`: marked **DEPRECATED** pointing to `packages/infrastructure/migration_manager.py`.
  - `manage.ps1` & `start.ps1`: fixed `$LASTEXITCODE` checks, added Agents 7 & 8 launchers, removed legacy `OneExtraction\.venv`; both pass PowerShell AST syntax checks (0 errors).

---

## 3. Retained, Merged, Migrated, and Removed Components

| Area | Action | Details |
|---|---|---|
| `packages/shared-ui/` | **Created (Merged)** | 25 shared UI/lib files extracted from both portals; 2 portals' duplicates/stubs removed (`-2,538` lines). |
| `packages/infrastructure/source_registry.py` | **Created (Unified)** | Single read-only catalog across US, discovery inventory, and Mexico YAML registries (all default-deny). |
| `packages/api/` | Retained & Hardened | Fixed SQLi, auth/RBAC, SSRF, path traversal, subprocess env, middleware order, CORS, security headers, rate limiter, audit redaction. |
| `packages/temporal/`, `packages/agents/`, `packages/supervisor/` | Retained & Stabilized | Fixed `data-pipeline` worker gap, DLQ resolution bug, OSM `run_id=` kwarg, `cancel_phase` scope, `PLANNER_DRY_RUN` default (`"true"`), fail-closed visibility, supervisor tools/alerts. |
| `packages/scrapers/`, `packages/discovery/`, `packages/domain/`, `packages/leadintel/` | Retained & Hardened | Removed fabricated MDM/trust-engine/domain outputs, fixed `BaseScraper` circuit breaker, ATS `rowcount`/`commit()`, LinkedIn breaker, `open_map/connector.py`, `suppression.py` fail-closed. |
| `apps/customer-portal/` & `apps/admin-portal/` | Retained & Consolidated | Removed hardcoded telemetry/DLQ/log defaults and fabricated contextual chat fallback; consume `@dataextraction/shared-ui`; Dockerfiles updated for monorepo standalone layout (`apps/<portal>/server.js`). |
| `infra/` | Retained & Fixed | Nginx port `8000` + `/metrics` ACL, K8s DB `dataextraction` + probes + Worker 8 + removed truncated SCRAM hash, `Dockerfile.frontend`, `docker-compose.yml` (`dex-ollama-gpu`, `web`/`admin-web` root context, `3001:3001`). |
| `opensearch_cdc_sync.py` & `storage_lakehouse.py` | Retained (Pending Parity) | Defaults hardened; removal deferred until PG FTS/trigram and DuckLake parity exist. |

---

## 4. Duplicate Code & Configuration Findings (Remaining)

- **Google Maps duality:** `packages/scrapers/google_maps/src/gmaps_scraper/` (active) vs `packages/scrapers/google_maps/roshan/` (uncommitted WIP; separate 9th queue `dex-stage-1-google-maps`, locked to `"fixture"` default by drift guard).
- **Task queue vocabularies:** 8 active `*-queue` queues (`packages/temporal/config.py` / `config/workers.yaml` / `workers/profiles/pools/pools.yaml`), 5 legacy polled queues, target V2 `dex-*` pool contract (`configuration/worker-pools/defaults.yaml`), and `roshan/`'s `dex-stage-1-google-maps`.
- **Dual V1/V2 modules & scaffolds:** `domain/` vs `pipeline/` duplicates (`deduplication.py`/`deduplicator.py`, `splink_engine.py`/`splink_identity_linker.py`, `normalizer.py`), `services/*` scaffolds, `orchestration/temporal/` scaffolds, `infrastructure/` Terraform stubs, `deployments/local/docker-compose.yml` broken relative paths.
- **Uncontrolled migration directory:** `data/migrations/onprem-postgres/` has 0 git-tracked files (`.gitignore` ignores `data/`).

---

## 5. Database Migration & Reconciliation Status

See full plan: [MIGRATION_RECONCILIATION_PLAN.md](../database/MIGRATION_RECONCILIATION_PLAN.md).

- **Live server (`127.0.0.1:5432/dataextraction`):** `PostgreSQL 18.6 on x86_64-windows` (vs Compose `16-3.4` and historical CI `15-3.4`). `enterprise_v2` is **not** present on `:5432`.
- **22 live schemas:** 13 base-table schemas (`master_dataextraction` 53, `staging_dataextraction` 29, `kg_observation` 10, `public` 10, `kg_graph` 9, `discovery_dataextraction` 6, `chat_dataextraction` 5, `identity_resolution` 4, `ops_dataextraction` 4, `raw_dataextraction` 4, `search_dataextraction` 3, `kg_audit` 2, `kg_lineage` 1) + 7 compatibility-view schemas (`kg_core` 45, `staging` 10, `kg_resolution` 4, `public` 4, `kg_search` 3, `raw` 3, `staging_dataextraction` 1).
- **Row estimates (`reltuples`):** `staging_companies` ~303,977; `master_dataextraction.organizations` ~286,414; `persons` ~64,164; `discovery_dataextraction.organizations` ~2,212.
- **Root cause solved:**
  - `public.schema_migrations` (`migration_manager.py`): 5 rows (`001`–`005`, applied `2026-11-02`); `005` is **`CONTENT_CHANGED`** (`db=8f1aacab3a`, `disk=dd12d6f6bf`).
  - `ops_dataextraction.schema_migrations` (`scripts/db/apply_kg_migration.py`, now deprecated): 21 rows (`001`–`021`, backfilled `2026-11-22`); all 8 drifts (`006`, `007`, `015`–`020`) are strictly **`LF` vs `CRLF`**.
  - `022`–`027` are missing from **both** ledgers.
- **Security remediation required (new migration `028`):** `007_schema_layer_standardization.sql:32–36` runs `GRANT USAGE, CREATE ON SCHEMA ... TO PUBLIC`. Do not edit `007`; revoke via new forward-safe migration after confirming named role grants.

---

## 6. Security Fixes Implemented

Committed across `b8b2739` and `8353486` (summary):
- SQLi allowlist before DB connect (`leads_router.py`), `require_admin` RBAC across privileged routers (`map_extraction_router.py`, `duplicates_router.py`, `governance_router.py`, `dlq_router.py`, `delivery_router.py`, `prospecting_router.py:/push-onereach`, `ai_router.py:/settings/*`, `chat_router.py:/reviews*`).
- SSRF/TLS/redirect hardening (`check_dns=True`, `follow_redirects=False`/`allow_redirects=False`) across `leads_router.py`, `email_crawler.py`, `website_intelligence_activities.py`, `onereach_delivery_service.py`, `technographic_sniffer.py`, `deep_intelligence.py`, `ai_router.py`.
- Path traversal containment & minimal subprocess env in `map_extraction_router.py`.
- Removed hardcoded secrets/defaults (`onereach-prod-secret-token`, `minioadmin`/`miniopassword`, `admin`/`admin`), blocked `AUTH_REQUIRED=false` in `staging`, defaulted `AUTH_LOCAL_OPERATOR_ADMIN=false`, `OPENSEARCH_VERIFY_CERTS=true`.
- `log_redaction.py` & `audit_middleware.py` redact JWTs, query tokens, and URL passwords; `rate_limiter.py` locks & exempts `/health/live`/`/health/ready`; `suppression.py` fails closed.
- `packages/api/main.py` (`8353486`): middleware order so `CORSMiddleware` wraps `429`, security headers (`X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`), stopped reflecting `*` with `Allow-Credentials: true`.
- `.env.example` (`8353486`): fixed `0.a85` → `0.85` typo.

---

## 7. Temporal Integration & Orchestration Changes

- Verified single active 8-queue contract in `packages/temporal/config.py`, `config/workers.yaml`, `configuration/workers.yaml`, `workers/profiles/pools/pools.yaml`, `infra/docker-compose.yml`, and `infra/k8s/07-distributed-workers-deployment.yaml`.
- Added automated drift guard (`test_temporal_task_queues_match_workers_yaml`).
- Verified live Temporal execution end-to-end using bundled `bin/temporal.exe server start-dev` (see §9).

---

## 8. Test Commands & Actual Results

| Command | Actual Result | Notes |
|---|---|---|
| `python scripts/validation/validate_local_ready.py --env-file .env.local` *(unsandboxed)* | **`186 passed in 4.83s`**, `LOCAL_STATIC_ACCEPTANCE=passed` | Exit `1` solely due to `LIVE_SERVICES_UNAVAILABLE: Docker engine is inaccessible`. |
| `python -m pytest tests/architecture tests/contract --basetemp=.tmp-pytest -q` | **`16 passed in 6.31s`** | Includes 4 new config/queue/source-registry/roshan drift guards. |
| `python -m pytest tests/unit/discovery tests/unit/federal tests/unit/gmaps tests/unit/osm tests/unit/scrapers tests/unit/ai_stack tests/security --basetemp=.tmp-pytest -q` | `531 passed, 4 failed, 51 skipped` (`155.81s`) | 3 failures were outdated assertions for removed fabrication / fail-open defaults (`test_leadintel.py`, `test_planner.py` ×2) → **updated & re-verified: `35 passed, 2 skipped` (`2.41s`)**. 1 failure (`test_openmap_connector_reconcile_checkpoints`): `EnterpriseCheckpointManager` reads live PG `:5432` where `("Alabama", "healthcare")` is already `COMPLETED`. |
| `python -m pytest tests/unit/backend/test_phase*.py ...` (31 backend test files) | `374 passed, 1 failed` (`40.71s`) | Only failure: `test_phase6_delivery.py:78` checked moved `apps/customer-portal/src/lib/api.ts` → **updated to `packages/shared-ui/src/lib/api.ts` & re-verified**. |
| `npm --prefix apps/customer-portal run typecheck && lint && build` | **`exit 0`** (`0 errors, 6 warnings`, `15/15` static pages) | After extracting `packages/shared-ui/` and adding `tsconfig.json` `@types/*` + `webpack.resolve.modules`. |
| `npm --prefix apps/admin-portal run typecheck && lint && build` | **`exit 0`** (`0 errors, 0 warnings`, `11/11` static pages) | Clean standalone build (`apps/admin-portal/server.js` layout confirmed). |
| PowerShell AST parse (`start.ps1`, `manage.ps1`) | **`0 parse errors`** on both | Verified via `[System.Management.Automation.Language.Parser]::ParseFile`. |

*Note:* `tests/unit/backend/test_agent1..7_execution.py` and `test_agent2_p0_production_readiness.py` were not run in this batch because prior runs hung awaiting live external services/DB fixtures.

---

## 9. Local Runtime Verification & Real Stage 1 Smoke Test

- **Local services status:**
  - PostgreSQL (`127.0.0.1:5432/dataextraction`, PG 18.6): **UP** (verified via live pool + rolled-back write).
  - Temporal (`bin/temporal.exe server start-dev` on `127.0.0.1:7233`): **VERIFIED** during smoke test and cleanly stopped.
  - Docker Desktop daemon: **STOPPED** (`BLOCKED` — Compose stack, Redis, MinIO, OpenSearch, Ollama not started).
  - SearXNG: **NOT DEPLOYED** (1-line scaffold only in `services/discovery/.../searxng_client.py`; no container in `infra/docker-compose.yml`).
- **Real End-to-End Stage 1 Smoke Test (`exit 0`, `12s`, unsandboxed):**
  - **Command:** temporary `bin/temporal.exe` + `Worker(task_queue="registry-ingestion-queue")` + `Stage1FdicSmokeWorkflow` executing real FDIC BankFind fetch → `LocalEvidenceRepository` SHA-256 staging → standardization (`format_postal_code`, `validate_contact`, `lead_score_from_contact`) → `upsert_staging_record` on live `:5432` → guaranteed `conn.rollback()`.
  - **Workflow ID:** `stage1-fdic-smoke-b1ea3747`
  - **Run ID:** `01a2998c-ae47-7df5-9a73-bfa55d3437db`
  - **Status:** `COMPLETED`
  - **Records fetched / standardized:** `3` (`HTTP 200`): `JPMorgan Chase Bank, National Association`, `Bank of America, National Association`, `Citibank, National Association`
  - **Provenance manifest:** `artifact_id="fdic-b1ea3747.json"`, `bytes=824`, `sha256="1b6434647cec4e2817fcd26c4801354797e2ac4c94e2fa7268802ff3d8f1357f"`, `rights_classification="approved"` (verified via `read_verified()`).
  - **DB persistence & cleanup:** `db_verified_in_tx=3`, `rolled_back=true`, `db_post_rollback_count=0`.

---

## 10. Git Commit Summary (`feature/data`)

1. `b8b2739` — `fix(security): remediate API SQLi, SSRF, auth, RBAC, and secret leaks` (22 files, `+490/-142`)
2. `69e8b10` — `fix(temporal): stabilize queue routing, DLQ replay, OSM bridge, and supervisors` (16 files, `+163/-50`)
3. `d951d1d` — `fix(data): remove fabricated outputs and harden scraper/discovery bugs` (9 files, `+61/-111`)
4. `23ff915` — `fix(frontend): remove fabricated fallback telemetry and align portal configs` (15 files, `+63/-303`)
5. `e9078c1` — `chore(infra): align worker queues, K8s/Nginx configs, and test runner checks` (15 files, `+196/-84`)
6. `913eef0` — `docs: sync README and add refactoring stabilization report` (2 files, `+199/-10`)
7. `8353486` — `fix(security): apply CORS, middleware order, security headers, and env typo fix` (2 files, `+23/-12`)
8. `38b0d80` — `refactor(frontend): extract 25 shared UI/lib files into packages/shared-ui` (70 files, `+135/-2538`)
9. `d56656a` — `refactor(config): unify read-only source registry, env precedence, and drift guards` (5 files, `+276/-7`)
10. *(Next commit)* — `docs: add migration reconciliation plan, startup guide, updated tests and report`

**Pre-existing developer WIP preserved unstaged:** `API.md`, `TESTING.md`, `docs/operations/v2-implementation-status.md`, `infra/docker/Dockerfile.worker`, `packages/infrastructure/migration_manager.py`, `packages/scrapers/mexico/*`, `packages/temporal/workers/worker_geospatial.py`, `requirements.txt`, remaining WIP in `packages/api/main.py` & `.env.example`, plus untracked `google_maps/roshan/`, `google_maps_stage1_router.py`, `027_gmaps_stage1.sql`, `config/mexico_sources.yaml`, etc.

---

## 11. Remaining Blockers & Outstanding Stage 1 Issues

### Platform Blockers (for `PASS` / Production)
1. **Docker Desktop daemon stopped:** MinIO, Redis, OpenSearch, Ollama, and containerized API/worker/portal Compose health checks cannot run until Docker Desktop is started.
2. **Migration-ledger reconciliation & PG version skew:** Execute backup + staging rehearsal per [MIGRATION_RECONCILIATION_PLAN.md](../database/MIGRATION_RECONCILIATION_PLAN.md); resolve `005` content drift, unify `ops_dataextraction.schema_migrations` into `public.schema_migrations`, standardize PG major version (`18` vs `16` vs `15` CI), and author `028_revoke_public_schema_create.sql`.
3. **Google Maps & V1/V2 architecture decisions:** Select canonical Google Maps stack (`src/gmaps_scraper/` vs `roshan/`), reconcile `roshan/`'s 9th queue, ratify ADRs, build DuckLake/S3 Stage 6 commit protocol, migrate OpenSearch CDC to PG FTS/trigram, and add durable IdP + tenant membership RBAC.
4. **Open test hygiene item:** `test_openmap_connector_reconcile_checkpoints` currently couples to live PostgreSQL `:5432` state instead of a mock/disposable DB.
5. **Security follow-ups:** Replace SSE `?token=` auth, stop minting a fresh JWT on every `/api/auth/me` call, add CSV formula neutralization on export routes, add `/login` & `/register` UI pages.

### Outstanding Stage 1 Issues (Next Phase)
- `packages/scrapers/us_enrichment/config/sources.py`: all 12 `US_SOURCES` remain `enabled=False`; `OPENDIRECTORIES` unregistered (ignores `directory`, hardcoded NAICS `621111`, no pagination past 100 rows).
- `packages/scrapers/us_enrichment/storage/federal_postgres_writer.py:62`: still writes to legacy unqualified `businesses` table.
- `packages/scrapers/mexico/connectors/*`: 7 connectors emit fixture/synthetic data; only DENUE and CKAN catalog are live.
- `packages/temporal/activities/open_data_activities.py` & `OpenDataIngestionWorkflow`: unregistered on all workers.
- `packages/scrapers/federal/*`: thin wrappers bypass `BaseScraper.fetch()` rate limiting/circuit breaker.
- `services/discovery/.../adapters/search/searxng_client.py`: 1-line scaffold, no container configured.

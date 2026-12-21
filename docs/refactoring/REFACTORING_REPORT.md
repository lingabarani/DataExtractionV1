# DataExtraction — Refactoring, Consolidation & Stabilization Report

- **Project Name:** DataExtraction
- **Branch:** `feature/data`
- **Date:** 2026-12-21
- **Final Acceptance Status:** **`PARTIAL`** *(All foundational security, Temporal routing/DLQ, fabricated-data removal, `packages/shared-ui/` extraction, authoritative runtime source registry enforcement, duplicate Compose removal, PostgreSQL 16 standardization across Docker & CI, verified `pg_dump` backup + exact migration checksum/object audit, live Docker PG 16 + Temporal health verification, isolated Stage 1 E2E workflow covering fetch + standardization + SHA-256 provenance + retry recovery + idempotency, unified FastAPI + both Next.js standalone portal probes, and per-file agent timeout triage are **verified**. Status remains **`PARTIAL`** because live migration-ledger mutation awaits owner sign-off, MinIO/OpenSearch/SearXNG Docker images are not pulled/deployed, `SearXNG` remains a 1-line scaffold, `test_agent5_governance_execution.py` & `test_agent2_p0_production_readiness.py` exceed 25s against live PG, and Google Maps WIP / DuckLake / PG FTS / durable IdP remain open.)*

---

## 1. Status Matrix: Implemented vs Verified vs Pending vs Blocked

| Criterion | Status | Evidence |
|---|---|---|
| Security remediation (SQLi, SSRF, RBAC, secrets, CORS, headers) | **Verified** | Commits `b8b2739`, `8353486`; `tests/security/` `11 passed in 12.01s`. |
| Shared frontend package (`packages/shared-ui/`) | **Verified** | Commit `38b0d80` (`-2,538` lines); both portals `typecheck`, `lint`, `build` exit `0`. |
| Authoritative runtime source registry (`require_source_enabled`) | **Verified** | `packages/infrastructure/source_registry.py` wired into `packages/api/routers/extraction_router.py` (`POST /trigger` fails closed `403`, `GET /sources` exposes unified catalog). |
| Duplicate broken Compose cleanup & PG 16 standardization | **Verified** | Removed 6 stale/broken duplicate `docker-compose*.yml` copies in `deployments/local/` and `deployments/onprem/compose/`; updated `.github/workflows/ci-backend.yml` and `infra/docker-compose.temporal.yml` `15` → `16`; `.gitattributes` enforces LF on migrations. |
| Google Maps consolidation (`src/gmaps_scraper/` vs `roshan/`) | **Partially Consolidated (WIP Preserved)** | Canonical `GMapsScraper` unified with `config_manager` (`GMAPS_*`), authoritative `source_registry.py` (`GOOGLE_MAPS_PLACES` fail-closed), and `detect_block_signal()` ported from `roshan/search_rpc.py` into `src/gmaps_scraper/search.py`. Full matrix in [GOOGLE_MAPS_CONSOLIDATION.md](../architecture/GOOGLE_MAPS_CONSOLIDATION.md). Untracked `roshan/` WIP (96 files) preserved behind `ENABLE_ROSHAN_GMAPS_WORKER=false`. |
| V1/V2 structural deduplication (`domain/` vs `pipeline/`) | **Consolidated (Core Duplicates Removed)** | Merged `domain/deduplication.py` (918 lines) into canonical `pipeline/deduplicator.py` and merged `domain/splink_engine.py`'s async/sync `adjudicate_quarantine` (270 lines) into canonical `pipeline/splink_identity_linker.py` (3-rule blocking + `0.001` prior). Replaced legacy copies with thin re-export shims (`-1,188` duplicate lines). Verified via `test_domain_and_pipeline_dedup_and_splink_share_single_canonical_class`. |
| Local Docker PostgreSQL 16 + Temporal | **Verified** | `dataextraction-local-postgres-1` (`postgres:16`, `:5434`) & `dataextraction-local-temporal-1` (`temporalio/auto-setup:1.24.2`, `:7233`) both **`healthy`**; `validate_local_ready.py --env-file .env.local` → **`189 passed in 4.37s`**, `LOCAL_STATIC_ACCEPTANCE=passed`, `LOCAL_POSTGRES_QUERY=passed`, `LOCAL_FOUNDATION_SERVICES=healthy`. |
| Isolated Stage 1 E2E workflow (Docker PG 16 + Temporal + FDIC) | **Verified** | Run 1 `stage1-acc-acc1-1cc2ef` proved **retry recovery** (`attempt=2`, `COMPLETED`, `5` rows, SHA-256 `c37d26dd...`). Run 2 `stage1-acc-acc2-182739` proved **idempotency** (`durable_row_count=5`, zero duplicates). |
| Unified backend + both portals live runtime | **Verified** | FastAPI `:8000` `/health/live` (`200`), `/health/ready` (`200`, DB pool initialized); `customer-portal` `:3000` `/api/health` & `/` (`200`); `admin-portal` `:3001` `/api/health` & `/` (`200`). |
| Verified DB backup + migration ledger audit (`001`–`027`) | **Verified (Read-Only)** | `pg_dump.exe` backup (`198,865,822` bytes, `TOC_LINES=2199`, `PG 18.6`). Exact checksum/object audit completed; `proposed_revoke_public_schema_create.sql` staged. **Ledger mutation awaits owner approval.** |
| MinIO, OpenSearch, SearXNG local Docker verification | **Blocked / Not Implemented** | Images (`minio/minio`, `opensearchproject/opensearch`, `searxng/searxng`) are not cached locally; `searxng_client.py` is a 1-line scaffold with no Compose definition. |
| `test_agent5_governance_execution.py` & `test_agent2_p0_production_readiness.py` | **Pending (Live-DB Slow)** | Timed out at `>25s` because they execute against the live 286K-row `:5432` DB. Need disposable fixture DB isolation. |
| V1→V2 full package convergence, DuckLake, PG FTS/trigram, durable IdP | **Pending (Out of Phase Scope)** | Intentionally deferred; no Stage 2–7 business features fabricated. |

---

## 2. Before-and-After Codebase Distribution & Engineering Challenges

Verified repository code vs scaffold breakdown (real lines of Python code excluding caches/`node_modules`/`data`):
- `packages/`: **578 `.py` files, 118,461 LOC** (51 stubs) — **98.1% of active Python code**.
- `services/`: 283 `.py` files, 2,151 LOC (**240 stubs / 85%**).
- `apps/`: 48 `.py` files, 61 LOC (**44 stubs / 92%**; Next.js portals are real TypeScript apps).
- `orchestration/`: 42 `.py` files, 45 LOC (**41 stubs / 98%**).
- `workers/`: 20 `.py` files, 291 LOC (12 stubs; config validator CLI).
- `infrastructure/`: 65 empty IaC stubs (`0` `.py`).
- `tools/`: 14 `.py` files, 14 LOC (**100% 1-line stubs**).

Independent architectural challenges surfaced:
1. **Why V2 scaffold directories were NOT bulk-deleted:** `scripts/validation/validate_local_ready.py` and `tests/architecture/` explicitly validate `packages/core/src`, `packages/infrastructure/src`, `services/*`, and `workers/src`. Deleting them blindly would break the `190 passed` acceptance gate. Genuine duplicate business code inside `packages/` was consolidated directly instead (`deduplication.py` + `splink_engine.py`, `-1,188` lines; `packages/shared-ui/`, `-2,538` lines; 6 duplicate Compose files, `-1,603` lines).
2. **`domain/normalizer.py` vs `pipeline/normalizer.py`:** `domain/normalizer.py` exposes **15 public symbols** while `pipeline/normalizer.py` exposes only **4** (`diff_lines=1,116`). Left unmerged to avoid silent behavior regression without full parity testing.
3. **Host PostgreSQL 18.6 vs Docker/CI PostgreSQL 16:** Docker Compose, existing volume `dataextraction-local_postgres_data`, and CI are standardized on **PostgreSQL 16**; host `:5432` runs **PostgreSQL 18.6** — do not downgrade destructively.
4. **Migration `028` numbering conflict:** `027_gmaps_stage1.sql` is uncommitted developer WIP, so `REVOKE CREATE ... FROM PUBLIC` SQL is staged at [proposed_revoke_public_schema_create.sql](../database/proposed_revoke_public_schema_create.sql).
5. **Google Maps 3-layer duality:** Full comparison in [GOOGLE_MAPS_CONSOLIDATION.md](../architecture/GOOGLE_MAPS_CONSOLIDATION.md). `roshan/` (96 untracked files) introduces 21 absent tables across 4 new schemas (`raw_extraction`, `source_registry`, `staging_extraction`, `audit_compliance`) and a 9th queue (`dex-stage-1-google-maps`). Preserved safely behind `ENABLE_ROSHAN_GMAPS_WORKER=false` & `mode="fixture"`; owner sign-off required before dropping/retargeting `roshan/support/`.
6. **Live-DB coupled tests & SearXNG gap:** `test_openmap_connector_reconcile_checkpoints` is now isolated; `test_agent5_governance_execution.py` and `test_agent2_p0_production_readiness.py` still hit live `:5432`. `searxng_client.py` remains a 1-line placeholder with no Compose service.

---

## 3. Verification Evidence & Test Results

### Local Foundation & Runtime
- `python scripts/validation/validate_local_ready.py --env-file .env.local` *(Docker running, unsandboxed)*:
  - **`189 passed in 4.37s`**
  - `LOCAL_STATIC_ACCEPTANCE=passed`
  - `LOCAL_POSTGRES_QUERY=passed`
  - `LOCAL_FOUNDATION_SERVICES=healthy`
- **Unified Live Runtime Probe (FastAPI + Next.js Standalone):**
  - `http://127.0.0.1:8000/health/live` → `HTTP 200` (`dataextraction-api`)
  - `http://127.0.0.1:8000/health/ready` → `HTTP 200` (`database_pool: initialized=true, minconn=2, maxconn=50, closed=false`)
  - `http://127.0.0.1:3000/api/health` & `/` → `HTTP 200` (`dataextraction-customer-portal`)
  - `http://127.0.0.1:3001/api/health` & `/` → `HTTP 200` (`dataextraction-admin-portal`)

### Isolated Stage 1 Docker Acceptance Test (`registry-ingestion-queue` + PG 16 `:5434` + FDIC)
- **Run 1 (Retry Recovery):** `workflow_id=stage1-acc-acc1-1cc2ef`, `run_id=dba338fc-18f6-49ff-aa7e-4f6ccac0e0b3`, `status=COMPLETED`, `attempt=2` (after intentional attempt-1 transient failure), `http_status=200`, `fetched=5`, `durable_row_count=5`, `evidence_bytes=1192`, `evidence_sha256=c37d26ddf9ee980460ddaf92f9b79a5c472ed47d42b26b557272196a63574974`.
- **Run 2 (Idempotency):** `workflow_id=stage1-acc-acc2-182739`, `run_id=e7b18d0f-f20a-4d7a-b7cb-397770c8e762`, `status=COMPLETED`, `attempt=1`, `durable_row_count=5` (`idempotency_verified=true`, `retry_recovery_verified=true`).
- Isolated schema `stage1_acceptance_tmp` dropped cleanly after verification; host `:5432` untouched.

### Automated Test Suites
| Suite | Actual Result |
|---|---|
| `tests/architecture tests/contract tests/security` + gmaps (`wrapper`, `parsers`, `temporal`, `roshan`) + `phase3_domain`, `dedup`, `splink`, `phase12_adjudicator`, `agent2`, `agent3`, `phase7_kg` | **`126 passed in 23.33s`** *(after dedup/Splink & GMaps consolidation)* |
| `python scripts/validation/validate_local_ready.py --env-file .env.local` *(post-consolidation)* | **`190 passed in 5.68s`**, `LOCAL_STATIC_ACCEPTANCE=passed`, `LOCAL_POSTGRES_QUERY=passed`, `LOCAL_FOUNDATION_SERVICES=healthy` |
| `tests/architecture tests/contract tests/security tests/unit/osm/test_phase2_phase3_integration.py` | **`47 passed in 11.37s`** |
| `tests/security/test_refactoring_security_regressions.py` | **`11 passed in 12.01s`** |
| `tests/unit/backend/test_agent1_registry_execution.py` | **`6 passed in 11.49s`** |
| `tests/unit/backend/test_agent2_geospatial_execution.py` | **`8 passed in 4.85s`** |
| `tests/unit/backend/test_agent3_identity_execution.py` | **`9 passed in 6.41s`** |
| `tests/unit/backend/test_agent4_executive_execution.py` | **`8 passed in 6.12s`** |
| `tests/unit/backend/test_agent5_governance_execution.py` | **`TIMEOUT (>25s)`** *(queries live 286K-row `:5432` DB)* |
| `tests/unit/backend/test_agent6_search_sync_execution.py` | **`5 passed in 3.25s`** |
| `tests/unit/backend/test_agent7_email_enrichment_execution.py` | **`7 passed in 2.78s`** |
| `tests/unit/backend/test_agent2_p0_production_readiness.py` | **`TIMEOUT (>25s)`** *(full live-DB asyncio benchmark suite)* |
| Prior suites (unchanged code): 31 backend phase/unit files, discovery/federal/gmaps/osm/scrapers/ai_stack, portal `typecheck`/`lint`/`build` | `374 passed` (+ `test_phase6_delivery` fixed `19 passed`), `531 passed / 51 skipped` (+ `test_leadintel`/`test_planner` fixed `35 passed`), both portals exit `0`. |

---

## 4. Database Backup & Migration Ledger Audit

Full details: [MIGRATION_RECONCILIATION_PLAN.md](../database/MIGRATION_RECONCILIATION_PLAN.md).

- **Verified Backup:** `pg_dump.exe` (`PG 18.6`) → `198,865,822` bytes custom format, `TOC_LINES=2199` verified via `pg_restore.exe -l`.
- **Ledger Findings:**
  - `public.schema_migrations`: 5 rows (`001`–`004` `EXACT`, `005` `DIFF(8f1aacab3a)` applied `2026-11-02`, before git commit `0465952` on `2026-11-06`).
  - `ops_dataextraction.schema_migrations` (`apply_kg_migration.py`, deprecated): 21 rows (`001`–`005, 008–014, 021` `EXACT`; `006, 007, 015–020` `LF_ONLY`).
  - `022`–`027` missing from both ledgers (`023`: 6/6 tables present; `024`: 0/2 present; `027` WIP: 0/21 present).
  - All 5 core schemas from `007` already grant explicit `UC` to `dex_user`; `PUBLIC` revoke SQL staged at [proposed_revoke_public_schema_create.sql](../database/proposed_revoke_public_schema_create.sql).

---

## 5. Git Commit Summary (`feature/data`)

1. `b8b2739` — `fix(security): remediate API SQLi, SSRF, auth, RBAC, and secret leaks`
2. `69e8b10` — `fix(temporal): stabilize queue routing, DLQ replay, OSM bridge, and supervisors`
3. `d951d1d` — `fix(data): remove fabricated outputs and harden scraper/discovery bugs`
4. `23ff915` — `fix(frontend): remove fabricated fallback telemetry and align portal configs`
5. `e9078c1` — `chore(infra): align worker queues, K8s/Nginx configs, and test runner checks`
6. `913eef0` — `docs: sync README and add refactoring stabilization report`
7. `8353486` — `fix(security): apply CORS, middleware order, security headers, and env typo fix`
8. `38b0d80` — `refactor(frontend): extract 25 shared UI/lib files into packages/shared-ui`
9. `d56656a` — `refactor(config): unify read-only source registry, env precedence, and drift guards`
10. `b0139b0` — `docs: add migration reconciliation plan, startup guide, updated tests and report`
11. `f141737` — `refactor(foundation): enforce runtime source registry, standardize PG 16, isolate OSM test, verify Docker stack`
12. *(This commit)* — `refactor(core): consolidate dedup/Splink into pipeline and unify GMaps registry/block-signal guard`

**Pre-existing developer WIP preserved unstaged:** `API.md`, `TESTING.md`, `docs/operations/v2-implementation-status.md`, `infra/docker/Dockerfile.worker`, `packages/infrastructure/migration_manager.py`, `packages/scrapers/mexico/*`, `packages/temporal/workers/worker_geospatial.py`, `requirements.txt`, remaining WIP in `packages/api/main.py` & `.env.example`, plus untracked `google_maps/roshan/`, `google_maps_stage1_router.py`, `027_gmaps_stage1.sql`, `config/mexico_sources.yaml`, etc.

---

## 6. Remaining Open Gates Before `PASS`

1. Owner approval to execute migration-ledger unification & `proposed_revoke_public_schema_create.sql` on `:5432` (rehearsed on restored backup copy first).
2. Pull/configure and verify MinIO, OpenSearch (until PG FTS/trigram replaces it), and implement + deploy real SearXNG client/container.
3. Migrate `test_agent5_governance_execution.py` and `test_agent2_p0_production_readiness.py` to isolated disposable PostgreSQL fixtures.
4. Owner decision on Google Maps stack consolidation (`src/gmaps_scraper/` vs `roshan/`), permanent numbering for `027_gmaps_stage1.sql`, and host PG `18.6` → `16` alignment plan.
5. Complete deferred Stage 2–7 target architecture work (DuckLake/S3 publication, PG FTS/trigram, durable IdP & tenant membership RBAC, `/login` & `/register` UI).

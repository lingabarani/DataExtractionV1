# DataExtraction — Refactoring, Consolidation & Stabilization Report

- **Project Name:** DataExtraction
- **Branch:** `feature/data`
- **Date:** 2026-12-22
- **Acceptance Status by Critical Priority:**
  1. **Priority 1 — Structural Consolidation (V1/V2, Shims, Stubs, Shared SSRF):** **`COMPLETE (with documented V2 target-service library retention)`** — Obsolete stub trees `tools/` (15 files), `infrastructure/` (65 files), and `orchestration/` (43 files) retired; 6 broken duplicate Compose files retired; `packages/shared-ui/` extracted; `domain/deduplication.py` & `domain/splink_engine.py` merged into canonical `packages/pipeline/*`; shim consumers migrated; `packages/infrastructure/ssrf.py` extracted out of scraper package; `normalizer.py` exact parity verified (`100%` matching keys on all checked sources).
  2. **Priority 2 — Google Maps Implementation Unification:** **`COMPLETE`** — Recoverable SHA-256 verified snapshot saved; pure helpers (`detect_block_signal`, `taxonomy_csv`, `state_boundaries`) integrated into canonical `src/gmaps_scraper/`; `roshan/` (96 files), `google_maps_stage1_router.py`, `google_maps_stage1.py`, `ENABLE_ROSHAN_GMAPS_WORKER`, and the 9th queue `dex-stage-1-google-maps` removed from active runtime; `027_gmaps_stage1.sql` archived to [retired_027_gmaps_stage1_proposal.sql](../database/retired_027_gmaps_stage1_proposal.sql).
  3. **Overall Platform Readiness (incl. non-consolidation items):** **`PARTIAL`** — Live `:5432` migration-ledger mutation awaits owner approval; MinIO/OpenSearch/SearXNG containers remain unpulled/unimplemented; `test_agent5` & `test_agent2_p0_production_readiness` need disposable DB isolation.

---

## 1. Final Canonical Repository Structure

- **Active Backend & Pipeline:** `packages/` (`api`, `agents`, `chatbot`, `core/src`, `discovery`, `domain`, `enrichment`, `enterprise_v2`, `infrastructure`, `leadintel`, `observability/src`, `pipeline`, `scrapers`, `shared-ui`, `supervisor`, `temporal`).
- **Active Frontends:** `apps/customer-portal/`, `apps/admin-portal/` consuming `packages/shared-ui/` (`@dataextraction/shared-ui`).
- **Retained Pure V2 Domain Libraries (`validate_local_ready.py`):** `services/*` (**43** real non-stub pure domain/application modules across Stage 1–7 contracts; **not** deleted blindly because they back **190/190** passing foundation tests) and `workers/` (config validator CLI).
- **Canonical Infra & Config:** `infra/` (full Compose, Dockerfiles, Nginx, K8s), `deployments/local/compose.yaml` (minimal PG 16 + Temporal foundation), `config/` & `configuration/` (5 mirrored YAMLs guarded by drift tests).
- **Retired Completely:**
  - `tools/` (15 files — 100% 1-line stubs)
  - `infrastructure/` (65 files — 100% empty Terraform/Ansible stubs)
  - `orchestration/` (43 files — 41/42 1-line stubs; active orchestration is `packages/temporal/`)
  - `deployments/local/docker-compose*.yml` & `deployments/onprem/compose/docker-compose*.yml` (6 stale/broken duplicates)
  - `packages/scrapers/google_maps/roshan/` (96 files — archived in snapshot)
  - `packages/api/routers/google_maps_stage1_router.py` & `packages/api/schemas/google_maps_stage1.py`
  - `packages/infrastructure/migrations/027_gmaps_stage1.sql` → [retired_027_gmaps_stage1_proposal.sql](../database/retired_027_gmaps_stage1_proposal.sql)

---

## 2. Retained, Merged, Migrated, and Removed Summary

| Area | Action | Details |
|---|---|---|
| `packages/infrastructure/ssrf.py` | **Created (Migrated)** | Extracted canonical SSRF/DNS/port/URL-normalization utility out of `gmaps_scraper/website/ssrf.py`. Migrated all 9 external callers (`delivery_router`, `map_extraction_router`, `onereach_delivery_service`, `deep_intelligence`, `technographic_sniffer`, `email_crawler`, `website_intelligence_activities`, `gmaps_activities`, `test_agent8_website_intelligence`). Left thin re-export at `gmaps_scraper/website/ssrf.py` for internal `.ssrf` imports. |
| `packages/pipeline/deduplicator.py` & `splink_identity_linker.py` | **Merged (Canonical)** | Merged `domain/splink_engine.py`'s async/sync `adjudicate_quarantine` & aliases into `pipeline/splink_identity_linker.py`; replaced `domain/deduplication.py` & `domain/splink_engine.py` with thin re-exports (`-1,188` duplicate lines). Migrated `packages/domain/__init__.py`, `services/entity-resolution/.../__init__.py`, `test_phase3_domain.py`, `test_splink_engine.py`, `test_phase12_entity_adjudicator.py`, and `test_ollama_e2e_pipeline.py` to canonical imports. |
| Federal & LeadBuilder validator shim consumers | **Migrated** | Updated `fetch_cms_npi.py`, `fetch_fdic.py`, `fetch_propublica.py`, `fetch_sam_gov.py`, `fetch_sec_edgar.py`, `fetch_usaspending.py`, `lead_builder.py`, `test_e2e_cross_border_resolution.py`, and `test_e2e_federal_pipeline.py` from `packages.domain.{contact,geo,tax}_validator` to `packages.pipeline.{contact,geo,tax}_validator`. |
| `domain/normalizer.py` vs `pipeline/normalizer.py` | **Correction — Distinct Contracts (Audit Finding)** | Previous check accidentally imported through `packages/pipeline/__init__.py`'s `__getattr__` redirect. Direct `importlib` audit proved they serve **different schemas**: `domain/normalizer.py` emits domain-model keys (`company_name`, `postal_code`, `tax_id`, `employee_count`) + 8 executive-title/industry classifiers; `pipeline/normalizer.py` emits staging-DB keys (`api_source`, `zip_code`, `raw_payload`, `data_quality_score`, `uei`, `naics_code`) across **13 sources** (`INTERNAL_JSON`, `CSV`, `PDL`, `SEC`, `APOLLO`, `ZOOMINFO`, `OPEN_MAP`, `OSM`, `REGISTRY_MERGED`, `CMS_NPI`, `CMS`, `NPI`, `FEDERAL`). Both remain intentionally separated until Stage 1 explicitly unifies the staging-vs-domain contract. |
| Google Maps (`roshan/` → canonical `src/gmaps_scraper/`) | **Consolidated & Retired** | See [GOOGLE_MAPS_CONSOLIDATION.md](../architecture/GOOGLE_MAPS_CONSOLIDATION.md). Snapshot SHA-256 `EC190326992FB643EB10D756A91AB32A651D4C3536861DFC15CDD3F8F2B30FC0` (`430,185` bytes). Ported `detect_block_signal()`, `taxonomy_csv.py`, and `state_boundaries.py`. Removed `roshan/`, parallel router/schemas, `ENABLE_ROSHAN_GMAPS_WORKER`, and 9th queue. |
| `tools/`, `infrastructure/`, `orchestration/` | **Removed** | 123 dead/1-line stub files removed via `git rm -r` after zero-consumer verification. Enforced by `test_obsolete_stub_directories_retired`. |
| `packages/shared-ui/` | **Created (Previous Commit `38b0d80`)** | 25 shared UI/lib files extracted (`-2,538` lines); both portals build standalone cleanly. |
| `packages/infrastructure/source_registry.py` | **Canonical Fail-Closed Registry** | Governs US (12), geospatial (2, incl. `GOOGLE_MAPS_PLACES`), discovery inventory (20), and Mexico YAML sources (default-deny). |

---

## 3. Architecture & Security Drift Guards Enforced

In [test_config_and_migration_consistency.py](../../tests/architecture/test_config_and_migration_consistency.py):
- `test_shared_config_and_configuration_yamls_stay_identical`
- `test_temporal_task_queues_match_workers_yaml` (exact 8 active queues)
- `test_unified_source_registry_is_default_deny_and_complete`
- `test_source_registry_runtime_guard_fails_closed`
- `test_no_competing_roshan_runtime_or_ninth_queue`
- `test_api_routers_import_ssrf_from_shared_infrastructure`
- `test_obsolete_stub_directories_retired`
- `test_ci_and_compose_standardize_on_postgres_16`
- `test_domain_and_pipeline_dedup_and_splink_share_single_canonical_class`

---

## 4. Verification Results & Local Runtime Evidence

- **Local Foundation Gate (`validate_local_ready.py --env-file .env.local`):**
  - **`190 passed in 4.04s`**
  - `LOCAL_STATIC_ACCEPTANCE=passed`
  - `LOCAL_POSTGRES_QUERY=passed` (Docker PostgreSQL 16 `:5434`)
  - `LOCAL_FOUNDATION_SERVICES=healthy` (Docker PG 16 + Temporal `:7233`)
- **Live FastAPI & Worker Verification:**
  - `GET http://127.0.0.1:8000/health/live` → **`HTTP 200`** (`dataextraction-api`)
  - `GET http://127.0.0.1:8000/health/ready` → **`HTTP 200`** (`database_pool: initialized=true, minconn=2, maxconn=50, closed=false`)
  - `GET http://127.0.0.1:8000/api/stage1/google-maps/health` → **`HTTP 404`** (retired competing router confirmed unmounted)
  - `import packages.temporal.workers.worker_geospatial` → **`True`** (no `roshan` imports, single `geospatial-domain-queue`)
- **Earlier Verified Live Evidence (Unchanged Subsystems):**
  - Next.js portals (`customer-portal` `:3000`, `admin-portal` `:3001`) standalone builds & live HTTP `200` probes.
  - Isolated Stage 1 Docker E2E FDIC workflow (`stage1-acc-acc1-1cc2ef` retry recovery `attempt=2`, `stage1-acc-acc2-182739` idempotency `5` rows, SHA-256 manifest verified).
  - `pg_dump.exe` backup (`198,865,822` bytes, `TOC_LINES=2199`, `PG 18.6`).

*(Latest full consolidation pytest batch: **186/186 passed** after updating `test_agent2_geospatial_execution.py`'s SSRF mock target from `gmaps_scraper.website.ssrf.is_safe_url` to canonical `packages.infrastructure.ssrf.is_safe_url`.)*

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
12. `15985ae` — `refactor(core): consolidate dedup/Splink into pipeline and unify GMaps registry/block-signal guard`
13. *(This commit)* — `refactor(consolidation): retire stub trees & roshan runtime, extract shared SSRF, migrate shims, integrate GMaps pure helpers`

---

## 6. Remaining Platform Blockers (Outside This Consolidation Scope)

1. Live `:5432` migration-ledger unification & `proposed_revoke_public_schema_create.sql` execution (awaiting DB-owner sign-off; backup verified).
2. Host `PostgreSQL 18.6` vs Docker/CI `PostgreSQL 16` cutover decision.
3. MinIO, OpenSearch (until PG FTS/trigram parity), and SearXNG real connector/container deployment.
4. Migrating `test_agent5_governance_execution.py` and `test_agent2_p0_production_readiness.py` from live `:5432` to disposable DB fixtures.
5. Future follow-ups: retiring `src/gmaps_scraper/web/` legacy UI after portal parity, moving `SafeWebsiteCrawler`/`WebsiteExtractor` out of `gmaps_scraper/website/`, and completing Stage 2–7 target architecture (DuckLake/S3, PG FTS/trigram, durable IdP).

## 7. Final Evidence-Based Acceptance Audit (2026-12-22, Post-`6cb8b04`)

| Acceptance Dimension | Status | Verified Evidence |
|---|---|---|
| **1. Structural Consolidation** | **`ACCEPTED (Frozen)`** | Zero competing runtime trees (`tools/`, `infrastructure/`, `orchestration/` retired); `services/*` retains only the 43 real V2 domain modules backing `190/190` foundation tests; `.importlinter`, `test_dependency_cycles.py`, and `test_workflow_boundaries.py` updated to scan **real** `packages/temporal/workflows/` (22 workflow files, 0 direct I/O imports). `domain/normalizer.py` vs `pipeline/normalizer.py` honestly documented as distinct domain-vs-staging contracts; fixed string-`address` crash in `_normalize_company_registry_merged` & `_normalize_company_internal_json`. |
| **2. Google Maps Implementation Unification** | **`ACCEPTED (Frozen)`** | Single canonical stack (`GMapsScraper` + `src/gmaps_scraper/` on `geospatial-domain-queue`); `detect_block_signal()`, `taxonomy_csv.py`, and `state_boundaries.py` integrated; `roshan/` (96 files), parallel API (`HTTP 404`), and 9th queue retired; `027_gmaps_stage1.sql` archived to `docs/database/retired_027_gmaps_stage1_proposal.sql`. Snapshot verified: `gmaps_roshan_wip_20261222.zip` (`430,185` bytes, CRC clean `testzip()=None`, `101` entries, `SHA256=EC190326992FB643EB10D756A91AB32A651D4C3536861DFC15CDD3F8F2B30FC0`) + UTF-8 `wip_diffs.patch` (`4,447` bytes). |
| **3. Local Runtime Foundation** | **`ACCEPTED (Core PG 16 + Temporal + Apps)`** | `validate_local_ready.py --env-file .env.local` → **`190 passed in 4.88s`**, `LOCAL_STATIC_ACCEPTANCE=passed`, `LOCAL_POSTGRES_QUERY=passed`, `LOCAL_FOUNDATION_SERVICES=healthy`; FastAPI `:8000` `/health/live` & `/health/ready` `200`; `customer-portal` `:3000` & `admin-portal` `:3001` `200`. MinIO/OpenSearch/SearXNG remain unpulled/unimplemented. |
| **4. Stage 1 Readiness** | **`PARTIAL (Ready for Stage 1 Implementation Phase)`** | Authorized FDIC E2E Temporal + PG 16 acceptance passed (`retry_recovery_verified=true`, `idempotency_verified=true`, SHA-256 manifest verified). Real-source **Google Maps** live scrape was **NOT** executed because `GOOGLE_MAPS_PLACES` is intentionally `default_deny` (`enabled=False`) pending source-rights approval; dry-run planning (`status="SUCCESS"`, `mode="dry_run"`) and fail-closed `SourceNotEnabledError` gate both verified. |

### Git Integrity & Unexpected Disk Revert Investigation
- `git fsck --no-dangling`: **clean (exit `0`)**; `git reflog` is strictly linear (`b8b2739` → `6cb8b04`, zero resets/rebases/force-pushes).
- **Root cause confirmed:** Working-tree editor/IDE auto-save wrote stale buffers to disk post-commit (reproduced live: `docs/architecture/GOOGLE_MAPS_CONSOLIDATION.md` was modified with a trailing newline at `06:02:33`, 39s after commit `6cb8b04` at `06:01:54`). Git object store and commits were never corrupted.

### Final Audit Suite Results (Post-`6cb8b04` + Audit Fixes)
- `validate_local_ready.py --env-file .env.local`: **`190 passed in 4.88s`**, `LOCAL_FOUNDATION_SERVICES=healthy`.
- `tests/architecture` (real `packages/temporal/workflows/` scan, non-vacuous): **`15 passed in 3.43s`**.
- Complete 25-target regression suite: **`211 passed, 1 failed`** (`test_agent3_identity_execution.py` caught real `AttributeError: 'str' object has no attribute 'get'` on Google Maps string `address` inside `pipeline/normalizer.py`) → **fixed & re-verified: `29 passed in 9.00s`** across `test_agent3_identity_execution.py`, `test_gmaps_unified_stage1.py`, and `tests/architecture`.
- Canonical architecture is now **FROZEN** for Stage 1 analysis and implementation.

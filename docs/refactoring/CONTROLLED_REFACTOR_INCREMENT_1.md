# DataExtraction — controlled enterprise refactoring, increment 1

## Scope and branch state

- Local branch: feature/lingabarani; base 3d0804ba2dc293f027076fa980884178900b4361.
- Read-only architectural reference: origin/feature/roshan, b16c18a87bbcb2f18dbff7f7ecf0b366efa4384b.
- Source changes are local, uncommitted. Neither remote branch was modified, merged or pushed.
- No application PostgreSQL, Temporal, MinIO, DuckLake or AWS resource was changed.
  The remote snapshot does not contain the previously reported laptop-only migration 039
  or all local Stage 1–2 work. Preserve those files and reconcile conflicts before use.
- **Disposition: candidate increment, not production-ready; do not deploy until release gates pass.**

## Functional modifications

| Area | Changed behavior | Evidence / boundary |
|---|---|---|
| Architecture | Working responsibilities in the six target packages; old paths delegate where practical. | ADR 0011; existing modules are retained. |
| Configuration/dependencies | Bounded pool/HTTP/search settings, encoded DB URI, staging guards, regenerated fully resolved requirements lock. | Clean Python dependency sync, test collection. The existing lock conflict between MCP/settings/JWT/server dependencies is resolved in this environment. |
| Logging | Structured UTC context, nested secret/contact redaction, exception trace sanitization, existing logging imports retained. | Unit assertions for original and new log behaviors. Not a guarantee against every possible secret format. |
| DB access | Synchronized pool initialization, unhealthy connection discard, typed failure, read-only transaction boundary, real health probe. | Unit tests; real DB pool and migration integration pending. |
| Search | Parameterized, tenant-scoped published projection query; FTS/trigram, bounded inputs and SQL timeout; failure is 503, not an empty success. | Unit tests; migration 040 and publication/tenant backfill are gated. Previously visible unqualified default rows may not be returned. |
| HTTP and SearXNG | Configurable shared transport, safe status/read retry methods, shared SEC host-family pace, download cap and partial-file cleanup; typed SearXNG malformed/failed responses. | Unit tests with injected transports; distributed quotas, real upstream and complete adapters remain pending. |
| Stage 2 | Fix robots call signature/path checks, fail closed on blocked robots service, verification SQL tuple shape, DB errors propagate, remove self-generated name/postal evidence, stop treating a candidate domain as verified. | Behavioral unit tests; production Stage 1→2 durable handoff and ownership verification still pending. |
| Temporal / DLQ | Fenced per-record lease, attempt ceiling, explicit quarantine/reprocess/escalation, idempotent finalization; no generic source rerun called a recovery. Preserve old workflow command path for replay. | Unit tests and sandbox preparation; migration 041 and live history replay/actual concurrency tests pending. |
| Workflow reporting | Agent 8 and master orchestration no longer normalize failed/partial outcomes to completed; missing quality and confidence metrics remain unknown. | Focused tests; legacy Agent 6 OpenSearch execution path remains a release blocker. |
| Frontend | Shared backend-confirmed auth hook (no fabricated local admin), checked request origin, real configured API origin, bounded request timeouts and configurable Docker API host port. | Both TypeScript and Next.js production builds, frontend API security test. Browser/live auth and SSE security gates pending. |

## Actual qualification evidence

- Dependency install: uv pip compile + uv pip sync succeeded using Python 3.12.
- Test collection after final tests added: **1,551 tests, no collection errors**.
- Focused Python regression (configuration, Stage 1–3 contracts, Stage 2 selective
  integration, Agent 8, DLQ, HTTP, API/auth, Temporal orchestration and architecture):
  **181 passed**. See test_controlled_refactor.py for 21 new test cases including
  parameterized cases; specific count is reported by pytest collection.
- Existing broad unit/architecture attempt: **173 passed, 48 skipped, 22 failed,
  8 errors**, stopped at --maxfail=30. This was before the final incremental
  changes and is not a full-suite pass. Several tests labeled unit require real
  pg/MinIO/Temporal. Three failures (two Apollo B2B endpoints, one GMaps SSRF
  test) reproduced on the unchanged HEAD using the same dependency environment.
  Not all failures have been classified; broader suite remains blocked.
- New live PostgreSQL acceptance suite: **2 safely skipped** without a dedicated
  database DSN. Starting an isolated embedded PostgreSQL instance failed because
  the execution environment disallows local socket creation. No SQL migration
  or live DB test has been performed.
- Temporal SDK sandbox preparation: DLQReplayWorkflow, Agent8WebsiteIntelligenceWorkflow,
  MasterOrchestrator all prepared successfully. This is not replay of a production history.
- Ruff fatal runtime checks on changed Python files: passed.
- Admin Portal and Customer Portal: npm ci (ignore scripts), TypeScript typecheck
  and Next.js 16.2.9 production build passed; Next.js generated 11/11 and 15/15
  static-page build steps respectively. No real browser network qualification.
- Frontend Node API tests: **2 passed** (origin/token protection and same-origin prefix).
- Historical migrations 001–038 unchanged. No remote push.

## Migration requirements and cutover hold

**040_published_search_contract.sql** — additive projection columns, tenant/canonical
uniqueness, optional minimal publication-status grant, query indexes.
**041_dlq_replay_claims.sql** — lease, fencing token, outcome, recovery notes, indexes.
Both are proposals for the next controlled migration review, not applied DDL.

The legacy projection (created in migration 001 and renamed by later migrations)
can have mandatory org_id/legal_name fields, a global org_id primary key and
existing rows without tenant/canonical/version mappings. Do not assume 040
automatically resolves this schema shape or allows multiple tenants to publish
the same canonical entity. Verify actual columns/constraints/indexes, quality
and publication ledger parity on a restore, then implement an approved non-lossy
publisher/backfill strategy. The new search requires a matching published ledger
row and will not expose old default/unpublished data. Missing intelligence fields
remain null. Check the test tenant and application role permissions explicitly.

Migration 041 must be applied and verified before activating the new DLQ path.
Drain/version workers or replay old histories, prevent parallel legacy/manual
replayers competing with lease owners, confirm concurrency and timeout recovery,
and update monitoring for QUARANTINED / REPROCESS_REQUIRED / REPLAYING / ESCALATED.
The existing legacy recovery/administrative paths are not fully fenced yet.
No destructive operations or blanket re-certification.

## Remaining phase plan / mandatory blockers

1. Reconcile pinned source with laptop-only work (including migration 039). Inventory
   actual workflow histories, queue registrations, configuration, and migration ledger.
2. Qualify 040/041 against a restored copy and a fresh install; compare schema and
   retained data, verify RBAC/RLS, isolate test data, and prove rollback.
3. Complete authoritative Open Directories + Google Maps source registry and unified
   Stage 1 checkpoint/raw-observation/outbox contract. Stage 2 must consume exact
   source observation/batch IDs, including missing websites, not global newest rows.
   Wire existing multiquery ledger activity into the real production workflow and
   verify candidate ownership and all external sources with permitted credentials.
4. Complete Stage 3 canonical ID/tenant constraints, reversible Splink merges, Stage 4
   contact verification, Stage 5 durable quality/quarantine gates, full country
   taxonomy dataset coverage and versioned mapping, without fabricated evidence.
5. Commit real Stage 6 master data and publication ledger atomically with recoverable
   DuckLake snapshot/outbox. Wire Stage 7 projection publication into the production
   workflow and replace the remaining active legacy Agent 6 OpenSearch CDC path only
   after PostgreSQL replacement qualification. Migrate legacy projections with
   explicit tenant authorization; prove no synthetic or quarantined leakage.
6. Finish six-package consolidation (agents for all seven stages, database models and
   repositories, all integration adapters, workflows/activities/workers/schedules,
   service boundaries, package/install/import and CI checks). No parallel duplicate
   implementations or premature removal of working compatibility paths.
7. Complete browser login/logout/auth and API contracts, secure SSE short-lived stream
   tickets, verify export/data access tenant policies, all live service integrations,
   10k/50k/100k/production-target stress/fault tests, backup restore, monitoring and
   full regression suite; publish only after signed acceptance. AWS remains separate.

## Rollback / handover

No rollback is currently needed: no live DB or remote ref changes were made.
Review the standalone patch in a clean local branch at the pinned revision.
If the colleague's checkout differs or includes uncommitted work, do not reset
or apply blindly; first reconcile and preserve local fixes. A code rollback after
migration deployment requires a separate compatibility assessment, worker history
drain/replay and a verified database backup. Do not drop additive columns, delete
historical records, or reset a migration ledger as an automatic rollback.

## Documentation and evidence files

ADR 0011, API.md, ARCHITECTURE.md, DEVELOPMENT.md, new unit/opt-in PostgreSQL tests,
and frontend API test describe the increment and qualification procedure.

# Controlled refactoring increment 3 — Stage 1 discovery ownership

**Target branch:** `feature/lingabarani`; base `01da78026da1fbeed5418ca4eb76067e7a904dbd`.
**Scope:** Local code review and disposable PostgreSQL qualification. Roshan's
reference branch is unchanged. No production database, remote branch or AWS
resources were modified.

## Active path and canonical owners

| Responsibility | Canonical implementation | Existing compatibility entry point |
|---|---|---|
| Source aliases, operator exclusions and geography selection | `packages/agents/stage_1_discovery/selection.py` | Registry and geospatial workflows |
| Deterministic source configuration and task planning | `packages/agents/stage_1_discovery/planning.py` | Same Temporal activity inputs/order |
| Six registry CLI arguments | `packages/integrations/open_directories/registry.py` | Existing six activity names and CLI scripts |
| Registry process lifecycle and completion receipts | `packages/integrations/open_directories/runner.py` | Federal activity wrapper |
| Official/open data API and bulk acquisition | `packages/integrations/open_directories/acquisition.py` | Existing open-data, DENUE and durable bulk activity names |
| Google Maps collection and mapping | `packages/integrations/google_maps/collection.py`, `normalization.py` | Existing Google Maps collection activity, scraper engine |
| OSM collection, mapping and grid planning | `packages/integrations/openstreetmap/collection.py`, `normalization.py`, `planning.py` | Existing OSM collection activity, collector engine |
| Canonical staging and Google Maps writes | `packages/database/repositories/staging_writer.py`, `gmaps_writer.py` | Legacy writer imports re-export the same functions |
| Checkpoint persistence | `packages/database/repositories/gmaps_checkpoints.py`, `osm_checkpoints.py` | Legacy checkpoint imports re-export the same classes |

The CLI scripts and low-level source engines remain in `packages/scrapers`.
They are still the implementations called by the new integration layer, not
duplicated engines. The existing MCP lookup/health/enrichment activities retain
their service boundary. The business-stage agents package no longer imports
the legacy supervisor implementation eagerly; historical supervisor exports
are lazy compatibility attributes.

## Actual fixes and configuration

- Registry subprocess output remains bounded. A process exiting zero without
  a valid final status, matching source and nonnegative integer receipt counts
  fails; raw child output and arbitrary receipt reasons are not propagated.
  An allowlisted executable and explicit process settings control execution.
  Tests execute local fixture subprocesses for scope propagation, timeout,
  missing receipts and cancellation, not live external scrapes.
- Central configuration supports `FEDERAL_CMS_DEFAULT_LIMIT` and
  `FEDERAL_SEC_FORM_TYPES`, retaining existing defaults. The source builder
  receives injected settings and a date from the activity, not the workflow.
- The open-data API/bulk operations run off the activity event loop with
  cooperative cancellation at heartbeat and connection boundaries. Required
  database connections fail explicitly instead of returning zero writes as
  success. Unimplemented durable bulk ingestors fail before downloading.
  A nonempty legacy `db_dsn` workflow argument is now rejected deliberately;
  configure the worker pool instead. No in-repository caller passes that
  argument. Inputs already present in historical Temporal histories require
  operator review before retry.
- Google Maps scoped requests require explicit valid regions/run IDs and
  PostgreSQL checkpoint writes fail closed. The checkpoint reader restores
  pages-fetched counters. Scoped failures writing canonical locations abort
  the batch. Source proxies are explicit; website verification and crawling
  do not inherit ambient proxies. `GMAPS_KEEP_RUN_SQLITE` is centrally read.
- OSM dry-run planning computes the real region grid without initializing the
  collector, accessing PostgreSQL or contacting Overpass. Invalid grid steps
  fail. Scoped location-write failures abort the batch. Legacy recovery and
  file formats remain accessible.
- No changes to table definitions, migration numbering, historical records,
  activity names, result keys, task queues or frontend endpoints were made.
  Source receipts and failure handling intentionally differ when an invalid
  execution would previously have been acknowledged.

## Qualification evidence and limitations

The final focused regression run passed **210 tests in 21.08 s** in the repository's Python environment, including the
Stage 1–3 closure and architecture suites, registry CLI contracts, real
subprocess fixture tests, source normalization/planning, Google Maps bounded
fixture collection, DLQ, API/worker regression tests and Temporal SDK sandbox
preparation (seven workflow definitions). Five PostgreSQL integration tests passed in the disposable
`dex_refactor_test_increment2` database (2.82 s), including canonical scoped
writes, Stage 2 and Stage 3 checkpoint behavior, Google Maps run checkpoint
isolation, and **legacy OSM checkpoint lifecycle only**. The disposable
fixture is not a complete migrated application database.

Do not advertise production readiness. Remaining release gates:

1. Scoped OSM PostgreSQL tables still key by state, field and chunk rather
   than pipeline run. A per-run progress filename alone does not isolate the
   PostgreSQL checkpoints or shared raw folders. A separately reviewed forward
   migration and run-scoped artifact/checkpoint contract are needed before
   concurrent OSM runs can be certified. OSM resume across workers and
   cancellation of in-flight external queries have not been qualified.
2. The physical legacy source engine and CLI modules, source-specific SQL and
   runtime `sys.path` bootstraps have not all been retired. Existing legacy
   open-data/API paths still require source-policy and scope-membership parity;
   Census aggregates must be separated from real business entities, and
   source quality/coordinate precision must be evidence-based. GLEIF optional
   enrichment and the MCP paths were retained, not re-certified here.
3. Replay actual deployed Temporal histories and run the real worker topology
   on the target environment. SDK sandbox loading and mock activity tests
   do not prove full live workflow replay. Test cancellation during synchronous
   bulk ingestion and recoverable watermark/lease failures.
4. Qualify the complete source roster and external access, raw lineage and
   MinIO/DuckLake integrity, concurrency/rate limits, quotas, source-specific
   freshness, backfill and recovery. No live source scraping or throughput
   measurements were performed in this increment.
5. Reconcile and qualify prior migration 039 and migrations 040–042 against
   the authoritative application database before deploying. No new migration
   is introduced here.

## Rollback

Review active histories and stop/drain changed worker processes before reverting
this code increment. Existing database objects are retained and no historical
records are deleted. The old import paths continue to resolve. Rollback does
not authorize restoring, deleting or otherwise modifying the live database.

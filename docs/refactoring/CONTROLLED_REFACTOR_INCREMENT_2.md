# Controlled refactoring increment 2 — Stage 1–3 qualification

Target: feature/lingabarani, based on 3d0804ba. The feature/roshan branch
remains read-only. This increment is not a production-readiness declaration.

## Behavior and compatibility

- Scoped Stage 1 records acquisition membership in the staging transaction for
  the six registry workers, the Google Maps PostgreSQL writer and OSM writer.
  Membership is not an immutable raw-observation snapshot.
- Registry subprocess output is bounded and cancellation is observed. Scoped
  Google Maps tile checkpoints use run identity and durable flush ordering.
  OSM uses isolated progress filenames; multi-host resume still needs validation.
- Stage 2 selects from actual run membership, persists unverified SearXNG
  discovery hits and query completion evidence, and does not treat search hits
  as verified official websites.
- Stage 3 bounds row and pair counts, partitions candidates by country,
  validates tax-ID format and records Splink candidate evidence transactionally.
  No canonical merge or promotion is performed by this scoped qualification mode.
  Dense blocks are rejected rather than silently truncated.
- The optional scoped mode stops before Stage 4–7. Legacy workflow compatibility
  paths remain, including versioned identity safety gates. Existing historical
  workflow replay must be qualified before deploying updated workers.
- The Admin Portal exposes the explicit scope and displays partial/blocked
  outcomes. Both portals retain the common API transport and configuration.

## Qualification evidence

- Final focused Python suite: 129 passed (18.05 s) before push.
- Isolated PostgreSQL 16.2: migration 042 applied twice against a staging
  schema fixture; four integration tests passed (3.40 s), covering scoped
  acquisition writer transactions, candidate isolation, identity/discovery
  checkpoints, and separate Google Maps checkpoint ownership.
- 10,000 synthetic rows normalized in 0.054 s; bounded Splink run evaluated
  a 15,000-pair upper bound, returned 5,000 candidates in 2.067 s, using a
  configured 512 MB DuckDB connection limit and two threads. These are a
  synthetic qualification workload, not production throughput or model accuracy.
- A deliberately dense 50,000-row group was blocked (estimated 1,249,975,000
  pairs, 0.495 s for preparation and rejection).
- Both portals passed TypeScript checks, and the previous execution compiled
  their production builds and generated 11/11 and 15/15 static routes,
  respectively. Browser binaries were unavailable for real browser E2E.
- Five Temporal workflow definitions loaded in the SDK sandbox. A complete
  live Temporal replay/run and production topology are not qualified here.
- Full fresh migration bootstrap was blocked by the disposable PostgreSQL
  distribution lacking uuid-ossp. Migration 042 verification used staging DDL
  from the repository, not a complete migrated application database.

## Deployment gates and rollback

Migrations 040–042 remain unapplied to the user's application database. Reconcile
migration 039 and the actual ledger; restore a verified backup into a disposable
database and apply/qualify the authoritative migrations there first. Confirm
grants/RLS, tenant authorization, full pipeline integration, raw observation
lineage, source access, global identity resolution and reversible merges, and
complete browser/workflow/load testing. No destructive migration or production
cutover is authorized by this increment. Roll back code only after reviewing
worker history compatibility; preserve additive database tables and evidence.

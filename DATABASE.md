# Database and Data Architecture

## Current Documented Database

The DataExtraction architecture assessment documents PostgreSQL 16 with PostGIS as the primary relational database.

The assessment references a pool configuration and 23 SQL migrations.

The migration directories are:

```text
data/migrations/onprem-postgres/     # preferred by migration_manager.py
packages/infrastructure/migrations/  # legacy fallback (23 SQL migrations)
```

## Source of Truth

The authoritative schema is the ordered migration history plus current bootstrap/migration tooling.

Do not rely on this Markdown file as a substitute for migration SQL.

## Documented Schema Areas

Available project evidence references schema/data concerns including:

- raw ingestion,
- staging,
- knowledge graph/entity resolution,
- master/golden records,
- discovery,
- chat/review,
- operations,
- search projections,
- geospatial/place data,
- website intelligence,
- secret/planner metadata.

Exact table names and constraints must be verified in migration files.

## Important Infrastructure Paths

```text
packages/infrastructure/db_connector.py
packages/infrastructure/migration_manager.py
data/migrations/onprem-postgres/
packages/infrastructure/migrations/
packages/infrastructure/storage_lakehouse.py
```

## Identity / Data Quality

The documented pipeline includes:

- normalization,
- probabilistic record linkage,
- graph-based identity resolution,
- quality scoring,
- master/golden record promotion,
- provenance.

Relevant documented paths include modules under:

```text
packages/domain/
packages/pipeline/
```

## Lakehouse / Object Storage

The documented current implementation references:

- Parquet storage,
- MinIO and/or S3,
- observation storage,
- outbox/publishing integration.

The actual environment decides which backend is active.

## Search Synchronization

The current documented repository includes:

```text
packages/infrastructure/opensearch_cdc_sync.py
```

Do not document PostgreSQL-native search as implemented unless that migration/refactor exists in source.

## Migration Rules

Every schema change must:

1. use the repository migration mechanism,
2. be forward-safe,
3. document rollback/mitigation,
4. consider lock duration,
5. consider existing rows,
6. include required indexes,
7. include tests where practical.

## High-Risk Changes

Require extra review for:

- destructive column drops,
- primary-key changes,
- identifier changes,
- tenant-boundary changes,
- search projection changes,
- master/golden record schema changes,
- bulk backfills,
- partition changes.

## Data Flow

High-level documented flow:

```text
Source collection
  ↓
Raw/staging persistence
  ↓
Normalization/enrichment
  ↓
Identity resolution
  ↓
Quality/governance
  ↓
Master/golden record
  ↓
Search / delivery / export
```

## Documentation Update Rule

When adding a migration, update this file only if the logical data architecture changes.

## Migration integrity preflight

The migration manager checks the complete applied history before executing pending SQL. Duplicate versions, missing applied migration files, missing migration directories and checksum drift fail closed. Restore original migration files rather than editing the ledger or rewriting applied SQL; introduce changes through a new migration. This check does not replace database-level migration concurrency controls or recovery testing.

## V2 relational publication slice (migration 025)

The existing V2 repository writes the required `last_observed_at` field and fences the canonical update on strictly increasing source-observation time. Exact replay and equal-time conflicts do not overwrite trusted state. A rejected stored observation cannot be promoted merely by replay under a different validation policy. Explicit reprocessing, durable conflict resolution and the target DuckLake publication adapter remain pending. Search remains tenant-scoped, and LIKE metacharacters are escaped as literal input. The PostgreSQL integration tests require a fresh disposable database via `V2_TEST_POSTGRES_DSN`.

## OSM checkpoint compatibility (026)

Migration 026 adds checkpoint columns missing from the original migration 006 tables after their relocation into staging_dataextraction. Existing collection timestamps remain NULL when unknown. Apply through the migration process before starting OSM workers. The disposable test bootstrap now explicitly applies migrations 024–026 and fails on their errors; older bootstrap steps still require reconciliation.

## Migration runner concurrency

The central runner takes a nonblocking PostgreSQL session advisory lock before reading the migration ledger and releases it after success or failure. Run migrations using a direct PostgreSQL connection (not a transaction-mode PgBouncer endpoint). A failed unlock closes the session before pool release. Legacy standalone runners do not yet participate in this lock; do not run them concurrently. Historical transaction boundaries and the complete bootstrap chain still require qualification.

## Target PostgreSQL connection foundation

`packages/infrastructure/src/dataextraction_infrastructure/database/` provides a bounded process-local connection pool, transaction context and explicit-commit unit of work for target services. Configuration controls minimum and maximum pool size, connection and acquisition timeouts, statement and lock timeouts, and application name. A borrower returns a clean session; exhausted pools time out, and a pool with active borrowers refuses to close. Failed unit-of-work setup releases its connection.

This foundation has unit coverage and a local read-only PostgreSQL transaction smoke check. Target services have not yet been migrated to these interfaces. Production TLS/CA configuration, least-privilege roles, full migration compatibility and workload-specific connection budgets remain P0 acceptance work.

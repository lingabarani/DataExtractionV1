# Live Database Migration Plan — Migrations 027, 028, and 029

- **Target:** Live PostgreSQL database (`:5432`) — **NOT YET APPLIED (requires explicit owner approval)**
- **Isolated Verification:** All three migrations verified idempotently (applied twice each) on Docker PostgreSQL 16 (`dataextraction-local-postgres-1`, `:5434`).
- **Priority:** **Migration `027` is URGENT** — `kg_observation.observation_metadata` partitions expire on **`2027-01-01`** with no `DEFAULT` partition.

## 1. Pre-Flight Requirements
1. **Verified Backup & Restore Drill:**
   - Existing pre-reconcile dump: `dataextraction_pre_reconcile.dump` (`pg_dump` custom format, `TOC_LINES=2199`).
   - Take a fresh `pg_dump -Fc` snapshot immediately before applying to `:5432`.
   - Verify restore with `pg_restore -l` on the fresh dump before running any DDL.
2. **PostgreSQL Version Compatibility:**
   - All migrations use standard PostgreSQL DDL (`gen_random_uuid()`, `DO $$ ... $$`, `CREATE TABLE IF NOT EXISTS`, `CREATE UNIQUE INDEX IF NOT EXISTS`).
   - Compatible with PostgreSQL 14, 15, 16, and 18 without PostGIS required.
3. **Migration Ledger Reconciliation:**
   - Verify current rows in `schema_migrations` (or equivalent ledger) against actual schemas (`kg_observation`, `raw_dataextraction`, `raw`, `staging_dataextraction`).
   - Confirm whether `scraper_payloads` resides in `raw_dataextraction` or legacy `raw`; migration `027` handles both safely via `pg_class.relkind = 'p'`.

## 2. Execution Order (Additive & Idempotent)
1. `packages/infrastructure/migrations/027_partition_lifecycle_2027.sql` (2027–2028 quarterly + `DEFAULT` partitions for `observation_metadata` and `scraper_payloads`).
2. `packages/infrastructure/migrations/028_gmaps_p0_reliability.sql` (`gmaps_search_pages`, `gmaps_run_budgets`, `gmaps_business_reservations`, `gmaps_csv_export_ledger` in `raw_dataextraction`).
3. `packages/infrastructure/migrations/029_stage1_idempotency_constraints.sql` (`tenant_id`, `content_hash`, `artifact_ref`, `source_policy_version` on `staging_companies` + duplicate-safe unique indexes).

## 3. Post-Migration Validation Queries
- Confirm `2027_q1`..`2028_q4` and `*_default` child partitions exist via `pg_inherits`.
- Confirm zero `no partition of relation found` errors during synthetic rollback-only `BEGIN; INSERT ...; ROLLBACK;` check for `2027-01-01` and `2031-05-01`.
- Register `monthly-kg-partition-maintenance` from `config/schedules.yaml` (`Agent6SearchSyncWorkflow`, `search-persistence-queue`, `0 1 1 * *`, `run_partitions=true, run_search_sync=false`).
- Check `NOTICE` output of migration `029`: if pre-existing duplicates caused unique index skip, run a read-only duplicate report before deduplicating.

## 4. Rollback & Recovery
- All three migrations are **additive only** — no tables, columns, or rows are dropped.
- If a rollback is needed:
  - Revert application code via `git revert` (the new columns have safe defaults/nullability and new tables are isolated).
  - If DDL rollback is strictly required, drop only empty newly created tables (`028`) or detach empty newly created partitions (`027`).
  - For catastrophic recovery, restore the fresh pre-migration `pg_dump -Fc` snapshot into a clean database and swap connection targets.

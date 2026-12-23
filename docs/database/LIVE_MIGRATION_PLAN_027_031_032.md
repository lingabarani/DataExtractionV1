# Live PostgreSQL Migration & Rollback Plan — Migrations 027, 031, and 032

**Target:** Live PostgreSQL instance (`127.0.0.1:5432`, database `dataextraction`)
**Status:** Verified on isolated Docker PostgreSQL 16 (`:5434`); **DO NOT APPLY to `:5432` without explicit operator approval.**

## 1. Scope & Urgency
1. **`027_partition_lifecycle_2027.sql` (URGENT before 2027-01-01):** Pre-allocates quarterly partitions (`2027_q1`–`2028_q4`) and `DEFAULT` safety partitions for `kg_observation.observation_metadata`, `raw_dataextraction.scraper_payloads`, and `raw.scraper_payloads`.
2. **`031_bulk_ingestion_checkpoints.sql`:** Creates `raw_dataextraction.bulk_download_checkpoints` and `ix_bulk_download_chk_source_status`.
3. **`032_mcp_registry_and_telemetry.sql`:** Creates `raw_dataextraction.mcp_servers`, `raw_dataextraction.mcp_invocation_audit`, and `ix_mcp_audit_server_created`.

## 2. Pre-Flight Backup & Checksum Verification
1. Capture a verified logical backup before any DDL:
   ```powershell
   pg_dump -h 127.0.0.1 -p 5432 -U <PG_USER> -Fc -f backup_pre_027_031_032.dump dataextraction
   ```
2. Record SHA-256 checksums of the 3 migration files:
   ```powershell
   Get-FileHash packages\infrastructure\migrations\027_partition_lifecycle_2027.sql, packages\infrastructure\migrations\031_bulk_ingestion_checkpoints.sql, packages\infrastructure\migrations\032_mcp_registry_and_telemetry.sql -Algorithm SHA256
   ```
3. Verify existing partitions and check for active long-running locks on `observation_metadata` / `scraper_payloads`:
   ```sql
   SELECT pid, state, wait_event_type, left(query, 80) FROM pg_stat_activity WHERE state <> 'idle';
   ```

## 3. Execution Sequence
Run inside a maintenance window with `SET lock_timeout = '5s';`:
1. `psql -v ON_ERROR_STOP=1 -f packages/infrastructure/migrations/027_partition_lifecycle_2027.sql`
2. `psql -v ON_ERROR_STOP=1 -f packages/infrastructure/migrations/031_bulk_ingestion_checkpoints.sql`
3. `psql -v ON_ERROR_STOP=1 -f packages/infrastructure/migrations/032_mcp_registry_and_telemetry.sql`

## 4. Post-Migration Validation
```sql
SELECT c.relname FROM pg_inherits i
JOIN pg_class c ON i.inhrelid = c.oid
JOIN pg_class p ON i.inhparent = p.oid
JOIN pg_namespace n ON p.relnamespace = n.oid
WHERE n.nspname = 'kg_observation' AND p.relname = 'observation_metadata'
ORDER BY c.relname;

SELECT to_regclass('raw_dataextraction.bulk_download_checkpoints'),
       to_regclass('raw_dataextraction.mcp_servers'),
       to_regclass('raw_dataextraction.mcp_invocation_audit');
```

## 5. Rollback Procedure
- **Migrations 031 & 032 (zero impact on existing tables):**
  ```sql
  DROP TABLE IF EXISTS raw_dataextraction.mcp_invocation_audit;
  DROP TABLE IF EXISTS raw_dataextraction.mcp_servers;
  DROP TABLE IF EXISTS raw_dataextraction.bulk_download_checkpoints;
  ```
- **Migration 027 (only if no 2027+ rows were inserted):**
  `DETACH PARTITION` (preferred over `DROP` to avoid blocking) for `*_2027_q*`, `*_2028_q*`, and `*_default`, or full `pg_restore` from `backup_pre_027_031_032.dump`.

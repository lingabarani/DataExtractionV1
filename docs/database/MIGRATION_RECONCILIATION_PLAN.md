# Database Migration Reconciliation Plan

**Status:** Proposal — **NO destructive or ledger-modifying statements have been executed.**
**Branch:** `feature/data`
**Authoritative Migrations Directory:** `packages/infrastructure/migrations/` (27 SQL files `001`–`027` + legacy `apply_0xx_migration.py` helpers; 36 git-tracked files total).
**Authoritative Migration Runner:** `packages/infrastructure/migration_manager.py` (uses PostgreSQL session advisory lock and SHA-256 preflight).
**Deprecated Runner:** `scripts/db/apply_kg_migration.py` (writes to `ops_dataextraction.schema_migrations`; marked deprecated).
**Uncontrolled Directory:** `data/migrations/onprem-postgres/` has **0 git-tracked files** (`.gitignore` ignores `data/`).

---

## 1. Verified Live Database Baseline (`127.0.0.1:5432/dataextraction`)

Observed directly via read-only inspection (PostgreSQL catalog queries):

- **Server version:** `PostgreSQL 18.6 on x86_64-windows`
  - **Version skew risk:** `infra/docker-compose.yml` pins `postgis/postgis:16-3.4`; CI has historically used `postgis/postgis:15-3.4`. Standardize the target major version across local, Compose, and CI before final production qualification.
- **Database name:** `dataextraction` (`enterprise_v2` does **not** exist on `:5432`).
- **Schema inventory (22 schemas total):**
  - **13 schemas with base tables:** `chat_dataextraction` (5), `discovery_dataextraction` (6), `identity_resolution` (4), `kg_audit` (2), `kg_graph` (9), `kg_lineage` (1), `kg_observation` (10), `master_dataextraction` (53), `ops_dataextraction` (4), `public` (10), `raw_dataextraction` (4), `search_dataextraction` (3), `staging_dataextraction` (29).
  - **7 schemas holding compatibility views:** `kg_core` (45), `kg_resolution` (4), `kg_search` (3), `public` (4), `raw` (3), `staging` (10), `staging_dataextraction` (1).
  - Remaining 2 schemas are empty/system-adjacent schemas present on the instance.
- **Approximate row counts (`pg_class.reltuples`):**
  - `staging_dataextraction.staging_companies`: ~303,977
  - `master_dataextraction.organizations`: ~286,414
  - `persons` (master/domain): ~64,164
  - `discovery_dataextraction.organizations`: ~2,212

---

## 2. Root Cause of Migration-Ledger Discrepancy

The database has **two competing migration ledgers**, explaining the apparent mismatch between 22 live schemas and 5 rows in `public.schema_migrations`:

| Ledger Table | Writer | Rows Recorded | Checksum Comparison vs Disk (`packages/infrastructure/migrations/`) |
|---|---|---|---|
| `public.schema_migrations` | `packages/infrastructure/migration_manager.py` | 5 (`001`–`005`, applied `2026-11-02`) | `001`–`004`: exact SHA-256 match. **`005_audit_logs_and_compliance.sql`: `CONTENT_CHANGED`** (`db=8f1aacab3a`, `disk=dd12d6f6bf`). |
| `ops_dataextraction.schema_migrations` | `scripts/db/apply_kg_migration.py` | 21 (`001`–`021`, backfilled `2026-11-22 14:12:43`, `execution_time_ms=0`) | `005`: matches disk. **8 drifts (`006`, `007`, `015`, `016`, `017`, `018`, `019`, `020`) are strictly `LF` vs `CRLF` line-ending differences** — no SQL tampering detected. |
| Missing from **both** ledgers | — | `022`–`027` | Must be verified object-by-object against the live schema before recording or applying. |

> **Security Finding in Applied Migration `007`:**
> `packages/infrastructure/migrations/007_schema_layer_standardization.sql` (lines 32–36) executes:
> `GRANT USAGE, CREATE ON SCHEMA {raw,staging,identity_resolution,master,search}_dataextraction TO PUBLIC;`
> Do **not** edit `007`. Remediate via a new forward-safe migration (e.g. `028_revoke_public_schema_create.sql`) after confirming application DB roles hold explicit grants.

---

## 3. Prerequisites & Backup Procedure (Execute Before Any Change)

> `pg_dump` is not currently on `PATH` on this Windows workstation; locate the PostgreSQL 18 `bin/` directory (e.g. `C:\Program Files\PostgreSQL\18\bin\pg_dump.exe`) before executing.

```powershell
# 1. Full custom-format backup (schema + data + ACLs + sequences)
& "C:\Program Files\PostgreSQL\18\bin\pg_dump.exe" `
  -h 127.0.0.1 -p 5432 -U dex_user -d dataextraction `
  -Fc -f "backups\dataextraction_pre_reconcile_$(Get-Date -Format 'yyyyMMdd_HHmmss').dump"

# 2. Schema-only snapshot for fast diffing
& "C:\Program Files\PostgreSQL\18\bin\pg_dump.exe" `
  -h 127.0.0.1 -p 5432 -U dex_user -d dataextraction `
  --schema-only -f "backups\dataextraction_schema_pre_reconcile.sql"

# 3. Verify backup readability (non-destructive TOC check)
& "C:\Program Files\PostgreSQL\18\bin\pg_restore.exe" -l "backups\dataextraction_pre_reconcile_*.dump" | Select-Object -First 40
```

Stop all Temporal workers and API writers before taking the final pre-reconciliation backup.

---

## 4. Read-Only Pre-Reconciliation Validation Queries

Run these queries before approving any reconciliation transaction:

```sql
-- 4.1 Compare both ledgers side by side
SELECT
    COALESCE(p.version, o.version) AS version,
    p.checksum AS public_checksum,
    o.checksum AS ops_checksum,
    p.applied_at AS public_applied_at,
    o.applied_at AS ops_applied_at
FROM public.schema_migrations p
FULL OUTER JOIN ops_dataextraction.schema_migrations o
  ON p.version = o.version
ORDER BY 1;

-- 4.2 Inspect 005 difference scope (audit_logs objects)
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_name ILIKE '%audit%'
ORDER BY 1, 2;

-- 4.3 Verify which objects from 022–027 already exist in live DB
SELECT table_schema, table_name, table_type
FROM information_schema.tables
WHERE table_name IN (
    'place_reviews', 'recent_updates',         -- check 022 exact names before running
    'company_observations', 'search_documents', -- check 024/025 exact names
    'gmaps_stage1_runs'                         -- check 027 exact names
)
ORDER BY 1, 2;

-- 4.4 Confirm current non-PUBLIC grants before planning migration 028
SELECT nspname, nspacl
FROM pg_namespace
WHERE nspname IN (
    'raw_dataextraction',
    'staging_dataextraction',
    'identity_resolution',
    'master_dataextraction',
    'search_dataextraction'
)
ORDER BY 1;
```

---

## 5. Safe Reconciliation Procedure (Requires Owner Approval)

Execute only **after** backup verification and staging rehearsal on a restored copy of the dump:

1. **Rehearsal on disposable database:** Restore the `pg_dump` file into a disposable database (e.g. `dataextraction_reconcile_dryrun`) and run every step below there first.
2. **Investigate `005` content drift (`db=8f1aacab3a` vs `disk=dd12d6f6bf`):**
   - Check git history for `005_audit_logs_and_compliance.sql` to identify the exact commit between `2026-11-02` and `2026-11-22`.
   - Record the verified difference in a reconciliation note; do **not** blindly overwrite `public.schema_migrations`.
3. **Normalize line endings policy:** Add `.gitattributes` rule `packages/infrastructure/migrations/*.sql text eol=lf` so future SHA-256 checks never drift between Windows CRLF and Linux LF. (Do **not** alter historical files until checksums are normalized inside `migration_manager.py` via CRLF-stripped comparison.)
4. **Transaction-wrapped ledger unification (into `public.schema_migrations`):**
   - Take a snapshot copy table `ops_dataextraction.schema_migrations_archive` inside the transaction.
   - Only for versions `006`–`021` whose live DDL objects are verified present, insert baseline entries into `public.schema_migrations` recording `ops_dataextraction`'s verified disk SHA-256 (normalized LF) and a note marking them reconciled from `ops_dataextraction.schema_migrations`.
   - Keep `ops_dataextraction.schema_migrations` read-only (or rename to `_deprecated_schema_migrations`) — never drop it during the first release window.
5. **Handle `022`–`027` individually:**
   - For each migration whose objects are **already** present, baseline it with evidence.
   - For each migration whose objects are **missing** (expected: `024`–`027` depending on live checks), run it forward via `packages/infrastructure/migration_manager.py` using a direct connection (not PgBouncer transaction mode).
6. **Follow-up security migration `028_revoke_public_schema_create.sql` (new file):**
   - Grant explicit `USAGE, CREATE` / `USAGE` only to least-privilege application roles.
   - Execute `REVOKE CREATE ON SCHEMA raw_dataextraction, staging_dataextraction, identity_resolution, master_dataextraction, search_dataextraction FROM PUBLIC;`.

---

## 6. Rollback Plan

- **If dry-run on disposable DB fails:** Drop only the disposable DB; production/dev `:5432/dataextraction` is untouched.
- **If ledger unification transaction fails:** PostgreSQL rolls back automatically (`BEGIN; ... COMMIT;`).
- **If post-commit application regression occurs:**
  1. Stop API and Temporal workers.
  2. Restore `public.schema_migrations` from `ops_dataextraction.schema_migrations_archive` (or restore full DB via `pg_restore --clean --if-exists` from the pre-reconciliation `.dump`).
  3. Re-verify `001`–`005` rows and application health checks (`/health/ready`).
- **If migration `028` blocks a legacy role:** Re-grant explicit privilege to that **named role** (never revert to `TO PUBLIC`).

---

## 7. Open Sign-Off Decisions

1. Owner approval of target PostgreSQL major version (`16` vs `18` vs `15` CI).
2. Inspection of git diff for `005_audit_logs_and_compliance.sql` before updating `public.schema_migrations`.
3. Confirmation of which objects from `022`–`027` already exist on `:5432/dataextraction` (note: `027_gmaps_stage1.sql` is uncommitted developer WIP — coordinate before baselining).
4. Approval of `dataextraction` application role names before authoring `028_revoke_public_schema_create.sql`.

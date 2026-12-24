-- =============================================================================
-- Migration 029: Stage 1 Idempotency & Provenance Constraints
-- =============================================================================
-- Gap ID: S1-08
-- Adds missing tenant/provenance columns and idempotency unique indexes for
-- Stage 1 tables WITHOUT deleting or mutating existing rows.
-- Every DDL step is guarded so it runs cleanly on fresh or legacy schemas and
-- skips unique index creation with a NOTICE if pre-existing duplicates exist.
-- =============================================================================

DO $$
BEGIN
    IF to_regclass('staging_dataextraction.staging_companies') IS NOT NULL THEN
        ALTER TABLE staging_dataextraction.staging_companies
            ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(128) NOT NULL DEFAULT 'default',
            ADD COLUMN IF NOT EXISTS external_id VARCHAR(255),
            ADD COLUMN IF NOT EXISTS content_hash CHAR(64),
            ADD COLUMN IF NOT EXISTS artifact_ref VARCHAR(1024),
            ADD COLUMN IF NOT EXISTS source_policy_version VARCHAR(64);

        IF NOT EXISTS (
            SELECT 1 FROM staging_dataextraction.staging_companies
            WHERE source IS NOT NULL AND external_id IS NOT NULL
            GROUP BY source, external_id
            HAVING COUNT(*) > 1
        ) THEN
            CREATE UNIQUE INDEX IF NOT EXISTS uq_staging_companies_source_external_id
                ON staging_dataextraction.staging_companies (source, external_id)
                WHERE source IS NOT NULL AND external_id IS NOT NULL;
        ELSE
            RAISE NOTICE 'Skipping uq_staging_companies_source_external_id: pre-existing duplicates detected';
        END IF;
    END IF;

    IF to_regclass('kg_observation.observation_metadata') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1 FROM kg_observation.observation_metadata
            GROUP BY source_name, source_record_id, payload_hash_sha256, ingested_at
            HAVING COUNT(*) > 1
        ) THEN
            CREATE UNIQUE INDEX IF NOT EXISTS uq_obs_meta_source_record_hash
                ON kg_observation.observation_metadata (source_name, source_record_id, payload_hash_sha256, ingested_at);
        ELSE
            RAISE NOTICE 'Skipping uq_obs_meta_source_record_hash: pre-existing duplicates detected';
        END IF;
    END IF;
END $$;

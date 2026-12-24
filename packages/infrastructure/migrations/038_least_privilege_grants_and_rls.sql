-- =============================================================================
-- Migration 038: Least-Privilege Role Grants & Tenant Isolation RLS
-- =============================================================================
-- Forward-only, idempotent. Safe on PostgreSQL 16/18.
-- Grants scoped privileges when functional roles exist, and enables tenant-aware
-- Row-Level Security on search_dataextraction.company_search_projection.
-- =============================================================================

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dex_raw_writer') THEN
        IF to_regnamespace('raw_dataextraction') IS NOT NULL THEN
            GRANT USAGE ON SCHEMA raw_dataextraction TO dex_raw_writer;
            GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA raw_dataextraction TO dex_raw_writer;
        END IF;
        IF to_regnamespace('kg_observation') IS NOT NULL THEN
            GRANT USAGE ON SCHEMA kg_observation TO dex_raw_writer;
            GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA kg_observation TO dex_raw_writer;
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dex_staging_worker') AND to_regnamespace('staging_dataextraction') IS NOT NULL THEN
        GRANT USAGE ON SCHEMA staging_dataextraction TO dex_staging_worker;
        GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA staging_dataextraction TO dex_staging_worker;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dex_master_publisher') THEN
        IF to_regnamespace('master_dataextraction') IS NOT NULL THEN
            GRANT USAGE ON SCHEMA master_dataextraction TO dex_master_publisher;
            GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA master_dataextraction TO dex_master_publisher;
        END IF;
        IF to_regnamespace('search_dataextraction') IS NOT NULL THEN
            GRANT USAGE ON SCHEMA search_dataextraction TO dex_master_publisher;
            GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA search_dataextraction TO dex_master_publisher;
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dex_search_reader') AND to_regnamespace('search_dataextraction') IS NOT NULL THEN
        GRANT USAGE ON SCHEMA search_dataextraction TO dex_search_reader;
        GRANT SELECT ON search_dataextraction.company_search_projection TO dex_search_reader;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dex_auditor') THEN
        GRANT USAGE ON SCHEMA raw_dataextraction, staging_dataextraction, master_dataextraction, public TO dex_auditor;
        IF to_regclass('public.schema_migrations') IS NOT NULL THEN
            GRANT SELECT ON public.schema_migrations TO dex_auditor;
        END IF;
        IF to_regclass('raw_dataextraction.raw_lineage_audit') IS NOT NULL THEN
            GRANT SELECT ON raw_dataextraction.raw_lineage_audit TO dex_auditor;
        END IF;
        IF to_regclass('staging_dataextraction.quarantined_records') IS NOT NULL THEN
            GRANT SELECT ON staging_dataextraction.quarantined_records TO dex_auditor;
        END IF;
        IF to_regclass('master_dataextraction.entity_merge_history') IS NOT NULL THEN
            GRANT SELECT ON master_dataextraction.entity_merge_history TO dex_auditor;
        END IF;
    END IF;
END $$;

ALTER TABLE search_dataextraction.company_search_projection ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'search_dataextraction'
          AND tablename = 'company_search_projection'
          AND policyname = 'tenant_isolation_policy'
    ) THEN
        CREATE POLICY tenant_isolation_policy ON search_dataextraction.company_search_projection
            USING (
                tenant_id = COALESCE(NULLIF(current_setting('app.tenant_id', true), ''), 'default')
                OR current_user IN ('postgres', 'dex_user', 'dex_master_publisher')
            );
    END IF;
END $$;

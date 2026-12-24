-- =============================================================================
-- Migration 037: PostgreSQL FTS + pg_trgm Search Projections & Least-Privilege RBAC
-- =============================================================================
-- Forward-only, idempotent. Safe on PostgreSQL 16+.
-- Replaces OpenSearch dependency with PostgreSQL FTS + pg_trgm + GIN.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE SCHEMA IF NOT EXISTS search_dataextraction;

CREATE TABLE IF NOT EXISTS search_dataextraction.company_search_projection (
    tenant_id           VARCHAR(128) NOT NULL DEFAULT 'default',
    canonical_entity_id VARCHAR(128) NOT NULL,
    name                TEXT NOT NULL,
    aliases             TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    country_code        VARCHAR(8) NOT NULL,
    state_code          VARCHAR(32),
    city                TEXT,
    domain              VARCHAR(255),
    canonical_categories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    official_codes      TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    overall_quality     DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    publication_version VARCHAR(64) NOT NULL,
    search_vector       TSVECTOR GENERATED ALWAYS AS (
        to_tsvector(
            'simple',
            COALESCE(name, '') || ' ' ||
            COALESCE(domain, '') || ' ' ||
            COALESCE(city, '') || ' ' ||
            COALESCE(state_code, '')
        )
    ) STORED,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, canonical_entity_id)
);

ALTER TABLE search_dataextraction.company_search_projection
    ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(128) NOT NULL DEFAULT 'default',
    ADD COLUMN IF NOT EXISTS canonical_entity_id VARCHAR(128),
    ADD COLUMN IF NOT EXISTS name TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS aliases TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    ADD COLUMN IF NOT EXISTS country_code VARCHAR(8) NOT NULL DEFAULT 'US',
    ADD COLUMN IF NOT EXISTS state_code VARCHAR(32),
    ADD COLUMN IF NOT EXISTS city TEXT,
    ADD COLUMN IF NOT EXISTS domain VARCHAR(255),
    ADD COLUMN IF NOT EXISTS canonical_categories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    ADD COLUMN IF NOT EXISTS official_codes TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    ADD COLUMN IF NOT EXISTS overall_quality DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    ADD COLUMN IF NOT EXISTS publication_version VARCHAR(64) NOT NULL DEFAULT 'v0',
    ADD COLUMN IF NOT EXISTS search_vector TSVECTOR GENERATED ALWAYS AS (
        to_tsvector(
            'simple',
            COALESCE(name, '') || ' ' ||
            COALESCE(domain, '') || ' ' ||
            COALESCE(city, '') || ' ' ||
            COALESCE(state_code, '')
        )
    ) STORED;

CREATE INDEX IF NOT EXISTS ix_csp_fts_gin
    ON search_dataextraction.company_search_projection USING GIN (search_vector);

CREATE INDEX IF NOT EXISTS ix_csp_name_trgm
    ON search_dataextraction.company_search_projection USING GIN (name gin_trgm_ops);

CREATE INDEX IF NOT EXISTS ix_csp_categories_gin
    ON search_dataextraction.company_search_projection USING GIN (canonical_categories);

-- Non-destructive least-privilege database roles (NOLOGIN functional roles)
DO $$
DECLARE
    r TEXT;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = current_user AND (rolsuper OR rolcreaterole)
    ) THEN
        RAISE NOTICE 'Skipping CREATE ROLE on %: current_user lacks CREATEROLE', current_user;
        RETURN;
    END IF;
    FOREACH r IN ARRAY ARRAY[
        'dex_raw_writer',
        'dex_staging_worker',
        'dex_master_publisher',
        'dex_search_reader',
        'dex_auditor'
    ]
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', r);
        END IF;
    END LOOP;
END $$;

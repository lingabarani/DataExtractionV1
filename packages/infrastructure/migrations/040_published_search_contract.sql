-- Reserved 039 for the reported local Google Maps compatibility migration.
-- Additive only. Existing rows are not silently recertified or assigned to tenants.
ALTER TABLE search_dataextraction.company_search_projection
    ADD COLUMN IF NOT EXISTS normalized_name TEXT,
    ADD COLUMN IF NOT EXISTS ein TEXT,
    ADD COLUMN IF NOT EXISTS industry TEXT,
    ADD COLUMN IF NOT EXISTS intent_score NUMERIC(5,4),
    ADD COLUMN IF NOT EXISTS intent_strength VARCHAR(20),
    ADD COLUMN IF NOT EXISTS intent_topics TEXT[],
    ADD COLUMN IF NOT EXISTS tech_categories TEXT[],
    ADD COLUMN IF NOT EXISTS primary_crm VARCHAR(100),
    ADD COLUMN IF NOT EXISTS primary_cloud VARCHAR(100),
    ADD COLUMN IF NOT EXISTS recent_hiring_velocity INTEGER,
    ADD COLUMN IF NOT EXISTS company_scoops JSONB,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE UNIQUE INDEX IF NOT EXISTS uq_csp_tenant_canonical
    ON search_dataextraction.company_search_projection (tenant_id, canonical_entity_id);
CREATE INDEX IF NOT EXISTS ix_csp_tenant_ein
    ON search_dataextraction.company_search_projection (tenant_id, ein)
    WHERE ein IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_csp_domain_trgm
    ON search_dataextraction.company_search_projection USING GIN (domain gin_trgm_ops);

-- Minimum permission for the publication-status fence. Migration 038 owns the
-- other role and schema grants; no master business records are granted here.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dex_search_reader') THEN
        GRANT USAGE ON SCHEMA master_dataextraction TO dex_search_reader;
        GRANT SELECT (publication_version, status)
            ON master_dataextraction.publication_versions TO dex_search_reader;
    END IF;
END $$;

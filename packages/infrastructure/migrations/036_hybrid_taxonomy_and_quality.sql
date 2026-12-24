-- =============================================================================
-- Migration 036: Hybrid Country-Aware Taxonomy & Quality Gates
-- =============================================================================
-- Forward-only, idempotent. Safe on PostgreSQL 16+.
-- Supports:
--   - Country-specific standards (NAICS_US, SCIAN_MX, NAICS_CA, NIC_IN, NACE_EU, ISIC)
--   - Versioned official codes & canonical hierarchical categories
--   - Many-to-many cross-taxonomy mappings (exact/broader/narrower/partial)
--   - Business classification associations & evidence
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS master_dataextraction;

CREATE TABLE IF NOT EXISTS master_dataextraction.taxonomy_standards (
    standard_code       VARCHAR(32) PRIMARY KEY,
    display_name        VARCHAR(128) NOT NULL,
    country_code        VARCHAR(8),
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO master_dataextraction.taxonomy_standards (standard_code, display_name, country_code, is_active)
VALUES
    ('NAICS_US', 'North American Industry Classification System (US)', 'US', TRUE),
    ('SCIAN_MX', 'Sistema de Clasificación Industrial de América del Norte (MX)', 'MX', TRUE),
    ('NAICS_CA', 'North American Industry Classification System (CA)', 'CA', FALSE),
    ('NIC_IN', 'National Industrial Classification (India)', 'IN', FALSE),
    ('NACE_EU', 'Nomenclature of Economic Activities (EU)', 'EU', FALSE),
    ('ISIC', 'International Standard Industrial Classification', NULL, TRUE)
ON CONFLICT (standard_code) DO NOTHING;

CREATE TABLE IF NOT EXISTS master_dataextraction.taxonomy_versions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    standard_code       VARCHAR(32) NOT NULL REFERENCES master_dataextraction.taxonomy_standards(standard_code),
    version_label       VARCHAR(32) NOT NULL,
    effective_from      DATE,
    source_reference    TEXT,
    is_current          BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_tax_std_ver UNIQUE (standard_code, version_label)
);

CREATE TABLE IF NOT EXISTS master_dataextraction.taxonomy_official_codes (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id          UUID NOT NULL REFERENCES master_dataextraction.taxonomy_versions(id) ON DELETE CASCADE,
    standard_code       VARCHAR(32) NOT NULL,
    code                VARCHAR(32) NOT NULL,
    title_en            TEXT NOT NULL,
    title_es            TEXT,
    hierarchy_level     INTEGER NOT NULL DEFAULT 1,
    parent_code         VARCHAR(32),
    is_deprecated       BOOLEAN NOT NULL DEFAULT FALSE,
    replaced_by_code    VARCHAR(32),
    CONSTRAINT uq_official_code_ver UNIQUE (version_id, code)
);

CREATE TABLE IF NOT EXISTS master_dataextraction.canonical_business_categories (
    category_id         VARCHAR(64) PRIMARY KEY,
    parent_category_id  VARCHAR(64) REFERENCES master_dataextraction.canonical_business_categories(category_id),
    name_en             VARCHAR(255) NOT NULL,
    name_es             VARCHAR(255),
    synonyms_json       JSONB NOT NULL DEFAULT '[]'::jsonb,
    version_tag         VARCHAR(32) NOT NULL DEFAULT '1.0.0',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS master_dataextraction.cross_taxonomy_mappings (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    canonical_category_id VARCHAR(64) NOT NULL REFERENCES master_dataextraction.canonical_business_categories(category_id),
    standard_code       VARCHAR(32) NOT NULL,
    official_code       VARCHAR(32) NOT NULL,
    version_label       VARCHAR(32) NOT NULL,
    mapping_type        VARCHAR(24) NOT NULL CHECK (mapping_type IN ('exact', 'broader', 'narrower', 'partial')),
    confidence          DOUBLE PRECISION NOT NULL DEFAULT 0.85,
    methodology         VARCHAR(64) NOT NULL DEFAULT 'official_crosswalk',
    CONSTRAINT uq_cross_tax_map UNIQUE (canonical_category_id, standard_code, official_code, version_label)
);

CREATE TABLE IF NOT EXISTS master_dataextraction.business_classification_associations (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           VARCHAR(128) NOT NULL DEFAULT 'default',
    canonical_entity_id VARCHAR(128) NOT NULL,
    canonical_category_id VARCHAR(64) REFERENCES master_dataextraction.canonical_business_categories(category_id),
    standard_code       VARCHAR(32),
    official_code       VARCHAR(32),
    source_native_category TEXT,
    classification_method VARCHAR(48) NOT NULL,
    confidence          DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    status              VARCHAR(24) NOT NULL DEFAULT 'verified'
                        CHECK (status IN ('verified', 'provisional', 'quarantined', 'unknown')),
    evidence_json       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_bca_entity
    ON master_dataextraction.business_classification_associations (canonical_entity_id, status);

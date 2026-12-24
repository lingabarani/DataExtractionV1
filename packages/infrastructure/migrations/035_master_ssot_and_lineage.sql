-- =============================================================================
-- Migration 035: Master SSoT, Reversible Merge History, Quarantine & Lineage
-- =============================================================================
-- Forward-only, idempotent. Safe on PostgreSQL 16+.
-- Establishes:
--   1. raw_dataextraction.raw_lineage_audit (original|recovered|reconstructed|unavailable)
--   2. staging_dataextraction.quarantined_records (automated quarantine, no manual review)
--   3. master_dataextraction.source_entity_mappings
--   4. master_dataextraction.entity_merge_history (reversible merges & splits)
--   5. master_dataextraction.publication_versions
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_dataextraction;
CREATE SCHEMA IF NOT EXISTS staging_dataextraction;
CREATE SCHEMA IF NOT EXISTS master_dataextraction;

CREATE TABLE IF NOT EXISTS raw_dataextraction.raw_lineage_audit (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id           VARCHAR(100) NOT NULL,
    external_id         VARCHAR(255) NOT NULL,
    lineage_status      VARCHAR(32) NOT NULL
                        CHECK (lineage_status IN ('original', 'recovered', 'reconstructed', 'unavailable')),
    content_hash        CHAR(64),
    artifact_ref        VARCHAR(1024),
    evidence_notes      TEXT,
    audited_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_lineage_src_ext UNIQUE (source_id, external_id)
);

CREATE TABLE IF NOT EXISTS staging_dataextraction.quarantined_records (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           VARCHAR(128) NOT NULL DEFAULT 'default',
    source_id           VARCHAR(100) NOT NULL,
    external_id         VARCHAR(255) NOT NULL,
    stage_name          VARCHAR(64) NOT NULL,
    reason_code         VARCHAR(64) NOT NULL,
    error_detail        TEXT,
    payload_json        JSONB NOT NULL DEFAULT '{}'::jsonb,
    reprocess_eligible  BOOLEAN NOT NULL DEFAULT TRUE,
    reprocess_attempts  INTEGER NOT NULL DEFAULT 0,
    resolved_at         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_quarantine_src_ext_stage UNIQUE (source_id, external_id, stage_name, reason_code)
);

CREATE INDEX IF NOT EXISTS ix_quarantine_eligible
    ON staging_dataextraction.quarantined_records (reprocess_eligible, resolved_at);

CREATE TABLE IF NOT EXISTS master_dataextraction.source_entity_mappings (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           VARCHAR(128) NOT NULL DEFAULT 'default',
    canonical_entity_id VARCHAR(128) NOT NULL,
    entity_type         VARCHAR(32) NOT NULL DEFAULT 'organization',
    source_id           VARCHAR(100) NOT NULL,
    external_id         VARCHAR(255) NOT NULL,
    raw_content_hash    CHAR(64),
    match_probability   DOUBLE PRECISION,
    mapping_status      VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_src_entity_map UNIQUE (tenant_id, source_id, external_id, entity_type)
);

CREATE INDEX IF NOT EXISTS ix_src_entity_canonical
    ON master_dataextraction.source_entity_mappings (canonical_entity_id);

CREATE TABLE IF NOT EXISTS master_dataextraction.entity_merge_history (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           VARCHAR(128) NOT NULL DEFAULT 'default',
    event_type          VARCHAR(24) NOT NULL CHECK (event_type IN ('merge', 'split', 'unmerge')),
    surviving_entity_id VARCHAR(128) NOT NULL,
    merged_entity_id    VARCHAR(128) NOT NULL,
    match_probability   DOUBLE PRECISION,
    survivorship_rule   VARCHAR(100) NOT NULL,
    prior_snapshot      JSONB NOT NULL DEFAULT '{}'::jsonb,
    reversed_by_event_id UUID,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_merge_history_surviving
    ON master_dataextraction.entity_merge_history (surviving_entity_id, created_at DESC);

CREATE TABLE IF NOT EXISTS master_dataextraction.publication_versions (
    publication_version VARCHAR(64) PRIMARY KEY,
    stage_name          VARCHAR(64) NOT NULL DEFAULT 'stage6_master_publication',
    records_published   INTEGER NOT NULL DEFAULT 0,
    ducklake_snapshot   TEXT,
    checksum_sha256     CHAR(64),
    status              VARCHAR(32) NOT NULL DEFAULT 'published',
    published_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

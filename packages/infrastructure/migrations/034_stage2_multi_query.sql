-- =============================================================================
-- Migration 033: Stage 2 Multi-Query Search Ledger & Organization Checkpoints
-- =============================================================================
-- Selectively adapted from dev/roshan (0012_stage2_multi_query.py) into
-- DataExtraction's canonical `staging_dataextraction` schema (NO Alembic, NO
-- parallel schema tree).
--
-- Adds:
--   1. staging_dataextraction.stage2_search_queries
--   2. staging_dataextraction.stage2_search_results
--   3. staging_dataextraction.stage2_query_result_links
--   4. staging_dataextraction.stage2_organization_checkpoints
--
-- Forward-only, idempotent. Safe on PostgreSQL 16.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging_dataextraction;

CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_search_queries (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id     TEXT NOT NULL,
    raw_observation_id  TEXT,
    run_id              VARCHAR(100) NOT NULL,
    query_id            VARCHAR(64) NOT NULL,
    query_category      VARCHAR(64) NOT NULL,
    query_text          TEXT NOT NULL,
    priority            INTEGER NOT NULL DEFAULT 5,
    country             VARCHAR(8) NOT NULL,
    language            VARCHAR(8) NOT NULL DEFAULT 'en',
    execution_status    VARCHAR(32) NOT NULL DEFAULT 'pending',
    attempts            INTEGER NOT NULL DEFAULT 0,
    result_count        INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT,
    executed_at         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_s2_sq_org_qid UNIQUE (organization_id, query_id)
);

CREATE INDEX IF NOT EXISTS ix_s2_sq_org_status
    ON staging_dataextraction.stage2_search_queries (organization_id, execution_status);
CREATE INDEX IF NOT EXISTS ix_s2_sq_run_id
    ON staging_dataextraction.stage2_search_queries (run_id);

CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_search_results (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id     TEXT NOT NULL,
    normalized_url      VARCHAR(1000) NOT NULL,
    url_sha256          CHAR(64) NOT NULL,
    domain              VARCHAR(255) NOT NULL,
    result_class        VARCHAR(48) NOT NULL DEFAULT 'third_party_mention',
    title               VARCHAR(500) NOT NULL DEFAULT '',
    snippet             TEXT NOT NULL DEFAULT '',
    engine              VARCHAR(80),
    http_verified       BOOLEAN NOT NULL DEFAULT FALSE,
    metadata_json       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_s2_sr_org_urlhash UNIQUE (organization_id, url_sha256)
);

CREATE INDEX IF NOT EXISTS ix_s2_sr_org_class
    ON staging_dataextraction.stage2_search_results (organization_id, result_class);
CREATE INDEX IF NOT EXISTS ix_s2_sr_domain
    ON staging_dataextraction.stage2_search_results (domain);

CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_query_result_links (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    query_record_id     UUID NOT NULL
                        REFERENCES staging_dataextraction.stage2_search_queries(id)
                        ON DELETE CASCADE,
    result_record_id    UUID NOT NULL
                        REFERENCES staging_dataextraction.stage2_search_results(id)
                        ON DELETE CASCADE,
    query_category      VARCHAR(64) NOT NULL,
    rank                INTEGER NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_s2_qrl_q_r UNIQUE (query_record_id, result_record_id)
);

CREATE INDEX IF NOT EXISTS ix_s2_qrl_result_id
    ON staging_dataextraction.stage2_query_result_links (result_record_id);

CREATE TABLE IF NOT EXISTS staging_dataextraction.stage2_organization_checkpoints (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id     TEXT NOT NULL,
    raw_observation_id  TEXT,
    extraction_version  VARCHAR(50) NOT NULL DEFAULT '2.0.0',
    run_id              VARCHAR(100) NOT NULL,
    status              VARCHAR(32) NOT NULL DEFAULT 'pending',
    queries_total       INTEGER NOT NULL DEFAULT 0,
    queries_completed   INTEGER NOT NULL DEFAULT 0,
    queries_failed      INTEGER NOT NULL DEFAULT 0,
    results_discovered  INTEGER NOT NULL DEFAULT 0,
    website_verified    BOOLEAN NOT NULL DEFAULT FALSE,
    crawl_status        VARCHAR(32) NOT NULL DEFAULT 'pending',
    extraction_status   VARCHAR(32) NOT NULL DEFAULT 'pending',
    last_error          TEXT,
    completed_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_s2_org_chk_ver UNIQUE (organization_id, extraction_version)
);

CREATE INDEX IF NOT EXISTS ix_s2_org_chk_status
    ON staging_dataextraction.stage2_organization_checkpoints (status);
CREATE INDEX IF NOT EXISTS ix_s2_org_chk_run_id
    ON staging_dataextraction.stage2_organization_checkpoints (run_id);

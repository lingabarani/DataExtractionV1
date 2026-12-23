-- =============================================================================
-- Migration 031: Unified Bulk Download & Dataset Version Checkpoints
-- =============================================================================
-- Canonical `raw_dataextraction` schema (forward-only, idempotent).
-- Tracks resumable HTTP bulk downloads, ETag/Last-Modified freshness,
-- SHA-256 integrity, dataset versions, and ingestion counts for:
--   DENUE, CMS NPPES, SEC EDGAR, GLEIF, IRS EO BMF, and future bulk sources.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_dataextraction;

CREATE TABLE IF NOT EXISTS raw_dataextraction.bulk_download_checkpoints (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id VARCHAR(64) NOT NULL,
    dataset_version VARCHAR(128) NOT NULL DEFAULT 'latest',
    source_url TEXT NOT NULL,
    local_path TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    bytes_downloaded BIGINT NOT NULL DEFAULT 0,
    total_bytes BIGINT,
    etag VARCHAR(255),
    last_modified VARCHAR(255),
    expected_sha256 CHAR(64),
    actual_sha256 CHAR(64),
    supports_range BOOLEAN NOT NULL DEFAULT FALSE,
    records_ingested BIGINT NOT NULL DEFAULT 0,
    last_error TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    completed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_bulk_download_source_version UNIQUE (source_id, dataset_version, source_url)
);

CREATE INDEX IF NOT EXISTS ix_bulk_download_chk_source_status
    ON raw_dataextraction.bulk_download_checkpoints (source_id, status);

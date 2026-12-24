-- =============================================================================
-- Migration 033: Source Watermarks & Initial Snapshot vs Incremental Tracking
-- =============================================================================
-- Canonical `raw_dataextraction` schema (forward-only, idempotent).
-- Separates initial full-snapshot acquisition from incremental delta refreshes.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_dataextraction;

CREATE TABLE IF NOT EXISTS raw_dataextraction.source_watermarks (
    source_id VARCHAR(64) NOT NULL,
    acquisition_mode VARCHAR(32) NOT NULL CHECK (acquisition_mode IN ('initial_snapshot', 'incremental_refresh')),
    dataset_version VARCHAR(128) NOT NULL DEFAULT 'latest',
    status VARCHAR(32) NOT NULL DEFAULT 'in_progress',
    records_persisted BIGINT NOT NULL DEFAULT 0,
    records_rejected BIGINT NOT NULL DEFAULT 0,
    artifact_sha256 CHAR(64),
    watermark_value TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_id, acquisition_mode)
);

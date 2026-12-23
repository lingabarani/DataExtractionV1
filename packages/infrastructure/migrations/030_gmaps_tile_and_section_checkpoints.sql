-- =============================================================================
-- Migration 030: Google Maps Child-Tile & Deep-Section Checkpoint Tables
-- =============================================================================
-- Canonical `raw_dataextraction` schema (NO Alembic, NO parallel DB).
-- Enables multi-worker crash-resume for:
--   1. Child-tile quadtree tasks (parent_tile_id, depth, status)
--   2. Deep-section extraction checkpoints (business_profile, hours, services,
--      attributes, reviews, media) with SHA-256 artifact references.
-- Forward-only, idempotent.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_dataextraction;

CREATE TABLE IF NOT EXISTS raw_dataextraction.gmaps_tile_checkpoints (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id VARCHAR(100) NOT NULL,
    tile_id VARCHAR(120) NOT NULL,
    parent_tile_id VARCHAR(120),
    country_code VARCHAR(8) NOT NULL,
    region_code VARCHAR(32) NOT NULL,
    category_id VARCHAR(64) NOT NULL,
    depth INTEGER NOT NULL DEFAULT 0,
    min_lat DOUBLE PRECISION NOT NULL,
    max_lat DOUBLE PRECISION NOT NULL,
    min_lng DOUBLE PRECISION NOT NULL,
    max_lng DOUBLE PRECISION NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gmaps_tile_chk_run_tile UNIQUE (run_id, tile_id)
);

CREATE INDEX IF NOT EXISTS ix_gmaps_tile_chk_run_status
    ON raw_dataextraction.gmaps_tile_checkpoints (run_id, status);

CREATE TABLE IF NOT EXISTS raw_dataextraction.gmaps_section_checkpoints (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id VARCHAR(100) NOT NULL,
    place_id VARCHAR(255) NOT NULL,
    section_name VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    artifact_ref VARCHAR(1024),
    payload_sha256 CHAR(64),
    unavailable_fields JSONB NOT NULL DEFAULT '[]'::jsonb,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gmaps_section_chk_run_place_sec UNIQUE (run_id, place_id, section_name)
);

CREATE INDEX IF NOT EXISTS ix_gmaps_section_chk_run_status
    ON raw_dataextraction.gmaps_section_checkpoints (run_id, status);

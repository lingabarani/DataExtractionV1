-- =============================================================================
-- Migration 028: Google Maps P0 Reliability Ledger Tables
-- =============================================================================
-- Selectively adapted from dev/roshan (0011_gmaps_p0_reliability.py) into
-- DataExtraction's canonical `raw_dataextraction` schema (NO Alembic, NO
-- parallel schema tree).
--
-- Adds:
--   1. raw_dataextraction.gmaps_search_pages        (page-level pagination + SHA-256)
--   2. raw_dataextraction.gmaps_run_budgets         (atomic cross-worker budget)
--   3. raw_dataextraction.gmaps_business_reservations (idempotent place reservation)
--   4. raw_dataextraction.gmaps_csv_export_ledger   (export recovery ledger)
--
-- Forward-only, idempotent. Safe on PostgreSQL 16 with or without PostGIS.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_dataextraction;

CREATE TABLE IF NOT EXISTS raw_dataextraction.gmaps_search_pages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id VARCHAR(100) NOT NULL,
    tile_id VARCHAR(80) NOT NULL,
    category_id VARCHAR(40) NOT NULL,
    page_number INTEGER NOT NULL,
    offset_or_cursor VARCHAR(255),
    requested_count INTEGER NOT NULL DEFAULT 20,
    returned_count INTEGER NOT NULL DEFAULT 0,
    http_status INTEGER NOT NULL DEFAULT 200,
    response_sha256 CHAR(64) NOT NULL,
    pagination_status VARCHAR(32) NOT NULL DEFAULT 'confirmed_end',
    has_more BOOLEAN NOT NULL DEFAULT FALSE,
    collected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gmaps_search_page_run_tile_cat_num UNIQUE (run_id, tile_id, category_id, page_number)
);

CREATE INDEX IF NOT EXISTS ix_gmaps_search_page_run_tile_cat
    ON raw_dataextraction.gmaps_search_pages (run_id, tile_id, category_id);

CREATE TABLE IF NOT EXISTS raw_dataextraction.gmaps_run_budgets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id VARCHAR(100) NOT NULL,
    scope_key VARCHAR(120) NOT NULL DEFAULT 'global',
    max_businesses INTEGER,
    reserved_count INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gmaps_budget_run_scope UNIQUE (run_id, scope_key)
);

CREATE TABLE IF NOT EXISTS raw_dataextraction.gmaps_business_reservations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id VARCHAR(100) NOT NULL,
    country_code VARCHAR(8) NOT NULL,
    state_code VARCHAR(32) NOT NULL,
    category_id VARCHAR(40) NOT NULL,
    place_id VARCHAR(255) NOT NULL,
    cid VARCHAR(80),
    worker_id VARCHAR(120),
    status VARCHAR(32) NOT NULL DEFAULT 'reserved',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gmaps_res_run_cat_place UNIQUE (run_id, category_id, place_id)
);

CREATE INDEX IF NOT EXISTS ix_gmaps_res_run_status
    ON raw_dataextraction.gmaps_business_reservations (run_id, status);

CREATE TABLE IF NOT EXISTS raw_dataextraction.gmaps_csv_export_ledger (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id VARCHAR(100) NOT NULL,
    place_id VARCHAR(255) NOT NULL,
    country_code VARCHAR(8) NOT NULL,
    state_code VARCHAR(32) NOT NULL,
    category_id VARCHAR(40) NOT NULL,
    csv_filename VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    row_count INTEGER NOT NULL DEFAULT 0,
    file_path VARCHAR(500),
    last_error TEXT,
    exported_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gmaps_csv_ledger_run_place_file UNIQUE (run_id, place_id, csv_filename)
);

CREATE INDEX IF NOT EXISTS ix_gmaps_csv_ledger_run_cat
    ON raw_dataextraction.gmaps_csv_export_ledger (run_id, country_code, state_code, category_id);

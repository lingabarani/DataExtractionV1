-- Additive collection membership. Never infer membership from timestamps or latest rows.
CREATE TABLE IF NOT EXISTS staging_dataextraction.pipeline_run_items (
    run_id TEXT NOT NULL CHECK (length(run_id) BETWEEN 1 AND 255),
    company_id VARCHAR(100) NOT NULL,
    source_name TEXT NOT NULL,
    collected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, company_id, source_name),
    FOREIGN KEY (company_id) REFERENCES staging_dataextraction.staging_companies(id)
);
CREATE INDEX IF NOT EXISTS pipeline_run_items_company_idx
    ON staging_dataextraction.pipeline_run_items(company_id);

-- Durable bounded identity evidence; never treat a candidate as an approved merge.
CREATE TABLE IF NOT EXISTS staging_dataextraction.pipeline_identity_runs (
    run_id TEXT PRIMARY KEY,
    result JSONB NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging_dataextraction.pipeline_identity_candidates (
    run_id TEXT NOT NULL REFERENCES staging_dataextraction.pipeline_identity_runs(run_id),
    left_id VARCHAR(100) NOT NULL,
    right_id VARCHAR(100) NOT NULL,
    probability DOUBLE PRECISION NOT NULL CHECK (probability BETWEEN 0 AND 1),
    evidence JSONB NOT NULL,
    PRIMARY KEY (run_id, left_id, right_id),
    CHECK (left_id < right_id)
);

-- Unverified web discovery evidence, keyed by the actual collection scope.
CREATE TABLE IF NOT EXISTS staging_dataextraction.pipeline_discovery_queries (
    run_id TEXT NOT NULL,
    company_id VARCHAR(100) NOT NULL REFERENCES staging_dataextraction.staging_companies(id),
    query_id TEXT NOT NULL,
    query_text TEXT NOT NULL,
    hits JSONB NOT NULL CHECK (jsonb_typeof(hits) = 'array'),
    completed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(run_id, company_id, query_id)
);

-- Tile identities are geographic and repeat across runs. Keep scoped checkpoints
-- separate from legacy tile_id-only ownership to preserve concurrent histories.
CREATE TABLE IF NOT EXISTS staging_dataextraction.pipeline_gmaps_tile_checkpoints (
    run_id TEXT NOT NULL, tile_id TEXT NOT NULL, region_code TEXT NOT NULL,
    country_code TEXT NOT NULL, category TEXT NOT NULL, parent_tile_id TEXT,
    min_lat DOUBLE PRECISION NOT NULL, max_lat DOUBLE PRECISION NOT NULL,
    min_lng DOUBLE PRECISION NOT NULL, max_lng DOUBLE PRECISION NOT NULL,
    center_lat DOUBLE PRECISION NOT NULL, center_lng DOUBLE PRECISION NOT NULL,
    span_deg DOUBLE PRECISION NOT NULL, depth INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending', results_count INTEGER NOT NULL DEFAULT 0,
    pages_fetched INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), completed_at TIMESTAMPTZ,
    PRIMARY KEY (run_id, tile_id)
);
CREATE INDEX IF NOT EXISTS pipeline_gmaps_run_region_idx
    ON staging_dataextraction.pipeline_gmaps_tile_checkpoints(run_id, country_code, region_code, category);

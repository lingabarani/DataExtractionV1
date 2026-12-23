# Google Maps Stage 1 local fixture run

The selectively imported GMap component is disabled by default. Its fixture mode exercises the colleague's country, state, category, tile, deep extraction, and CSV workflow without contacting Google Maps. Live collection requires a separate source policy approval and is disabled by the migration.

## Prerequisites

- PostgreSQL 16 with PostGIS installed and a database account allowed to create the extension and schemas.
- The dependencies in `requirements.txt`. The worker image installs Chromium for the optional Playwright fallback.
- A running Temporal server and the existing API authentication setup. All Stage 1 API routes require an administrator account.
- Database and Temporal connection values from the existing local configuration. Keep credentials outside the repository.

## Start locally

From the repository root, apply versioned migrations to the configured database:

```powershell
python -m packages.infrastructure.migration_manager
```

Set these values in the local uncommitted `.env` file or process environment:

```text
ENABLE_ROSHAN_GMAPS_API=true
ENABLE_ROSHAN_GMAPS_WORKER=true
GOOGLE_MAPS_COLLECTION_MODE=fixture
GOOGLE_MAPS_LIVE_APPROVED=false
```

Start the worker and API in separate terminals:

```powershell
python -m packages.temporal.workers.worker_geospatial
python -m uvicorn packages.api.main:app --host 127.0.0.1 --port 8000
```

Upload a taxonomy CSV with columns `category_id,category_name,subcategory_id,subcategory_name,level_3_id,level_3_name,primary_search_query,country_applicability,search_language,parent_category_id,is_active`. The colleague's default taxonomy CSV is absent from the branch snapshot, so `/taxonomy/import` returns 404 until that file is supplied. Use `POST /api/v1/google-maps/taxonomy/upload` with an administrator session and a CSV or single-CSV ZIP.

Then submit `POST /api/v1/google-maps/runs` with a bounded payload, for example:

```json
{
  "mode": "fixture",
  "country_sequence": ["US", "MX"],
  "state_codes_by_country": {"US": ["TX"], "MX": ["CMX"]},
  "category_ids": ["CAT1"],
  "max_businesses": 10,
  "enable_playwright_fallback": false,
  "write_csv": true
}
```

Use the category ID from the uploaded taxonomy. The response gives the workflow and run IDs. Check `GET /api/v1/google-maps/runs/{run_id}/progress`, `GET /api/v1/google-maps/storage?run_id={run_id}`, and `GET /api/v1/google-maps/runs/{run_id}/reconcile-csv`. CSV output is under `data/processed/google_maps` relative to `GOOGLE_MAPS_STAGE1_ROOT` (the repository root by default). Raw fixture evidence is under `data/raw/google_maps` in that root.

The API and worker must use the same `TEMPORAL_TASK_QUEUE_PREFIX`. Keep `GOOGLE_MAPS_LIVE_APPROVED=false`; migration 027 seeds a fixture-only policy. This integration has been validated with fixtures, not with live Google Maps collection.

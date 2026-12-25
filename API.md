# API Documentation

## Scope

This document summarizes API behavior supported by available DataExtraction technical evidence.

The authoritative API definition is the actual FastAPI router code.

Do not add an endpoint to this document unless it exists in source.

## Documented API Areas

### Authentication

The technical guide references:

```text
POST /api/auth/register
POST /api/auth/login
GET  /api/auth/me
POST /api/auth/logout
```

Implementation path referenced:

```text
packages/api/routers/auth_router.py
```

### Company Search

Documented flow references:

```text
POST /api/search/companies
POST /api/ai/chat-search
```

Associated UI areas include company directory/prospecting views.

### People / Decision-Maker Search

Documented endpoint:

```text
POST /api/search/people
```

Search inputs may include seniority, department, state, and company-related filters.

### Live Discovery

Documented endpoints include:

```text
POST /api/v1/discovery/search
GET  /api/v1/discovery/search/{id}/stream
POST /api/v1/discovery/search/{id}/export
```

Streaming is documented using Server-Sent Events.

### Orchestration / Extraction

Documented examples include:

```text
POST /api/orchestration/start
GET  /api/orchestration/extracted-data/export
POST /api/map-extraction/start
```

### Chat

Documented examples include:

```text
POST /api/v1/chat/sessions
GET  /api/v1/chat/sessions/{id}/stream
POST /api/v1/chat/sessions/{id}/messages
```

### Export

Documented examples include:

```text
GET /api/export/leads
GET /api/export/leads/csv
```

### Delivery

A documented integration example is:

```text
POST /api/delivery/onereach/dispatch
```

## Router Sources

Project assessments reference routers including:

```text
packages/api/routers/auth_router.py
packages/api/routers/prospecting_router.py
packages/api/routers/orchestration_router.py
packages/api/routers/discovery_router.py
packages/api/routers/leads_router.py
packages/api/routers/delivery_router.py
packages/api/routers/places_router.py
packages/api/routers/export_router.py
```

Verify current router registration in `packages/api/main.py`.

## API Standards

All API changes should preserve:

- authentication,
- authorization,
- input validation,
- response consistency,
- correlation IDs where implemented,
- bounded pagination,
- safe error responses.

## Versioning

Where versioned paths already exist, preserve them.

Do not silently introduce breaking response changes.

## Updating This File

When changing an endpoint:

1. update implementation,
2. update tests,
3. update this document,
4. update frontend/client contract if required.

## Local V2 integration API

Set `ENABLE_LOCAL_V2_API=true` in a non-production environment to register `GET /api/v2/companies` and `POST /api/v2/observations`. Search requires authentication; observation ingestion requires administrator authorization and rejects unknown request fields. Workspace identity is derived from the authenticated principal. The flag defaults to false and is forbidden in production. This relational slice is not the final DuckLake publication path or durable identity-provider integration.

## Google Maps Stage 1 adapter

The selectively imported colleague implementation is exposed under `/api/v1/google-maps` when `ENABLE_ROSHAN_GMAPS_API=true`. Apply migration `027_gmaps_stage1.sql` and start the geospatial worker with `ENABLE_ROSHAN_GMAPS_WORKER=true` before using it. Both flags default to false. Every route requires an administrator principal.

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/taxonomy/import` | Import the optional bundled taxonomy file, if installed |
| POST | `/taxonomy/upload` | Upload and activate one bounded CSV or ZIP taxonomy |
| GET | `/taxonomy` | Read active taxonomy |
| POST | `/runs` | Submit a bounded Stage 1 job to the dedicated Temporal queue |
| GET | `/runs/{run_id}/progress` | Read country, state, and category progress |
| GET | `/runs/{run_id}/coverage` | Read tile and pagination diagnostics |
| GET | `/runs/{run_id}/reconcile-csv` | Compare records and CSV ledger |
| GET | `/storage` | Read stored hierarchy and business page |
| GET | `/businesses/{business_id}` | Read a discovered business profile |

`POST /runs` defaults to `mode: "fixture"`. It requires `max_businesses`, explicit country/state selections, and category IDs. Configured state, category, and business ceilings are enforced. Live `search_rpc` submission also requires `GOOGLE_MAPS_COLLECTION_MODE=search_rpc`, `GOOGLE_MAPS_LIVE_APPROVED=true`, and a separately approved source policy with `allow_live_collection=true`; none is provided by the migration. Source-use approval is required before setting those values. The branch's default taxonomy CSV was not present in the source snapshot, so use `/taxonomy/upload` for a custom CSV or ZIP.

## Controlled refactoring increment — published search and readiness

These existing routes use the bounded PostgreSQL projection repository:

- `GET /api/search/organizations`: authenticated workspace, parameterized filters, bounded pagination and PostgreSQL full-text/trigram matching. The `total` field remains the page result count, not a count of all matches.
- `GET /api/search/autocomplete`: prefix aliases remain supported; literal wildcard characters are escaped.
- `GET /api/search/health`: checks the required projection columns and counts only the caller's published entities.
- `GET /api/health`, `GET /readyz`: perform a real PostgreSQL readiness probe and return HTTP 503 if unavailable. Liveness is independent.

Search returns HTTP 503 with a stable non-sensitive error when the projection or
database is unavailable, rather than reporting zero matches on an execution error.
It excludes rows without a canonical entity ID or a matching published version
in `master_dataextraction.publication_versions`, and never falls back to the
unscoped `companies` view. Missing B2B intelligence is returned as null rather
than invented scores. Migration 040, a verified publication/version backfill,
and tenant/role qualification are prerequisites before production activation.
The API engine identifier is `postgresql_fts_pg_trgm`.

The two portals use the shared API transport and load identity from
`GET /api/auth/me`. Configure `NEXT_PUBLIC_API_URL` at build time; the default
is same-origin `/api` for a properly configured reverse proxy, not a different
local service on port 8000. Portal builds do not prove that the backend is
reachable. The existing SSE token-in-query protocol and stateless logout
remain compatibility constraints requiring a separate security migration.

## Scoped Stage 1–3 qualification

`POST /api/orchestration/start` accepts the optional `pipeline_scope` value
`STAGES_1_3`. The existing default remains `FULL`. Scoped qualification
requires incremental mode, supported US/Mexico source selections, the
configured record limit, and migration 042. It rejects nested configuration
overrides and does not invoke Stage 4–7 publication. The registry connectors
wired to this mode are US-only; Mexico currently uses the geospatial channels.
A `PARTIAL` or `BLOCKED` result is not a successful canonical promotion.
The status endpoint and Admin Portal distinguish accepted, running, partial,
blocked, failed and completed stages. See
`docs/refactoring/CONTROLLED_REFACTOR_INCREMENT_2.md` for limits and rollout gates.

# DataExtraction Architecture

## Scope

This document describes the current architecture supported by available repository evidence. It intentionally separates verified/documented implementation from future target-state plans.

## Current Documented Structure

```text
Frontend (Next.js 16)
        │
        ▼
FastAPI application
packages/api/
        │
        ├─────────────► Discovery / Chat / Prospecting APIs
        │
        ▼
Temporal orchestration
packages/temporal/
        │
        ├── workflows
        ├── activities
        ├── workers
        └── schedules
        │
        ▼
Business/data processing
packages/domain/
packages/pipeline/
packages/enrichment/
packages/leadintel/
packages/scrapers/
        │
        ▼
Persistence / infrastructure
packages/infrastructure/
        │
        ├── PostgreSQL + PostGIS
        ├── migrations
        ├── lakehouse/object storage
        ├── key vault/config
        └── search synchronization
```

## Backend

The documented backend uses FastAPI under `packages/api/`.

The technical guides reference routers for:

- authentication,
- prospecting/search,
- orchestration,
- discovery,
- exports,
- places/geospatial operations,
- leads,
- delivery/integration,
- secrets/planner functions.

Exact current routes must be derived from router registrations and route decorators in the source.

## Frontend

The frontend is split into two Next.js 16 App Router applications: `apps/customer-portal/` for customer search and intelligence, and `apps/admin-portal/` for operations and administration.

Documented UI areas include:

- login/authentication,
- company search,
- people/decision-maker search,
- live discovery,
- orchestration/extraction views,
- conversational assistant,
- export/download flows.

Each portal consumes shared UI primitives, theme controls, and API utilities from `packages/shared-ui/` (`@dataextraction/shared-ui`, 25 extracted files mapped via `tsconfig.json` paths and Next.js `externalDir`). Portal-specific modules remain inside `apps/customer-portal/src/` and `apps/admin-portal/src/`. Generated OpenAPI contracts and static-compatible deployment remain target architecture work.

## Temporal Orchestration

The repository documentation references:

- `packages/temporal/workflows/master_orchestrator.py`
- multiple worker-specific workflow files,
- activity modules,
- schedules,
- worker startup/supervision.

The documented implementation describes a multi-agent Temporal saga with domain-specific task queues.

Any change to workflow code must consider determinism and compatibility with existing workflow history.

## Documented Agent/Processing Domains

The currently documented implementation includes workflows or modules for:

- registry/federal ingestion,
- geospatial harvesting,
- website intelligence,
- identity resolution,
- email enrichment,
- executive/contact discovery,
- governance/quality,
- search synchronization and persistence.

This list must be treated as current only if the corresponding source modules still exist.

## Discovery

`packages/discovery/` is documented as the live multi-source discovery layer.

Responsibilities referenced in project documentation:

- planning,
- parallel source search,
- entity resolution,
- ranking,
- persistence,
- streaming/live result delivery.

## Scraping

`packages/scrapers/` is documented to contain collectors for areas such as:

- federal sources,
- Google Maps,
- open maps,
- Mexico,
- LinkedIn-related integrations,
- jobs,
- U.S. enrichment,
- technographics.

Do not infer that every directory is currently enabled in production.

## Data Processing

Documented components include:

- normalization,
- Splink-based linkage,
- graph identity resolution,
- Bayesian quality scoring,
- master/golden record logic,
- enrichment and contact intelligence.

## Persistence

Local workstation runtime (`127.0.0.1:5432/dataextraction`) uses **PostgreSQL 18.6** (Compose pins `postgis/postgis:16-3.4`; historical CI used `15-3.4`). The database currently contains 22 schemas: 13 schemas holding base tables and 7 schemas holding compatibility views (`kg_core`, `kg_resolution`, `kg_search`, `public`, `raw`, `staging`, `staging_dataextraction`).

The single git-tracked migration authority is `packages/infrastructure/migrations/` (`001`–`027`), executed through `packages/infrastructure/migration_manager.py`. See `docs/database/MIGRATION_RECONCILIATION_PLAN.md` for live dual-ledger reconciliation (`public.schema_migrations` vs deprecated `ops_dataextraction.schema_migrations`).

## Configuration and Source Registry

- `packages/infrastructure/config_manager.py` resolves settings with OS environment variables taking precedence over `.env` files (`load_dotenv(..., override=False)`).
- Five shared YAML files (`agents.yaml`, `rate_limits.yaml`, `schedules.yaml`, `workers.yaml`, `temporal/dynamicconfig/development.yaml`) are mirrored in `config/` and `configuration/` and guarded against drift by `tests/architecture/test_config_and_migration_consistency.py`.
- `packages/infrastructure/source_registry.py` exposes a unified read-only source catalog aggregating `US_SOURCES`, `services/discovery` `USA_OPEN_SOURCES`, and `config/mexico_sources.yaml` (all default-deny: `enabled=False`).

## Lakehouse / Object Storage

The repository assessment references:

- `packages/infrastructure/storage_lakehouse.py`
- Parquet observation storage,
- MinIO/Amazon S3 integration paths,
- outbox/publication behavior.

Exact bucket names, object layout, and cloud deployment mode must be read from current configuration.

## Search

The current documented implementation includes OpenSearch CDC synchronization through `packages/infrastructure/opensearch_cdc_sync.py`.

This is important: later planning discussions may propose PostgreSQL-native search, but that should not be documented as implemented until the repository has actually been changed.

## Authentication

The technical guide references:

- registration,
- login,
- current-user,
- logout routes,
- bcrypt hashing with a documented fallback,
- JWT-based auth.

The exact token storage, algorithm, expiry, and production safety must be checked directly against current auth code before release.

## Cross-Cutting Concerns

- configuration management,
- secret/key handling,
- rate limiting,
- retries and circuit breaking,
- quality/governance,
- observability,
- DLQ/replay behavior,
- migrations and compatibility,
- export/delivery.

## Architecture Change Process

A change requires an ADR when it introduces or replaces:

- a database,
- a search engine,
- an orchestration system,
- a cloud service,
- an authentication model,
- a major data contract,
- a major repository boundary,
- a deployment topology,
- a cross-stage ownership rule.

See `docs/adr/README.md`.

## Controlled six-package migration (increment 1)

The approved target is `packages/core`, `packages/database`,
`packages/agents`, `packages/integrations`, `packages/services`, and
`packages/workflows`. The first functional boundaries and transitional
compatibility imports are described in
[ADR 0011](docs/adr/0011-controlled-six-package-transition.md). Existing
`packages/api`, `packages/temporal`, `packages/scrapers`, and other legacy
modules are still active; this document does not assert that consolidation or
full seven-stage operational acceptance is complete.


### Stage 1 consolidation (increment 3)

The Stage 1 production entry points retain their existing Temporal activity/workflow names.
The canonical implementation is now split by responsibility:

- `packages/agents/stage_1_discovery/`: deterministic source selection and activity planning.
- `packages/integrations/open_directories/`: registry CLI invocation/managed process,
  official API acquisition and durable bulk acquisition.
- `packages/integrations/google_maps/`: Google Maps acquisition coordination and normalization.
- `packages/integrations/openstreetmap/`: OSM acquisition coordination, region/POI normalization
  and non-mutating dry-run grid planning.
- `packages/database/repositories/`: staging writes, Google Maps writes, Google Maps
  and OSM checkpoints. Original writer and checkpoint imports are compatibility exports.

Existing CLI scripts, Google Maps HTTP/search/tiling engine and OSM collector remain
authoritative legacy implementation dependencies. No migration or queue name was changed.
See [increment 3 qualification](docs/refactoring/CONTROLLED_REFACTOR_INCREMENT_3_STAGE1.md)
for explicit release limitations, including run-specific OSM checkpoint isolation.

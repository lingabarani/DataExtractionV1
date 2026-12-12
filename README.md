<<<<<<< HEAD
# DataExtractionV1
Data
=======
# DataExtraction B2B Platform

Enterprise B2B business data extraction, enrichment, validation, entity resolution, and serving platform.

- **Geographic Scope**: United States (50 states) & Mexico (32 federal entities)
- **Current Phase**: Local Development Only

## Architecture Overview

Seven-stage processing pipeline orchestrated with **Temporal**, plus continuous freshness and change intelligence:

1. **Stage 1 – Multi-Source Business Discovery**: Independent Google Maps and Open Directories connectors with separate raw storage, checkpoints, policies, and workflows.
2. **Stage 2 – Company Enrichment & AI Intelligence**: Website discovery, verification, SSRF-safe crawling, profile/tech/leadership extraction via local Ollama LLM with structured Pydantic outputs.
3. **Stage 3 – Entity Resolution & Deduplication**: Normalization, candidate blocking, Splink + RapidFuzz + NetworkX clustering, canonical organization IDs, merge history, and unmerge support.
4. **Stage 4 – Contact Intelligence & Verification**: Authorized public business contact extraction, role classification, validation, privacy controls, and suppression management (no SMTP probing).
5. **Stage 5 – Unified Validation & Quality**: Field/provenance validation, quality scoring, freshness checks, quarantine, and approval gate.
6. **Stage 6 – Trusted Master Publication**: Publication manifests, outbox pattern, operation ledger, MinIO/S3 abstraction, DuckDB + DuckLake versioning, idempotent reconciliation.
7. **Stage 7 – Search Projection & Serving**: PostgreSQL FTS + `pg_trgm` + GIN indexes, FastAPI APIs, Redis/Valkey cache, Next.js UI, AI Chat, and Live Query.

## Repository Structure

```text
dataextraction-b2b/
├── apps/
│   ├── api/           # FastAPI gateway and v1 endpoints
│   └── frontend/      # Next.js + React + TypeScript + Tailwind frontend
├── packages/
│   ├── core/          # Shared config, structured logging (with redaction), exceptions
│   ├── database/      # SQLAlchemy models, repositories, Alembic migrations
│   ├── workflows/     # Temporal master & stage workflows, activities, workers
│   ├── agents/        # Stage 1–7 domain agents & connectors
│   ├── integrations/  # Temporal, Postgres, DuckDB, DuckLake, MinIO, S3, Redis, LLM
│   └── services/      # Checkpoint, publication, quality, audit, freshness services
├── deployment/        # Docker, local, on-prem, and AWS deployment configs
├── data/              # Local raw, staging, processed, quarantine, and export stores
├── scripts/           # Operational & maintenance scripts
├── tests/             # Unit, contract, integration, security, workflow, and E2E tests
└── docs/              # Architecture & engineering documentation
```

## Technology Stack Constraints

- **Search**: PostgreSQL FTS + `pg_trgm` + GIN indexes (OpenSearch is excluded).
- **Stage 1 Discovery**: Authorized Google Maps & Open Directory sources only (OpenStreetMap / Overpass are excluded).
- **Local AI**: Ollama local LLM runtime with Pydantic validation (AWS Bedrock / Aurora are excluded).

## Quick Verification (Skeleton Phase)

1. Copy `.env.example` to `.env` and set local development credentials.
2. Verify core package imports:
   ```powershell
   python -c "import packages.core; import apps.api; print('OK')"
   ```
3. See [docs/git-conventions.md](docs/git-conventions.md) for branch and commit standards.
>>>>>>> main

# DataExtraction — Enterprise Data Extraction Platform

> **Production-grade monorepo** consolidating multi-source data scraping, Temporal durable orchestration, and AI agent-driven pipeline management.

[![CI Backend](https://github.com/lingabarani/DataExtraction/actions/workflows/ci-backend.yml/badge.svg)](https://github.com/lingabarani/DataExtraction/actions)
[![CI Frontend](https://github.com/lingabarani/DataExtraction/actions/workflows/ci-frontend.yml/badge.svg)](https://github.com/lingabarani/DataExtraction/actions)
[![Security](https://github.com/lingabarani/DataExtraction/actions/workflows/ci-security.yml/badge.svg)](https://github.com/lingabarani/DataExtraction/actions)

---

## Overview

DataExtraction is a unified enterprise platform for large-scale business data collection across:

- **Federal Registries** — CMS NPI, SEC EDGAR, FDIC, USASpending, ProPublica, SAM.gov
- **Google Maps** — Local business discovery via 4-quadrant spatial tiling (zero external API cost)
- **OpenStreetMap** — Geographic state-level extraction with circuit-breaker resilience
- **Lead Enrichment** — Normalization, deduplication, contact validation, and lead building

All scrapers operate **unchanged** from their original implementations. Temporal Workflows and AI Agents form the orchestration and intelligence layer on top.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                     DataExtraction Platform                       │
│                                                                  │
│  ┌─────────────┐    ┌──────────────────────────────────────────┐│
│  │  Next.js 16  │    │           Temporal Server                ││
│  │  Dashboard   │    │  ┌────────────┐  ┌────────────────────┐ ││
│  │             │◄───►│  │  Workflows  │  │    Schedules       │ ││
│  │  /pipelines │    │  │  federal   │  │  daily/weekly/     │ ││
│  │  /agents    │    │  │  gmaps     │  │  monthly           │ ││
│  │  /schedules │    │  │  osm       │  └────────────────────┘ ││
│  └──────┬──────┘    │  │  master    │                          ││
│         │           │  └────────────┘                          ││
│  ┌──────▼──────┐    └───────────────┬──────────────────────────┘│
│  │  FastAPI    │                    │                            │
│  │  Backend    │    ┌───────────────▼──────────────────────────┐│
│  │  /api/v1    │    │            Temporal Workers               ││
│  └──────┬──────┘    │  federal-worker │ gmaps-worker           ││
│         │           │  osm-worker     │ pipeline-worker         ││
│  ┌──────▼──────┐    └───────────────┬──────────────────────────┘│
│  │ PostgreSQL  │                    │                            │
│  │ PostGIS     │◄───────────────────┤                            │
│  └─────────────┘    ┌──────────────▼──────────────────────────┐ │
│                     │         Scrapers (Unchanged)              │ │
│                     │  federal/ │ google_maps/ │ open_map/      │ │
│                     └──────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

---

## Monorepo Structure

```
DataExtraction/
├── packages/
│   ├── scrapers/
│   │   ├── federal/          # 6 federal registry scrapers (UNTOUCHED)
│   │   ├── google_maps/      # gmaps-scraper complete project (UNTOUCHED)
│   │   └── open_map/         # OSM engine (UNTOUCHED)
│   ├── pipeline/             # Data transformation (UNTOUCHED)
│   ├── temporal/             # NEW: Durable workflow orchestration
│   │   ├── activities/       # Thin wrappers around existing scrapers
│   │   ├── workflows/        # FederalIngestion, GMaps, OSM, Master, DLQ
│   │   ├── schedules/        # Daily/weekly/monthly cron schedules
│   │   └── workers/          # Worker process launchers
│   ├── agents/               # NEW: AI agent framework
│   ├── api/                  # FastAPI backend (extended)
│   ├── infrastructure/       # Shared DB, config, logging, metrics
├── apps/
│   ├── customer-portal/      # Customer search and intelligence
│   └── admin-portal/         # Operations and administration
├── infra/                    # Docker, docker-compose, nginx
├── config/                   # Temporal, workers, schedules, agents config
├── scripts/                  # Migration, DB, ops scripts
├── tests/                    # Unit, integration, e2e and load tests
└── docs/                     # ADRs, architecture, operations runbook
```

---

## Quick Start (Local Development)

The UI is split into two applications. Install dependencies in each directory
with `npm ci`. The customer portal runs on port 3000 and the admin portal on
port 3001. Set `NEXT_PUBLIC_API_URL` for each portal to the browser-accessible
API URL. The customer portal's existing local `.env.local` is retained during
migration and is ignored by Git. The current portal builds use Next.js standalone
output; static export and shared generated API contracts remain target-state
work described in the finalized architecture.

### Prerequisites
- Docker Desktop 4.x+
- Python 3.12+
- Node.js 20+
- PowerShell 7+

### Start Full Stack

```powershell
# Copy and configure environment
Copy-Item .env.example .env
# Edit .env — set POSTGRES_PASSWORD, JWT_SECRET_KEY

# Start everything (Temporal + PostgreSQL + API + Workers + Frontend)
.\manage.ps1 start

# Temporal Web UI → http://localhost:8233
# API → http://localhost:8000/api/docs
# Dashboard → http://localhost:3000
```

### Start Temporal Only (for development)

```powershell
docker compose -f infra/docker-compose.temporal.yml up -d
```

### Run Tests

```powershell
.\manage.ps1 test              # All tests
.\manage.ps1 test:backend      # Backend unit tests
.\manage.ps1 test:gmaps        # gmaps-scraper tests
.\manage.ps1 test:activities   # Temporal activity tests
```

### Live Discovery search

```powershell
python -m packages.infrastructure.migration_manager   # applies migrations up to 018
python scripts/data/fetch_census_geo.py               # Census geography for location parsing
python -m uvicorn packages.api.main:app --host 127.0.0.1 --port 8000
cd apps/customer-portal; npm run dev                   # then open http://localhost:3000/search
cd apps/admin-portal; npm run dev                      # separate shell, http://localhost:3001/orchestration
```

Sources, API, test command and architecture: [ARCHITECTURE.md](ARCHITECTURE.md) and [API.md](API.md).

## Autonomous AI layer

* **LLM**: Groq (openai/gpt-oss-120b) by default, AWS Bedrock and Ollama supported, chosen with LLM_PROVIDER
  and LLM_FALLBACK_CHAIN. Code: packages/infrastructure/llm/.
* **API keys**: add them in the dashboard under **AI Keys** (encrypted, rotated automatically, no restart).
  AWS Secrets Manager and environment variables are also read. Code: packages/infrastructure/key_vault/.
* **Deep place data**: details, services, address, contacts, people and all reviews for Google Maps places,
  stored in staging_dataextraction.place_*. Start with POST /api/v1/places/extract.
* **Autonomy planner**: every 15 minutes the planner decides which allowed workflows to start. It defaults to dry-run mode (`PLANNER_DRY_RUN=true`) when unset.
* Setup, operations, and runbooks: [DEPLOYMENT.md](DEPLOYMENT.md) and [docs/operations/runbook.md](docs/operations/runbook.md).

## Task queues

The platform defines eight agent task queues in `packages/temporal/config.py` (`registry-ingestion-queue`,
`geospatial-domain-queue`, `website-intelligence-queue`, `identity-clustering-queue`, `email-enrichment-queue`,
`executive-contact-queue`, `governance-quality-queue`, and `search-persistence-queue`). Older per-source queues
(`federal-ingestion`, `gmaps-extraction`, `osm-extraction`, `storage-ops`) map to these worker pools.

---

## Data Sources

| Source | Type | Scraper | Schedule |
|:-------|:-----|:--------|:---------|
| CMS NPI | Federal registry | `fetch_cms_npi.py` | Daily (incremental) |
| SEC EDGAR | Financial filings | `fetch_sec_edgar.py` | Daily (incremental) |
| FDIC | Bank registry | `fetch_fdic.py` | Daily (incremental) |
| USASpending | Federal contracts | `fetch_usaspending.py` | Daily (incremental) |
| ProPublica | Nonprofit data | `fetch_propublica.py` | Daily (incremental) |
| SAM.gov | Government contractors | `fetch_sam_gov.py` | Daily (incremental) |
| Google Maps | Local businesses | `gmaps_scraper/` | Weekly |
| OpenStreetMap | Geographic data | `open_map/` | Monthly |

---

## Temporal Workflows

| Workflow | Purpose | Task Queue |
|:---------|:--------|:-----------|
| `FederalIngestionWorkflow` | Runs all 6 federal scrapers sequentially | `federal-ingestion` |
| `GMapsExtractionWorkflow` | Runs gmaps 3-phase pipeline (collect → verify → crawl) | `gmaps-extraction` |
| `OSMStateWorkflow` | Runs OSM quadtree extraction per state | `osm-extraction` |
| `LeadEnrichmentWorkflow` | Normalize → dedup → validate → build leads | `data-pipeline` |
| `DLQReplayWorkflow` | Retries dead-letter queue records in batches | `storage-ops` |
| `MasterOrchestrationWorkflow` | Top-level Saga coordinating all above | `federal-ingestion` |

All workflows support **Signal** (pause/resume/cancel) and **Query** (live status) operations via the API.

---

## AI Agents & Supervisors

| Component | Module | Role | Cycle |
|:----------|:-------|:-----|:------|
| `AutonomyPlannerAgent` | `packages/agents/orchestration_agents/autonomy_planner.py` | LLM/deterministic planner with guardrails (dry-run by default) | 15 min |
| `PipelineCoordinatorAgent` | `packages/agents/orchestration_agents/pipeline_coordinator.py` | Auto-chains downstream workflows on completion | 5 min |
| `FederalExtractionAgent` | `packages/agents/extraction_agents/federal_extraction_agent.py` | Decides incremental vs full refresh per source | On demand |
| `QualityMonitor` | `packages/supervisor/quality_monitor.py` | Monitors DLQ, triggers replay on `governance-quality-queue` or alerts | 5 min |
| `ResourceMonitor` | `packages/supervisor/resource_monitor.py` | Monitors DB pool utilization (throttle warning 85%, pause 95%) | 60 sec |

---

## Contributing

See [DEVELOPMENT.md](DEVELOPMENT.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

Key rules:
1. **Never modify scraper business logic** — only activity wrapper files may change
2. All PRs require passing the test suite
3. New scrapers must be added as Temporal Activities with corresponding tests

---

## License

Internal proprietary software. All rights reserved.

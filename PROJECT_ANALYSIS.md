# DataExtraction Project Analysis

**Last Updated:** 2026-12-16  
**Project Version:** 2.0.0  
**Status:** Production-grade monorepo in active development

---

## Executive Summary

**DataExtraction** is an enterprise-grade B2B data extraction and autonomous orchestration platform built as a production monorepo. It consolidates multi-source web scraping (federal registries, Google Maps, OpenStreetMap), Temporal-based durable workflow orchestration, AI agent-driven pipeline management, and dual Next.js portal frontends into a unified system.

The platform is **not a proof-of-concept** — it enforces strict engineering discipline through documented architectural boundaries, evidence-based decision-making, security controls, and mandatory code review processes.

---

## Project Structure & Scope

### Technology Stack

| Component | Technology | Version |
|-----------|-----------|---------|
| **Backend** | FastAPI | Python 3.12+ |
| **Orchestration** | Temporal Server | On-premises |
| **Frontend** | Next.js (App Router) | 15/16 |
| **Database** | PostgreSQL + PostGIS | 16 |
| **Object Storage** | S3/MinIO (lakehouse) | Parquet |
| **Search** | OpenSearch | CDC sync via Postgres |
| **AI Runtime** | Groq (default), AWS Bedrock, Ollama | LLM-agnostic |
| **Package Manager** | pnpm (Node), setuptools (Python) | — |

### Directory Layout

```
DataExtraction/
├── packages/
│   ├── scrapers/
│   │   ├── mexico/           # Mexico registry & marketplace scrapers
│   │   ├── us_enrichment/    # US federal, nonprofit, contractor registries
│   │   ├── federal/          # (archived) Historic federal registry scrapers
│   │   ├── google_maps/      # Google Maps 4-quadrant spatial tiling
│   │   └── open_map/         # OpenStreetMap state-level extraction
│   ├── temporal/
│   │   ├── workflows/        # Saga orchestration workflows
│   │   ├── activities/       # Thin wrappers around scrapers
│   │   ├── workers/          # Worker process launchers
│   │   └── config.py         # Task queue definitions & schedules
│   ├── api/
│   │   ├── routers/          # FastAPI route handlers
│   │   ├── models/           # Pydantic schemas
│   │   └── main.py           # FastAPI app entry
│   ├── domain/               # Business logic (normalization, scoring, rules)
│   ├── pipeline/             # Data transformation DAGs (UNTOUCHED)
│   ├── enrichment/           # Lead enrichment and contact intelligence
│   ├── leadintel/            # Lead building and scoring
│   ├── discovery/            # Live multi-source discovery layer
│   ├── infrastructure/
│   │   ├── migrations/       # Database schema migrations (23+ applied)
│   │   ├── storage_lakehouse.py    # Parquet/S3 object store
│   │   ├── opensearch_cdc_sync.py  # CDC synchronization
│   │   ├── llm/              # LLM provider abstraction
│   │   └── key_vault/        # Encrypted credential management
│   └── agents/               # AI agent implementations (Groq, Claude, etc.)
├── apps/
│   ├── customer-portal/      # Customer search, intelligence, exports (Next.js)
│   └── admin-portal/         # Operations, orchestration, AI keys (Next.js)
├── infra/
│   ├── docker-compose.yml    # Full-stack local dev
│   ├── docker-compose.temporal.yml  # Temporal-only dev
│   ├── Dockerfile            # Production API & worker images
│   └── nginx.conf            # Reverse proxy config
├── docs/
│   ├── adr/                  # Architecture Decision Records (13 ADRs)
│   ├── operations/           # Runbooks and operations guides
│   └── [ARCHITECTURE.md, API.md, DATABASE.md, DEPLOYMENT.md, etc.]
├── scripts/
│   ├── data/                 # Data fetching, census geo, migrations
│   └── ops/                  # Operational utilities
├── tests/
│   ├── unit/                 # Unit tests (backend packages)
│   ├── integration/          # Integration tests (scrapers, DB)
│   └── e2e/                  # End-to-end (Portal + API + Temporal)
├── AGENTS.md                 # Canonical AI coding guidelines
├── ARCHITECTURE.md           # Architecture documentation
├── CONTRIBUTING.md           # Team model, PR rules, review process
├── DEVELOPMENT.md            # Coding standards, workflows
├── SECURITY.md               # Security requirements
├── CLAUDE.md                 # AI agent instructions wrapper
├── TASKS.md                  # Task board and ownership tracking
└── pyproject.toml            # Python build config (Ruff, MyPy, Pytest)
```

---

## Core Architecture

### High-Level Data Flow

```
NextJS Portal (Customer/Admin)
    ↓
FastAPI Backend (packages/api/)
    ├─→ Direct Search (Company/People)
    ├─→ Live Discovery API (packages/discovery/)
    └─→ Orchestration API (Temporal workflows)
         ↓
    Temporal Server (Durable Workflows)
         ├─→ Workflow: FederalIngestion (registry crawlers)
         ├─→ Workflow: GMapsExtraction (spatial tile scraping)
         ├─→ Workflow: OSMState (geographic harvesting)
         ├─→ Workflow: LeadEnrichment (normalize → dedup → enrich)
         └─→ Workflow: MasterOrchestration (saga coordinator)
              ↓
         Temporal Workers (packages/temporal/workers/)
              ├─→ federal-worker
              ├─→ gmaps-worker
              ├─→ osm-worker
              ├─→ pipeline-worker
              └─→ [8 specialized domain queues]
                   ↓
              Scrapers (packages/scrapers/*/)
                   ├─→ Mexico registries & marketplaces
                   ├─→ US federal registries (CMS NPI, SEC EDGAR, FDIC, SAM.gov)
                   ├─→ Google Maps (zero-cost 4-quadrant spatial tiling)
                   └─→ OpenStreetMap (state-level geographic extraction)
                        ↓
              Data Processing (packages/domain/, packages/pipeline/)
                   ├─→ Normalization (canonicalize names, addresses, contacts)
                   ├─→ Deduplication (record linkage with Splink)
                   ├─→ Entity Resolution (graph-based identity clustering)
                   ├─→ Quality Scoring (Bayesian confidence models)
                   └─→ Master Record Generation
                        ↓
PostgreSQL + PostGIS + OpenSearch
         ↓
Lakehouse / S3 Object Store (Parquet)
```

### Documented Architectural Boundaries

The repository enforces strict module boundaries:

| Boundary | Responsibility | Location |
|----------|-----------------|----------|
| **API Layer** | HTTP routing, auth, input validation | `packages/api/` |
| **Temporal Orchestration** | Workflow state machine, saga coordination, deterministic execution | `packages/temporal/` |
| **Data Processing** | Scraping, normalization, deduplication, enrichment | `packages/domain/`, `packages/pipeline/`, `packages/scrapers/` |
| **Persistence** | Schema management, migrations, indexed queries | `packages/infrastructure/` |
| **Frontend (Customer)** | Search UI, live discovery, exports, chat | `apps/customer-portal/` |
| **Frontend (Admin)** | Orchestration monitoring, AI key management, ops | `apps/admin-portal/` |

**Moving responsibilities across boundaries requires explicit refactoring scope and ADR review.**

---

## Data Sources & Extraction Capabilities

### Federal Registries (US)

| Registry | Scraper | Update Frequency | Records | Use Case |
|----------|---------|------------------|---------|----------|
| CMS NPI | `fetch_cms_npi.py` | Daily (incremental) | 10M+ healthcare providers | Doctor/specialist lookup |
| SEC EDGAR | `fetch_sec_edgar.py` | Daily (incremental) | 50K+ public companies | Public company financials |
| FDIC | `fetch_fdic.py` | Daily (incremental) | 4K+ institutions | Bank/credit union data |
| USASpending | `fetch_usaspending.py` | Daily (incremental) | 1M+ contracts | Government contractor lookup |
| ProPublica | `fetch_propublica.py` | Daily (incremental) | 2M+ nonprofits | Nonprofit intelligence |
| SAM.gov | `fetch_sam_gov.py` | Daily (incremental) | 500K+ contractors | Federal supplier data |

### Mexico Registries & Marketplaces

| Source | Scraper | Type | Coverage |
|--------|---------|------|----------|
| DENUE | `denue.py` / `denue_api.py` | Business registry | 4M+ business establishments |
| SIEM | `siem.py` | Economic entity registry | Official business records |
| SAT | `sat.py` | Tax authority registry | Registered taxpayers |
| Supplier Registry | `supplier_registry.py` | Government suppliers | Federal contract suppliers |
| Mexico Directory Data | `mexico_directory_data.py` | Aggregated directory | Business listings |
| Marketplaces | `canacintra.py`, `cosmos.py`, `quiminet.py`, `amcham.py`, `seccion_amarilla.py` | Web scrapers | Industry associations, directories |

### Geospatial Data

| Source | Scraper | Coverage | Method |
|--------|---------|----------|--------|
| Google Maps | `gmaps_scraper/` | Global; zero external API cost | 4-quadrant spatial tiling (Z-order curve) |
| OpenStreetMap | `open_map/` | State-level US coverage | Quadtree tile extraction w/ circuit-breaker |

---

## Temporal Workflows & Orchestration

### Primary Workflows

| Workflow | Purpose | Task Queue | Dependencies | Schedule |
|----------|---------|-----------|---------------|----------|
| **FederalIngestionWorkflow** | Runs all 6 US federal scrapers sequentially | `registry-ingestion-queue` | Deterministic history | Daily (5 AM UTC) |
| **GMapsExtractionWorkflow** | 3-phase pipeline: collect → verify → crawl | `geospatial-domain-queue` | State-based progress | Weekly |
| **OSMStateWorkflow** | Per-state OpenStreetMap quadtree extraction | `geospatial-domain-queue` | Bounded parallelism | Monthly |
| **LeadEnrichmentWorkflow** | Normalize → dedup → validate → build leads | `data-pipeline-queue` | On completion of ingestion | Daily |
| **DLQReplayWorkflow** | Retries dead-letter queue records in batches | `search-persistence-queue` | Error-driven | On demand + periodic |
| **MasterOrchestrationWorkflow** | Top-level saga coordinating all above | `registry-ingestion-queue` | Signal/Query support | Scheduled + on-demand |

### Worker Pools (8 Specialized Task Queues)

```
registry-ingestion-queue        → Federal registry ingestion
geospatial-domain-queue         → Maps & geospatial extraction
website-intelligence-queue      → Web scraping & enrichment
identity-clustering-queue       → Entity resolution & deduplication
email-enrichment-queue          → Email validation & discovery
executive-contact-queue         → Executive search & contact data
governance-quality-queue        → Quality scoring & data governance
search-persistence-queue        → Search index sync & storage ops
```

### Workflow Features

- **Signals:** Pause/Resume/Cancel via API (`/api/orchestration/{id}/signal`)
- **Queries:** Live status polling (`/api/orchestration/{id}/status`)
- **Retries:** Explicit retry/backoff per activity
- **Heartbeats:** Long-running activities emit heartbeats to prevent timeout
- **Determinism:** Workflow code remains replay-compatible with historical executions

---

## AI Agent Capabilities

### Autonomous Agents

| Agent | Role | Cycle | Decision Logic |
|-------|------|-------|-----------------|
| **DataQualityAgent** | Monitors DLQ, triggers auto-replay or alerts | 5 min | Rule-based: retry count, error pattern |
| **PipelineCoordinatorAgent** | Auto-chains downstream workflows | 5 min | DAG: on-completion triggers |
| **ResourceManagerAgent** | Throttles workers when DB pool > 85% | 5 min | Resource monitoring & signal-based backoff |
| **FederalExtractionAgent** | Decides incremental vs full refresh | On demand | Historical delta + change detection |
| **AlertAgent** | Emits Sentry/Slack alerts | Event-driven | Error threshold + escalation rules |

### LLM Integration

- **Default Provider:** Groq (`openai/gpt-oss-120b`)
- **Fallback Chain:** AWS Bedrock, Ollama
- **Configuration:** `LLM_PROVIDER`, `LLM_FALLBACK_CHAIN` environment variables
- **API Key Management:** Dashboard UI with encrypted rotation (no restart required)
- **Code Location:** `packages/infrastructure/llm/`, `packages/infrastructure/key_vault/`

### Chat & Search

- **Live Discovery Search:** Multi-source ranked results with streaming
- **Conversational Search:** `POST /api/v1/chat/sessions` with context retention
- **Deep Place Data:** Google Maps place extraction with reviews, services, contacts, people
- **Streaming:** Server-Sent Events for real-time result delivery

---

## Data Persistence & Analytics

### Database Schema

**PostgreSQL 16 + PostGIS:**
- 23+ migrations (applied sequentially)
- Schemas: raw, staging, knowledge graph (master), discovery/chat, operations
- Full-text search indices
- Geospatial indices (PostGIS)
- Partitioning for large tables (time-based, range-based)

**Key Tables:**
- `raw_*` — Unprocessed scraper output (federal, maps, osm)
- `staging_*` — Normalized, deduplicated records
- `master_*` — Golden records (companies, people, entities)
- `discovery_*` — Search cache, live query results
- `place_details`, `place_services`, `place_reviews`, `place_contacts` — Google Maps deep data

### Lakehouse / Object Storage

- **Format:** Parquet (columnar, compressed, partitioned)
- **Backends:** MinIO (local dev), Amazon S3 (production)
- **Configuration:** `packages/infrastructure/storage_lakehouse.py`
- **Publication:** Outbox pattern for CDC

### Search Synchronization

**OpenSearch CDC Sync** (`packages/infrastructure/opensearch_cdc_sync.py`):
- Captures PostgreSQL changes (insertion/update/deletion)
- Publishes to OpenSearch indices
- Eventual consistency model
- Configurable batch size & flush interval

---

## Frontend Architecture

### Customer Portal (`apps/customer-portal/`)

**Key Features:**
- Company/people search with filtering
- Live discovery with streaming results
- Export to CSV/JSON
- Chat-based search interface
- Saved searches and alerts

**Tech:** Next.js 16 App Router, TypeScript, Tailwind CSS  
**API Client:** `src/lib/api.ts`

### Admin Portal (`apps/admin-portal/`)

**Key Features:**
- Orchestration dashboard (workflow status, history, signals)
- AI key management (Groq, Bedrock, Ollama)
- Data quality monitoring (DLQ, replay)
- Scraper health & schedule management
- Operations runbooks

**Tech:** Next.js 16 App Router, TypeScript, Tailwind CSS  
**API Client:** `src/lib/api.ts`

**Note:** Shared generated API contracts remain target-state; portals currently maintain independent client stubs.

---

## Engineering Discipline & Quality

### Code Review & Team Model

- **Team Size:** 2 primary developers + periodic Senior Solution Architect
- **PR Model:** One owner + one reviewer (never merge own code)
- **AI-Generated Code:** Reviewed exactly like human code; author must understand logic, failure modes, performance
- **Approval Criteria:**
  - Required CI passed
  - Reviewer approval
  - Database migration reviewed (if applicable)
  - Security concerns resolved
  - Documentation updated

### Architecture Decision Records (ADRs)

**Requires ADR when introducing/replacing:**
- Database, search engine, orchestration system
- Cloud service or deployment topology
- Authentication model or major data contract
- Major repository boundary or cross-stage ownership rule

**Current ADRs (13 total):**
- 0001: Repository baseline architecture
- 0002: AI agent shared source-of-truth (this file: AGENTS.md)
- 0003: DuckDB lakehouse storage
- 0004: PostgreSQL-native search
- 0005: Controlled publication (outbox pattern)
- 0006: CloudFront static hosting
- 0007: Common worker runtime
- 0008: Shared package boundaries
- 0009: Centralized testing strategy
- 0010: Dependency-aware CI

### Evidence-First Rule

**Before making a claim about the codebase:**
- Inspect the relevant code/configuration
- State what is known, unknown, and which files must be checked
- Do not invent features, routes, schemas, queues, services, or configuration keys

### Mandatory Reading Order (Before Modifying Code)

1. **AGENTS.md** ← Canonical shared source of truth
2. **ARCHITECTURE.md** ← System structure
3. **DEVELOPMENT.md** ← Coding standards & workflows
4. **CONTRIBUTING.md** ← Team model & PR rules
5. **SECURITY.md** ← Security requirements
6. **Relevant ADRs** (`docs/adr/*.md`)
7. **Relevant module code & tests**

---

## Security & Access Control

### Secrets Management

**Never commit to source:**
- Passwords, API keys, tokens, private keys
- Cloud credentials, DB credentials
- SMTP credentials, encryption keys

**Credential Storage:**
- Key Vault abstraction (`packages/infrastructure/key_vault/`)
- AWS Secrets Manager integration
- Environment variables (dev/test only)
- Dashboard API key rotation (no restart required)

### Authentication

- **Algorithm:** JWT (JSON Web Tokens)
- **Hashing:** bcrypt with documented fallback
- **Routes:** `/api/auth/register`, `/api/auth/login`, `/api/auth/me`, `/api/auth/logout`
- **Token Claims:** `exp`, `sub`, `workspace`, `is_admin` (boolean for admin privileges)
- **Workspace Claim Integrity:** Signed tokens must contain expiration, subject, and non-blank workspace identifier
- **Invalid/Expired Tokens:** Always return 401 (including local operator mode)
- **Fallback:** Absent token may use configured operator fallback (non-production only)

**Production Safety Checklist:**
- Token storage mechanism (httpOnly, Secure flags)
- Expiry behavior (short-lived access + refresh patterns)
- Logout/revocation
- Tenant isolation in token claims

### Authorization

- Authentication ≠ Authorization
- Protected endpoints must validate: identity, role/permission, tenant/data scope
- Not yet fully durable (identity provider + RBAC remain release blockers)

### Data Protection

**Logging & Telemetry:**
- Avoid logging full protected PII (email, phone, tokens, credentials)
- Apply data minimization in logs and traces
- Scraping/external requests: prevent SSRF, unsafe redirects, unbounded downloads

**Scraper Security:**
- Protect against malicious HTML/content from sources
- Avoid credential leakage in URLs/logs
- Bounded concurrency & explicit timeouts
- Preserve source provenance

---

## Deployment & Infrastructure

### Local Development

```powershell
# Full stack startup
.\manage.ps1 start

# Temporal-only
docker compose -f infra/docker-compose.temporal.yml up -d

# API server
python -m uvicorn packages.api.main:app --host 127.0.0.1 --port 8000

# Customer portal
cd apps/customer-portal; npm run dev    # → http://localhost:3000

# Admin portal
cd apps/admin-portal; npm run dev       # → http://localhost:3001
```

### Services & Ports

| Service | Port | URL |
|---------|------|-----|
| Temporal Web UI | 8233 | http://localhost:8233 |
| FastAPI (Swagger) | 8000 | http://localhost:8000/api/docs |
| Customer Portal | 3000 | http://localhost:3000 |
| Admin Portal | 3001 | http://localhost:3001 |
| PostgreSQL | 5432 | (internal) |
| OpenSearch | 9200 | (internal) |
| Temporal Server | 7233 | (gRPC) |

### Configuration

**Environment Variables:**
- Defined in `.env` (never committed; use `.env.example` for documentation)
- Production values from: AWS Secrets Manager, environment (serverless), config management
- LLM Provider: `LLM_PROVIDER` (groq/bedrock/ollama), `LLM_FALLBACK_CHAIN`
- Database: `POSTGRES_HOST`, `POSTGRES_PASSWORD`, `POSTGRES_DB`
- JWT: `JWT_SECRET_KEY`

### Deployment Topology

- **Development:** Local docker-compose (all services on one machine)
- **Staging/Production:** Kubernetes-ready (Dockerfile in `infra/`)
- **API Workers:** Horizontal scaling via Temporal worker pool
- **Reverse Proxy:** nginx (config in `infra/nginx.conf`)
- **Static Assets:** CloudFront (ADR-0006)

---

## Testing Strategy

### Test Structure

```
tests/
├── unit/            # Backend package unit tests
├── integration/     # Scraper, DB, API integration tests
└── e2e/             # Portal + API + Temporal end-to-end
```

### Test Commands

```powershell
.\manage.ps1 test                  # All tests
.\manage.ps1 test:backend          # Backend unit tests
.\manage.ps1 test:gmaps            # gmaps-scraper tests
.\manage.ps1 test:activities       # Temporal activity tests
```

### Testing Requirements

**Before PR merge:**
- Lint: `ruff check`
- Format: `ruff format`
- Type check: `mypy`
- Unit tests: pytest
- Integration tests: affected modules
- Build check: package builds without errors
- API contract tests (if applicable)

### CI/CD Workflows

- **Backend CI:** Python lint, type check, unit/integration tests
- **Frontend CI:** TypeScript, ESLint, unit tests
- **Security CI:** Dependency scanning, SAST
- **Dependency-Aware CI:** Only test affected packages (ADR-0010)

---

## Known Architectural Decisions & Constraints

### Database

- **PostgreSQL 16 + PostGIS** (not MySQL, not NoSQL)
- **Incremental migrations** (never manual schema changes)
- **Backward compatibility** expected for schema (e.g., deprecate-then-remove)
- **No unbounded full-table scans** in request paths
- **Transactions** for critical multi-write operations
- **Index impact** must be validated on large tables

### Temporal Orchestration

- **Deterministic workflows** (no inline I/O, HTTP calls, DB queries inside workflows)
- **Activities** wrap external operations (scrapers, API calls, storage)
- **Large payloads:** Use identifiers/references instead of inline data
- **Retry behavior:** Explicit, not magical
- **Long-running activities:** Use heartbeats to prevent timeout
- **Workflow replay safety:** Code changes must maintain compatibility with historical runs
- **Single workflow engine** (no second orchestration system without architecture approval)

### Scraping / Discovery

- **Source-specific logic** in dedicated adapters (e.g., `scrapers/mexico/connectors/denue.py`)
- **Shared scraper infrastructure** in common modules
- **Bounded concurrency** (resource limiting, backoff)
- **Explicit timeouts** (no hanging requests)
- **Source provenance** preserved in metadata
- **No silent data loss** (all errors logged or alertable)
- **Retry/backoff only where safe** (idempotent operations; never retry mutations without review)

### APIs

- **Backward compatibility** (breaking changes require explicit task + communication)
- **Input validation** (Pydantic schemas, type hints)
- **Authentication enforcement** on protected routes
- **Response schema stability** (document in API.md)
- **Error handling** (clear error codes, helpful messages)

### Search & Analytics

- **OpenSearch via CDC** (not full-text search in every query)
- **PostgreSQL native search** as future alternative (ADR-0004)
- **Eventual consistency** between DB and search index

### Infrastructure

- **12-factor app** (config from environment, secrets from vault)
- **Health checks** on all long-running services
- **Rate limiting** where applicable
- **Circuit breakers** for external dependencies (maps, registries)
- **Observability:** Logs, metrics, traces (vendor TBD)

---

## Risks & Technical Debt

### Known Release Blockers

1. **Durable Identity Provider** — Current JWT system is non-production auth (needs Okta, Cognito, or equivalent)
2. **Durable RBAC** — No multi-tenant role-based access control (workspace isolation is placeholder)
3. **Search Architecture** — OpenSearch CDC sync is eventual consistency; consider PostgreSQL-native fulltext as alternative
4. **Static Export & Shared Contracts** — Portals have independent API clients; target: shared generated Pydantic + OpenAPI

### Technical Debt

| Item | Impact | Status |
|------|--------|--------|
| Scraper error recovery | Partial automatic retry; manual replay for complex failures | In-progress (DLQReplayWorkflow) |
| Mexico scraper coverage | Marketplace scrapers in `/archive/dead_code`; rebuild vs. deprecate? | Design review pending |
| Splink-based deduplication | Powerful but computationally expensive; scaling unknown | Benchmarking pending |
| Resource throttling | ResourceManagerAgent monitors DB pool but doesn't yet auto-pause workflows | Partial implementation |
| Monitoring/alerting | AlertAgent exists; centralized observability (Datadog, New Relic) not documented | Pending infrastructure spec |

---

## Module Dependencies & Import Hierarchy

### Core Dependencies

```
packages/api/
  ├─→ packages/domain/        (business logic)
  ├─→ packages/discovery/     (live search)
  ├─→ packages/infrastructure/ (config, DB, LLM)
  └─→ packages/temporal/      (orchestration API)

packages/temporal/
  ├─→ packages/domain/
  ├─→ packages/scrapers/
  └─→ packages/infrastructure/

packages/discovery/
  ├─→ packages/domain/
  ├─→ packages/infrastructure/
  └─→ packages/enrichment/

packages/scrapers/
  └─→ packages/infrastructure/ (logging, config)

packages/domain/, packages/pipeline/
  └─→ packages/infrastructure/

apps/customer-portal/, apps/admin-portal/
  └─→ packages/api/           (via HTTP client)
```

### No Circular Dependencies

- Code review enforces strict DAG
- Do not add new cross-module imports without architecture review

---

## Getting Started for Developers

### New Developer Onboarding

1. **Clone & Setup**
   ```bash
   git clone https://github.com/[org]/DataExtraction.git
   cd DataExtraction
   cp .env.example .env
   # Edit .env: POSTGRES_PASSWORD, JWT_SECRET_KEY
   ```

2. **Read Documentation** (in order)
   - README.md (overview)
   - AGENTS.md (this document)
   - ARCHITECTURE.md (system design)
   - DEVELOPMENT.md (coding standards)
   - Relevant ADRs

3. **Start Local Stack**
   ```powershell
   .\manage.ps1 start
   # Wait for Temporal, Postgres, API, workers to start
   ```

4. **Verify**
   - Temporal UI: http://localhost:8233
   - API Swagger: http://localhost:8000/api/docs
   - Portal: http://localhost:3000

5. **Pick a Task**
   - Check TASKS.md for open work
   - Claim task + create feature branch
   - Define change boundary (use template in AGENTS.md)
   - Ask AI agent to inspect before editing

### Key Files to Master

| File | Purpose |
|------|---------|
| AGENTS.md | AI coding guidelines (this file) |
| ARCHITECTURE.md | System structure & components |
| DEVELOPMENT.md | Coding standards, testing, Temporal rules |
| CONTRIBUTING.md | PR process, team model, review requirements |
| SECURITY.md | Secret handling, auth, data protection |
| docs/adr/README.md | ADR overview & decision process |

---

## Project Health Metrics

### Codebase Statistics

| Metric | Value | Notes |
|--------|-------|-------|
| Primary Language | Python 3.12+ | FastAPI, Temporal, scrapers |
| Secondary Language | TypeScript | Next.js portals |
| Packages | 15+ | Well-defined boundaries |
| Schemas | 23+ migrations | PostgreSQL growth history |
| ADRs | 13 | Documented decisions |
| Test Coverage | Partial | Unit > integration > e2e |
| CI/CD | GitHub Actions | Backend, Frontend, Security workflows |
| Linting | Ruff (Python), ESLint (TS) | Automated enforcement |
| Type Checking | MyPy (Python), TSC (TS) | Catch-all for type errors |

### Development Cadence

- **Release Cycle:** Biweekly sprints (assumed)
- **Code Review:** Every PR reviewed by second developer
- **Deployment:** Staging → Production (manual promotion)
- **On-Call:** TBD (not documented)

---

## Glossary & Key Terms

| Term | Definition |
|------|-----------|
| **Saga** | Distributed transaction pattern across Temporal workflows |
| **Activity** | Durable-safe function wrapper around side effects (I/O, DB, etc.) |
| **Workflow** | Deterministic orchestration logic (control flow, retries, signals) |
| **Task Queue** | Named queue for assigning work to worker pools |
| **Worker** | Long-running process that polls a task queue and executes activities |
| **DLQ** | Dead-Letter Queue; holds failed activities for replay analysis |
| **CDC** | Change Data Capture; tracks PostgreSQL mutations for downstream sync |
| **Lakehouse** | Parquet object store (S3/MinIO) with metadata management |
| **Canonical Record** | Normalized, deduplicated, highest-confidence entity |
| **Master Record** | Golden source of truth for a business entity |
| **Splink** | Probabilistic record linkage library (deduplication) |
| **PostGIS** | PostgreSQL geospatial extension (spatial indices, functions) |
| **MCP** | Model Context Protocol (AI tool integration standard) |

---

## Contact & Governance

### Project Leadership

- **Owner:** [Organization/Team]
- **Architects:** Senior Solution Architect (periodic review)
- **Developers:** 2 primary + AI agents (Claude, Gemini)
- **On-Call:** [TBD]

### Decision Escalation

- **Minor (feature/bugfix):** Developer pair review
- **Architecture (new DB, auth, service):** ADR + architect approval
- **Security:** Security-focused review mandatory
- **Breaking change:** Cross-team communication + migration plan

### Documentation Responsibility

- **Code changes:** Developer updates relevant docs (API.md, DATABASE.md, ADR)
- **Architecture changes:** New or updated ADR before implementation
- **Operations changes:** Updates to DEPLOYMENT.md or ops runbooks

---

## Appendix: Template for Code Changes

### Pre-Implementation Checklist

```markdown
## Task
[What problem does this solve?]

## Affected Files
- packages/X/module.py
- tests/unit/test_module.py
- docs/adr/XXXX.md (if applicable)

## Architecture Impact
[Does this cross module boundaries? Change contracts? New dependencies?]

## Database Impact
[New migrations? Schema changes? Index changes?]

## API/Contract Impact
[New endpoints? Breaking changes? Response schema changes?]

## Security Impact
[Credentials? PII? Authorization? Rate limiting?]

## Tests Required
- Unit tests: [specific test cases]
- Integration tests: [affected integrations]
- E2E tests: [portal flows]

## Success Criteria
1. Code passes lint/format/type-check
2. Tests pass (unit + integration)
3. Database migration succeeds & rollback tested
4. API contract reviewed
5. Security checklist passed
6. Documentation updated
7. Second developer reviews + approves
```

---

**Document Version:** 2.0 (2026-12-16)  
**Next Review:** 2026-12-23 (or upon major architecture change)  
**Maintainer:** Development Team + Architecture Review

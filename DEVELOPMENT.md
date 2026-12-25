# Development Guide

## Goal

Provide a consistent local-development and coding workflow for two developers using different AI coding agents.

## Before Starting Work

1. Check `TASKS.md`.
2. Claim the task.
3. Create a feature/bugfix/refactor branch.
4. Read relevant docs and code.
5. Define the change boundary.
6. Ask the AI agent to inspect before editing.

## Coding Standards

### Python

- Follow the repository's configured Python version.
- Follow formatter/linter/type-checker settings from `pyproject.toml`.
- Prefer typed public interfaces.
- Avoid large multi-responsibility functions.
- Use explicit error types where appropriate.
- Keep I/O at boundaries.
- Avoid hidden global state.

### TypeScript / Next.js

- Follow current ESLint/TypeScript settings.
- Prefer typed API models.
- Keep API calls centralized in existing client abstractions.
- Avoid duplicating backend domain logic in the UI.
- Handle loading, error, empty, and partial-result states explicitly.

## Repository Discipline

Do not create new folders merely because an AI agent prefers a different structure.

Use the current repository organization unless the task is an approved refactor.

## External Integrations

All external integrations should have:

- timeout behavior,
- retry policy,
- rate-limit handling,
- error translation,
- test doubles/fixtures where practical.

## Database Changes

Before changing schema:

- inspect current migrations,
- identify owning schema,
- check affected queries,
- consider rollback,
- consider index/locking cost,
- add migration tests where available.

## Temporal Development

Workflow code should be deterministic.

Do not perform direct:

- HTTP calls,
- database queries,
- object storage operations,
- LLM calls

inside workflows unless the existing framework explicitly wraps them in a deterministic-safe abstraction. Prefer activities.

## Scraper Development

Every scraper/source adapter should define:

- source identifier,
- input contract,
- output contract,
- timeout,
- retry/backoff behavior,
- pagination/continuation behavior,
- provenance metadata,
- stop/failure conditions.

## Environment Variables

Use `.env.example` as documentation only.

Never commit real `.env` files.

When adding an environment variable:

1. add it to the appropriate config model,
2. document it in `.env.example` if present,
3. document required/optional status,
4. update deployment documentation if production-relevant.

## AI-Assisted Workflow

Recommended prompt structure:

```text
Read AGENTS.md and relevant project docs.

Task:
Scope:
Allowed files:
Do not modify:
Acceptance criteria:
Tests required:
Architecture constraints:
```

Require the AI to explain the proposed approach before changing multiple modules.

## Local Verification

Before PR:

```text
- lint
- formatting check
- type check
- unit tests
- affected integration tests
- contract/API tests if applicable
- build check
```

Use exact repository commands from current tooling; do not invent commands if they are not configured.

## Canonical Local Startup and Shutdown

Two supported local modes exist. Do not mix ports (`5432` host PostgreSQL vs `5433` Compose PostgreSQL).

### Mode A: Full Stack via Docker Compose (requires Docker Desktop running)

```powershell
# Start infrastructure, API, 8 agent workers, and both portals
docker compose -f infra/docker-compose.yml up -d

# Check status / health
docker compose -f infra/docker-compose.yml ps

# Shutdown (preserves volumes)
docker compose -f infra/docker-compose.yml down
```

Note: `SearXNG` is currently a planned scaffold only (`services/discovery/.../searxng_client.py` is 1 line) and is **not** defined in `infra/docker-compose.yml`.

### Mode B: Native Windows Dev (host PostgreSQL `:5432` + bundled `bin/temporal.exe`)

```powershell
# 1. Verify host PostgreSQL is listening on 5432 (configured via POSTGRES_PORT in .env)
Test-NetConnection 127.0.0.1 -Port 5432

# 2. Start in-memory Temporal dev server (port 7233, UI 8233)
.\bin\temporal.exe server start-dev --port 7233 --ui-port 8233

# 3. Start API + workers + portals using the validated PowerShell launcher
.\start.ps1
# or manage individual agents via:
.\manage.ps1
```

Shutdown: Stop `start.ps1` / `manage.ps1` child processes (Ctrl+C or `Stop-Process`) and terminate `temporal.exe`. Both `start.ps1` and `manage.ps1` pass PowerShell AST syntax checks (0 parse errors).

## Controlled refactor local setup and qualification

- Use Python 3.12 and install the resolved root `requirements.txt` lock.
  Its editable direct dependency input is `requirements.in`. Regenerate with
  `uv pip compile requirements.in -o requirements.txt` and validate clean installs.
- Do not substitute laptop `.env` secrets or credentials into tracked files.
  The example uses a configurable Docker host API port `DEX_API_HOST_PORT=18000`;
  internal FastAPI port remains `8000`. If you select a different host port,
  update both portals' `NEXT_PUBLIC_API_URL` and rebuild. Copy each portal's
  `.env.example` to `.env.local` and set the real endpoint.
- New migration files 040/041 are **not applied** by this refactoring.
  Reconcile the local migration 039 first, verify existing ledger checksums,
  take a restore-tested backup, and qualify on an isolated copied database.
- The opt-in `tests/integration/test_controlled_refactor_postgres.py` test requires
  an explicit `DEX_REFACTOR_TEST_DSN` for a pre-provisioned disposable database
  whose name starts with `dex_refactor_test_`. Do not point it at the primary DB.
  It leaves test fixtures isolated for inspection and checks concurrent claims,
  stale-token fencing, and published tenant search.
- Use `node --experimental-strip-types --test packages/shared-ui/tests/api.test.mjs`
  for the frontend API security regression test.
- Do not deploy workflow changes until worker registration, recorded-history
  replay, claim-state migrations, and live Temporal acceptance pass.


### Stage 1 extensions (controlled consolidation)

Put deterministic selection and activity argument construction in
`packages/agents/stage_1_discovery`; put source-specific acquisition in integrations
and SQL persistence in database repositories. Temporal activity modules bind the
worker's configuration, heartbeat and connection dependencies, not independent
implementations. Keep existing workflow/activity names and scheduling inputs
compatible until historical replay is qualified.

Registry runner settings are supplied by ConfigManager. Optional defaults:
`FEDERAL_CMS_DEFAULT_LIMIT`, `FEDERAL_SEC_FORM_TYPES`,
`FEDERAL_SCRAPER_TIMEOUT_SECONDS`, `FEDERAL_SCRAPER_HEARTBEAT_SECONDS` and
`FEDERAL_SUBPROCESS_LOG_CHUNKS`. A registry execution is not successful without a
valid source-specific completion receipt; do not emit arbitrary raw stdout in a
workflow result. Database credentials must be configured on the worker, never in
durable bulk workflow inputs.

Google Maps source HTTP routing uses explicit scraper proxy settings rather than
ambient process proxy variables. Arbitrary website verification/crawling ignores
ambient proxy variables to preserve URL safety. `GMAPS_KEEP_RUN_SQLITE` controls
diagnostic retention of temporary Google Maps SQLite files (default false).
Use isolated, explicitly selected test PostgreSQL connections for qualification.

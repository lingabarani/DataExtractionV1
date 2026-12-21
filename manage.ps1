<#
.SYNOPSIS
    DataExtraction Unified Enterprise Management Script (PowerShell CLI)
    Provides automated commands for testing, building, backups, container orchestration,
    Temporal worker execution, and cache hygiene.

.EXAMPLE
    .\manage.ps1 test
    .\manage.ps1 test:backend
    .\manage.ps1 test:gmaps
    .\manage.ps1 test:osm
    .\manage.ps1 test:agents
    .\manage.ps1 typecheck
    .\manage.ps1 build
    .\manage.ps1 up
    .\manage.ps1 worker:federal
    .\manage.ps1 backup
#>

param (
    [Parameter(Position=0)]
    [ValidateSet(
        "test", "test:backend", "test:gmaps", "test:osm", "test:agents", "test:e2e", "test:ui",
        "typecheck", "build", "up", "down",
        "worker:federal", "worker:gmaps", "worker:osm", "worker:pipeline",
        "worker:registry", "worker:geospatial", "worker:identity", "worker:executive", "worker:governance", "worker:search",
        "db:migrate", "db:partitions", "search:sync", "backup", "backup:verify", "restore", "restore:verify", "restore:list",
        "clean", "status", "help"
    )]
    [string]$Command = "help"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Definition

# Resolve Python from workspace virtual environment if present
if (Test-Path (Join-Path $Root ".venv\Scripts\python.exe")) {
    $Python = Join-Path $Root ".venv\Scripts\python.exe"
} else {
    $Python = "python"
}

# Set Monorepo PYTHONPATH for all scraper packages
$GmapsSrc = Join-Path $Root "packages\scrapers\google_maps\src"
$env:PYTHONPATH = "$GmapsSrc;$Root"

switch ($Command) {
    "test" {
        $failedSuites = @()
        Write-Host "==> [1/5] Running backend unit tests..." -ForegroundColor Cyan
        & $Python -m unittest discover -s "tests/unit/backend" -p "test_phase*.py"
        if ($LASTEXITCODE -ne 0) { $failedSuites += "backend" }

        Write-Host "`n==> [2/5] Running Google Maps scraper tests..." -ForegroundColor Cyan
        & $Python -m pytest tests/unit/gmaps -q
        if ($LASTEXITCODE -ne 0) { $failedSuites += "gmaps" }

        Write-Host "`n==> [3/5] Running OpenMap engine tests..." -ForegroundColor Cyan
        & $Python -m unittest discover -s "tests/unit/osm" -p "test_*.py"
        if ($LASTEXITCODE -ne 0) { $failedSuites += "osm" }

        Write-Host "`n==> [4/5] Running Autonomous Agent tests..." -ForegroundColor Cyan
        & $Python -m unittest tests/integration/test_agent_behaviors.py
        if ($LASTEXITCODE -ne 0) { $failedSuites += "agents" }

        Write-Host "`n==> [5/5] Running End-to-End Pipeline & Saga tests..." -ForegroundColor Cyan
        & $Python -m pytest tests/e2e -q
        if ($LASTEXITCODE -ne 0) { $failedSuites += "e2e" }

        if ($failedSuites.Count -gt 0) {
            Write-Host "`n==> TEST SUITES FAILED: $($failedSuites -join ', ')" -ForegroundColor Red
            exit 1
        }
        Write-Host "`n==> ALL SELECTED DATAEXTRACTION TEST SUITES PASSED." -ForegroundColor Green
    }

    "test:backend" {
        Write-Host "==> Running Phase 1-6 backend unit tests..." -ForegroundColor Cyan
        & $Python -m unittest discover -s "tests/unit/backend" -p "test_phase*.py" -v
    }

    "test:gmaps" {
        Write-Host "==> Running Google Maps scraper test suite..." -ForegroundColor Cyan
        & $Python -m pytest tests/unit/gmaps -v
    }

    "test:osm" {
        Write-Host "==> Running OpenMap spatial engine tests..." -ForegroundColor Cyan
        & $Python -m unittest discover -s "tests/unit/osm" -p "test_*.py" -v
    }

    "test:agents" {
        Write-Host "==> Running autonomous agent behavior tests..." -ForegroundColor Cyan
        & $Python -m unittest tests/integration/test_agent_behaviors.py -v
    }

    "test:e2e" {
        Write-Host "==> Running End-to-End pipeline & saga integration tests..." -ForegroundColor Cyan
        & $Python -m pytest tests/e2e -v
    }

    "test:ui" {
        Write-Host "==> Running Playwright E2E UI automation tests..." -ForegroundColor Cyan
        $FrontendDir = Join-Path $Root "apps\customer-portal"
        $env:NODE_PATH = Join-Path $FrontendDir "node_modules"
        Push-Location $FrontendDir
        try {
            npx playwright test --config=../../tests/playwright/playwright.config.ts
        } finally {
            Pop-Location
        }
    }

    "typecheck" {
        Write-Host "==> Running frontend TypeScript typecheck..." -ForegroundColor Cyan
        foreach ($portal in @("customer-portal", "admin-portal")) {
            $FrontendDir = Join-Path $Root "apps\$portal"
            if (-not (Test-Path $FrontendDir)) { throw "Portal directory not found at $FrontendDir" }
            Push-Location $FrontendDir
            try { npm run typecheck; if ($LASTEXITCODE -ne 0) { throw "$portal typecheck failed" } } finally { Pop-Location }
        }
    }

    "build" {
        Write-Host "==> Running Next.js production standalone build..." -ForegroundColor Cyan
        foreach ($portal in @("customer-portal", "admin-portal")) {
            $FrontendDir = Join-Path $Root "apps\$portal"
            Push-Location $FrontendDir
            try { npm run build; if ($LASTEXITCODE -ne 0) { throw "$portal build failed" } } finally { Pop-Location }
        }
    }

    "up" {
        Write-Host "==> Starting multi-container stack (PostGIS + PgBouncer + Redis + MinIO + OpenSearch + Temporal + API + 8 Workers + Portals)..." -ForegroundColor Cyan
        docker compose -f (Join-Path $Root "infra\docker-compose.yml") up -d
        docker compose -f (Join-Path $Root "infra\docker-compose.yml") ps
    }

    "down" {
        Write-Host "==> Stopping container stack..." -ForegroundColor Yellow
        docker compose -f (Join-Path $Root "infra\docker-compose.yml") down
    }

    "worker:federal" {
        Write-Host "==> Launching Temporal Federal Scrapers Worker..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_registry.py")
    }

    "worker:gmaps" {
        Write-Host "==> Launching Temporal Google Maps Worker..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_geospatial.py")
    }

    "worker:osm" {
        Write-Host "==> Launching Temporal OSM Worker..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_geospatial.py")
    }

    "worker:pipeline" {
        Write-Host "==> Launching Temporal Pipeline & Normalizer Worker..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_executive.py")
    }

    "worker:registry" {
        Write-Host "==> Launching Worker 1: Official Registry Intelligence (Agent 1)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_registry.py")
    }

    "worker:geospatial" {
        Write-Host "==> Launching Worker 2: Geospatial & Domain Intelligence (Agent 2)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_geospatial.py")
    }

    "worker:identity" {
        Write-Host "==> Launching Worker 3: Identity Resolution & Clustering (Agent 3)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_identity.py")
    }

    "worker:executive" {
        Write-Host "==> Launching Worker 4: Executive Discovery & Contact Intelligence (Agent 4)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_executive.py")
    }

    "worker:governance" {
        Write-Host "==> Launching Worker 5: Governance, Quality & Confidence Engine (Agent 5)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_governance.py")
    }

    "worker:search" {
        Write-Host "==> Launching Worker 6: Persistence, CDC & Search Synchronization (Agent 6)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_search.py")
    }

    "worker:email-enrichment" {
        Write-Host "==> Launching Worker 7: Email Enrichment & Verification (Agent 7)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_email_enrichment.py")
    }

    "worker:website-intelligence" {
        Write-Host "==> Launching Worker 8: Website Intelligence & Enrichment (Agent 8)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "packages\temporal\workers\worker_website_intelligence.py")
    }

    "db:migrate" {
        Write-Host "==> Applying Knowledge Graph Schema Migrations (PostgreSQL)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\apply_kg_migration.py")
    }

    "db:partitions" {
        Write-Host "==> Executing Automated Knowledge Graph Partition Maintenance..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\maintain_partitions.py")
    }

    "search:sync" {
        Write-Host "==> Streaming Change Data Capture (CDC) Projections to OpenSearch 2.x..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\sync_opensearch.py")
    }

    "backup" {
        Write-Host "==> Executing PostgreSQL automated backup..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\backup_postgres.py")
    }

    "backup:verify" {
        Write-Host "==> Simulating PostgreSQL backup (dry-run)..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\backup_postgres.py") --dry-run
    }

    "restore" {
        Write-Host "==> Executing PostgreSQL restoration from latest verified backup..." -ForegroundColor Yellow
        & $Python (Join-Path $Root "scripts\db\restore_postgres.py") --latest
    }

    "restore:verify" {
        Write-Host "==> Simulating PostgreSQL restoration dry-run..." -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\restore_postgres.py") --dry-run
    }

    "restore:list" {
        Write-Host "==> Cataloged PostgreSQL Backups:" -ForegroundColor Cyan
        & $Python (Join-Path $Root "scripts\db\restore_postgres.py") --list
    }

    "clean" {
        Write-Host "==> Purging temporary test artifacts, caches, and logs..." -ForegroundColor Yellow
        Get-ChildItem -Path $Root -Include __pycache__, .pytest_cache -Recurse -Force -ErrorAction SilentlyContinue | Remove-Item -Recurse -Force
        foreach ($portal in @("customer-portal", "admin-portal")) {
            $NextCache = Join-Path $Root "apps\$portal\.next"
            if (Test-Path $NextCache) {
                Remove-Item -LiteralPath $NextCache -Recurse -Force -ErrorAction SilentlyContinue
            }
        }
        Write-Host "==> Cache purge complete." -ForegroundColor Green
    }

    "status" {
        Write-Host "==> DataExtraction Services Status:" -ForegroundColor Cyan
        if (Test-Path (Join-Path $Root "scripts\ops\check_services.py")) {
            & $Python (Join-Path $Root "scripts\ops\check_services.py")
        } else {
            Write-Host "PostgreSQL, Temporal, API Server health check script located in scripts/ops/"
        }
    }

    default {
        Write-Host "DataExtraction Enterprise Monorepo CLI" -ForegroundColor Green
        Write-Host "Usage: .\manage.ps1 <command>"
        Write-Host "Commands:"
        Write-Host "  test            Run all test suites (Backend + GMaps + OSM + Agents + E2E - 349 tests)"
        Write-Host "  test:backend    Run Phase 1-6 backend unit tests"
        Write-Host "  test:gmaps      Run Google Maps scraper test suite"
        Write-Host "  test:osm        Run Overpass OpenMap engine tests"
        Write-Host "  test:agents     Run autonomous agent behavior tests"
        Write-Host "  test:e2e        Run End-to-End pipeline & saga integration tests"
        Write-Host "  test:ui         Run Playwright E2E UI automation tests"
        Write-Host "  typecheck       Validate frontend TypeScript types (tsc --noEmit)"
        Write-Host "  build           Build Next.js production standalone assets"
        Write-Host "  up              Launch multi-container stack"
        Write-Host "  down            Stop container stack"
        Write-Host "  worker:federal  Start Temporal federal worker"
        Write-Host "  worker:gmaps    Start Temporal Google Maps worker"
        Write-Host "  worker:osm      Start Temporal OSM worker"
        Write-Host "  worker:pipeline Start Temporal pipeline worker"
        Write-Host "  db:migrate      Apply Knowledge Graph schema migrations to PostgreSQL"
        Write-Host "  backup          Execute pg_dump with SHA-256 verification"
        Write-Host "  backup:verify   Simulate database backup dry run"
        Write-Host "  restore         Restore PostgreSQL from latest verified backup"
        Write-Host "  restore:verify  Simulate PostgreSQL restore dry run"
        Write-Host "  restore:list    List all cataloged database backups"
        Write-Host "  clean           Purge Python and build caches"
        Write-Host "  status          Inspect service availability and endpoints"
    }
}


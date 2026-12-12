# DataExtraction B2B Platform — Local Development Makefile

.PHONY: help install lock verify-imports test-unit test-api test-workflows test-stage1 test-gmaps-stage1 test-stage2 test-stage3 test-stage4 test-stage5 test-stage6 test-stage7 test-infra test-db test-all lint lint-fix typecheck frontend-build frontend-lint api-dev frontend-dev worker-all up down ps db-upgrade db-downgrade db-check

ifeq ($(OS),Windows_NT)
    VENV_PY ?= .venv\Scripts\python.exe
    PYTHON  ?= python
    NPM     ?= npm
else
    VENV_PY ?= .venv/bin/python
    PYTHON  ?= python3
    NPM     ?= npm
endif

ifneq ($(wildcard $(VENV_PY)),)
    PY := $(VENV_PY)
else
    PY := $(PYTHON)
endif

help:
	@echo "DataExtraction B2B Platform"
	@echo "  install         Install Python (.venv) and Node (apps/frontend) dependencies"
	@echo "  lock            Export pinned requirements-lock.txt from active .venv"
	@echo "  verify-imports  Verify core package structure and dependency imports"
	@echo "  test-unit       Run unit tests"
	@echo "  test-all        Run full pytest suite"
	@echo "  lint            Run ruff and frontend eslint checks"
	@echo "  lint-fix        Auto-fix ruff violations"
	@echo "  typecheck       Run mypy and frontend TypeScript typecheck"
	@echo "  frontend-build  Run Next.js production build check"

install:
	$(PY) -m pip install -r requirements.txt
	cd apps/frontend && $(NPM) ci

lock:
	$(PY) -m pip freeze > requirements-lock.txt

verify-imports:
	$(PY) -c "import packages.core, apps.api; print('Imports OK')"

test-unit:
	$(PY) -m pytest tests/unit -v

test-infra:
	$(PY) -m pytest tests/integration/test_phase4_infrastructure.py -v

test-db:
	$(PY) -m pytest tests/integration/test_phase5_database.py -v

test-api:
	$(PY) -m pytest apps/api/tests tests/integration/test_phase6_api.py -v

test-workflows:
	$(PY) -m pytest tests/workflows tests/integration/test_phase7_temporal.py -v

test-stage1:
	$(PY) -m pytest tests/unit/test_phase8_stage1.py tests/integration/test_phase8_stage1_live.py -v

test-gmaps-stage1:
	$(PY) -m pytest tests/unit/test_gmaps_stage1_e2e.py tests/integration/test_gmaps_stage1_orchestrated_live.py -v

test-stage2:
	$(PY) -m pytest tests/unit/test_phase9_stage2.py tests/integration/test_phase9_stage2_live.py -v

test-stage3:
	$(PY) -m pytest tests/unit/test_phase10_stage3.py tests/integration/test_phase10_stage3_live.py -v

test-stage4:
	$(PY) -m pytest tests/unit/test_phase11_stage4.py tests/integration/test_phase11_stage4_live.py -v

test-stage5:
	$(PY) -m pytest tests/unit/test_phase12_stage5.py tests/integration/test_phase12_stage5_live.py -v

test-stage6:
	$(PY) -m pytest tests/unit/test_phase13_stage6.py tests/integration/test_phase13_stage6_live.py -v

test-stage7:
	$(PY) -m pytest tests/unit/test_phase14_stage7_and_freshness.py tests/integration/test_phase14_stage7_live.py -v

worker-all:
	$(PY) -m packages.workflows.workers --role all

api-dev:
	$(PY) -m uvicorn apps.api.app.main:app --host 127.0.0.1 --port 8000 --reload

frontend-dev:
	cd apps/frontend && $(NPM) run dev

db-upgrade:
	$(PY) -m alembic upgrade head

db-downgrade:
	$(PY) -m alembic downgrade -1

db-check:
	$(PY) -m alembic check

test-all:
	$(PY) -m pytest -v

up:
	docker compose up -d --wait

down:
	docker compose down

ps:
	docker compose ps

lint:
	$(PY) -m ruff check packages apps tests
	cd apps/frontend && $(NPM) run lint

lint-fix:
	$(PY) -m ruff check packages apps tests --fix

typecheck:
	$(PY) -m mypy packages apps/api
	cd apps/frontend && $(NPM) run typecheck

frontend-build:
	cd apps/frontend && $(NPM) run build

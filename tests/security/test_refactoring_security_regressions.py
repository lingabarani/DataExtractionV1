"""Regression tests for critical security, auth, SSRF, DLQ, and data-integrity fixes."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient


def test_log_redaction_masks_jwt_query_tokens_and_url_passwords():
    from packages.infrastructure.log_redaction import redact_text

    fake_jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZG1pbiIsIndvcmtzcGFjZV9pZCI6IndzIn0.signature123456"
    assert fake_jwt not in redact_text(f"token={fake_jwt}")
    assert "supersecret" not in redact_text("redis://:supersecret@localhost:6379/0")
    assert "dbpass" not in redact_text("postgresql://dex:dbpass@localhost:5432/dataextraction")
    assert "abc123token" not in redact_text("GET /api/v1/discovery/search/1/stream?token=abc123token")


def test_audit_middleware_redacts_sensitive_query_params():
    from packages.api.middleware.audit_middleware import _sanitize_query_params

    out = _sanitize_query_params({"token": "secret-jwt", "api_key": "k1", "q": "healthcare"})
    assert out["token"] == "[REDACTED]"
    assert out["api_key"] == "[REDACTED]"
    assert out["q"] == "healthcare"


def test_config_manager_blocks_auth_disabled_in_staging_and_defaults_non_admin_operator(monkeypatch):
    from packages.infrastructure.config_manager import ConfigurationError, config_manager

    monkeypatch.setenv("ENVIRONMENT", "staging")
    monkeypatch.setenv("AUTH_REQUIRED", "false")
    with pytest.raises(ConfigurationError, match="staging"):
        config_manager.is_auth_required()

    monkeypatch.setenv("ENVIRONMENT", "development")
    monkeypatch.delenv("AUTH_LOCAL_OPERATOR_ADMIN", raising=False)
    assert config_manager.get_operator_principal_config()["is_admin"] is False


def test_leads_router_rejects_sqli_table_param(monkeypatch):
    from packages.api.dependencies import UserPrincipal, get_current_user
    from packages.api.main import create_app

    app = create_app()
    app.dependency_overrides[get_current_user] = lambda: UserPrincipal(
        id="u1", email="u1@example.com", name="User", workspace_id="ws-001", is_admin=False
    )
    client = TestClient(app)
    resp = client.get(
        '/api/leads/company/c1/intelligence?table=us_leads" UNION SELECT * FROM ops_dataextraction.api_keys--'
    )
    assert resp.status_code == 400


def test_map_extraction_router_requires_admin_and_blocks_path_traversal():
    from packages.api.dependencies import UserPrincipal, get_current_user
    from packages.api.main import create_app
    from packages.api.routers.map_extraction_router import _ensure_contained_path
    from fastapi import HTTPException

    app = create_app()
    client = TestClient(app)
    # Without auth, must be rejected (401/403)
    assert client.get("/api/map-extraction/config").status_code in (401, 403)

    # Non-admin user must be forbidden
    app.dependency_overrides[get_current_user] = lambda: UserPrincipal(
        id="u1", email="u1@example.com", name="User", workspace_id="ws-001", is_admin=False
    )
    assert client.get("/api/map-extraction/config").status_code == 403

    base = Path(__file__).resolve().parent
    with pytest.raises(HTTPException) as exc_info:
        _ensure_contained_path(base, base / ".." / "secret.txt")
    assert exc_info.value.status_code == 400


def test_destructive_endpoints_require_admin():
    from packages.api.dependencies import UserPrincipal, get_current_user
    from packages.api.main import create_app

    app = create_app()
    app.dependency_overrides[get_current_user] = lambda: UserPrincipal(
        id="u1", email="u1@example.com", name="User", workspace_id="ws-001", is_admin=False
    )
    client = TestClient(app)
    assert client.post("/api/duplicates/clean-all").status_code == 403
    assert client.post("/api/dlq/drain-fallback").status_code == 403
    assert client.post("/api/governance/promotion/trigger", json={}).status_code == 403
    assert client.post("/api/delivery/config", json={"webhook_url": "https://example.com"}).status_code == 403
    assert client.get("/api/settings/api-keys").status_code == 403
    assert client.post("/api/v1/chat/reviews/item-1/action", json={"action": "APPROVE"}).status_code == 403


def test_leadintel_normalize_domain_preserves_w_domains_and_never_fabricates():
    from packages.leadintel.email_finder import company_domain

    assert company_domain("walmart.com") == "walmart.com"
    assert company_domain("www.walmart.com") == "walmart.com"
    assert company_domain("Acme Healthcare Group") is None


def test_planner_defaults_to_dry_run_when_unset(monkeypatch):
    from packages.agents.orchestration_agents.autonomy_planner import dry_run_default

    monkeypatch.delenv("PLANNER_DRY_RUN", raising=False)
    assert dry_run_default() is True


def test_quality_monitor_targets_governance_queue_and_reads_config_key():
    from packages.infrastructure.config_manager import config_manager
    from packages.supervisor.quality_monitor import QualityMonitor
    import asyncio

    qm = QualityMonitor(config={"dlq_auto_replay_threshold": 50})
    assert qm.auto_threshold == 50
    decision = asyncio.run(qm.decide({"dlq_pending": 5, "oldest_age_hours": 1.0}))
    assert decision.workflow_task_queue == config_manager.QUEUE_GOVERNANCE


def test_pipeline_coordinator_checks_master_orchestrator_name(monkeypatch):
    import asyncio
    from packages.agents.orchestration_agents import pipeline_coordinator as pc_mod

    seen_types = []

    async def fake_completed(wf_type, limit=20):
        return []

    async def fake_active(wf_type):
        seen_types.append(wf_type)
        return []

    monkeypatch.setattr(pc_mod, "list_completed_workflows", fake_completed)
    monkeypatch.setattr(pc_mod, "list_active_workflows", fake_active)
    agent = pc_mod.PipelineCoordinatorAgent()
    asyncio.run(agent.observe())
    assert "MasterOrchestrator" in seen_types


def test_base_scraper_records_failure_on_exhausted_429(monkeypatch):
    from packages.scrapers.base_scraper import BaseScraper

    class DummyScraper(BaseScraper):
        def scrape(self, limit=0, dry_run=False):
            return {}

    scraper = DummyScraper(name="dummy", rate_limit_per_second=100.0, circuit_failure_threshold=1)
    resp = Mock(status_code=429, headers={"Retry-After": "0"}, content=b"")
    scraper.session.request = Mock(return_value=resp)
    monkeypatch.setattr("time.sleep", lambda _: None)

    with pytest.raises(RuntimeError, match="Max retries exceeded"):
        scraper.fetch("https://example.com", max_retries=1)
    assert scraper.consecutive_failures >= 1
    assert scraper.circuit_state == "OPEN"

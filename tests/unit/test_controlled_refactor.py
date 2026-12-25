"""Regression tests for the new shared boundaries, without contacting external services."""
from __future__ import annotations

import json
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import psycopg2
import pytest

from packages.agents.stage_2_enrichment import observed_field_evidence
from packages.core.config import HttpPolicy, PoolPolicy, SearchPolicy, postgres_url
from packages.core.exceptions import ConfigurationError, DatabaseUnavailableError, RecoveryStateError, SearchUnavailableError
from packages.core.logging import JsonLogFormatter
from packages.database.repositories.dlq import DLQRepository
from packages.database.repositories.search import SearchFilters, SearchRepository
from packages.database.transactions import transaction
from packages.integrations.http import EnterpriseHttpClient, RateLimiter
from packages.services.search import SearchService
from packages.workflows.orchestration.recovery import governance_outcome


def test_config_rejects_bad_bounds_and_encodes_credentials():
    with pytest.raises(ConfigurationError):
        PoolPolicy.load({"POSTGRES_POOL_ACQUIRE_RETRIES": "0"}.get, development=True)
    with pytest.raises(ConfigurationError):
        HttpPolicy.load({"HTTP_DOMAIN_RATE_LIMITS": '{"sec.gov": -1}'}.get)
    assert postgres_url(host="::1", port=5432, database="db name", user="u@", password="p:/@?") == (
        "postgresql://u%40:p%3A%2F%40%3F@[::1]:5432/db%20name"
    )


def test_structured_log_redacts_exception_and_nested_pii():
    try:
        raise ValueError("password=very-private contact@example.com")
    except ValueError:
        import sys
        record = logging.LogRecord("test", logging.ERROR, __file__, 1, "api_key=%s", ("private-value",), sys.exc_info())
    record.metadata = {"nested": [{"authorization": "Bearer abcdef", "email": "contact@example.com"}]}
    rendered = JsonLogFormatter().format(record)
    assert all(secret not in rendered for secret in ("very-private", "private-value", "abcdef", "contact@example.com"))
    assert json.loads(rendered)["level"] == "ERROR"


def test_transaction_rollback_and_release_on_failure():
    conn = MagicMock()
    release = MagicMock()
    with pytest.raises(ValueError), transaction(lambda: conn, release):
        raise ValueError("failed write")
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()
    release.assert_called_once_with(conn)


def test_search_is_tenant_fenced_parameterized_and_read_only():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchall.return_value = []
    release = MagicMock()
    repo = SearchRepository(lambda: conn, release, SearchPolicy(1000, 100))
    assert repo.search("workspace-A", SearchFilters(q="x%' OR 1=1 --", limit=10)) == []
    sql, params = cur.execute.call_args.args
    assert "tenant_id = %s" in sql and "publication_version <> 'v0'" in sql
    assert "OR 1=1 --" not in sql and params[0] == "workspace-A"
    assert "search_vector @@" in sql and "name %% %s" in sql
    assert "publication_versions" in sql and "pv.status = 'published'" in sql
    assert any(r"\%" in p for p in params if isinstance(p, str))
    conn.commit.assert_not_called()
    release.assert_called_once_with(conn)


def test_search_unavailable_is_not_empty_success():
    repo = MagicMock()
    repo.search.side_effect = psycopg2.OperationalError("secret DSN")
    with pytest.raises(SearchUnavailableError) as exc:
        SearchService(repo).search("tenant", SearchFilters())
    assert "secret DSN" not in str(exc.value.public_detail())


def test_claim_is_atomic_fenced_and_retry_safe():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = [None, (9, "FDIC", {"id": "example"}, 1, "REPLAYING")]
    repo = DLQRepository(lambda: conn, MagicMock())
    record = repo.claim("claim1", source="FDIC", exclude=[8], lease_seconds=10800, max_attempts=3)
    assert record["id"] == 9
    sql, params = cur.execute.call_args.args
    assert "FOR UPDATE SKIP LOCKED" in sql and "retry_count = d.retry_count + 1" in sql
    assert "claim1" in params and [8] in params
    conn.commit.assert_called_once()


def test_claim_retry_does_not_claim_second_record():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.return_value = (9, "FDIC", {}, 1, "REPLAYING", True)
    repo = DLQRepository(lambda: conn, MagicMock())
    assert repo.claim("same", source=None, exclude=[], lease_seconds=10800, max_attempts=3)["id"] == 9
    assert cur.execute.call_count == 1


def test_stale_claim_cannot_finish_and_success_is_idempotent():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    repo = DLQRepository(lambda: conn, MagicMock())
    cur.fetchone.side_effect = [None, None]
    with pytest.raises(RecoveryStateError):
        repo.finish(9, "stale", "RESOLVED", "test")
    conn.rollback.assert_called_once()
    cur.fetchone.side_effect = [None, ("QUARANTINED", "QUARANTINED")]
    repo.finish(9, "current", "QUARANTINED", "test")
    conn.commit.assert_called_once()


@pytest.mark.parametrize("result,expected", [
    ({"outcome": "CERTIFIED", "org_id": "a"}, "REPROCESS_REQUIRED"),
    ({"outcome": "QUARANTINED", "org_id": "a"}, "REPROCESS_REQUIRED"),
    ({"outcome": "QUARANTINED", "org_id": "b", "quarantine_id": "Q"}, "REPROCESS_REQUIRED"),
    ({"outcome": "QUARANTINED", "org_id": "a", "quarantine_id": "Q"}, "QUARANTINED"),
])
def test_governance_recovery_requires_exact_committed_evidence(result, expected):
    assert governance_outcome({"org_id": "a"}, result)[0] == expected


def test_http_retry_and_download_limit(tmp_path):
    client = EnterpriseHttpClient()
    adapter = client.session.adapters["https://"]
    assert "POST" not in adapter.max_retries.allowed_methods
    assert "GET" in adapter.max_retries.allowed_methods
    assert "User-Agent" not in client._prepare_headers("https://evil-sec.gov.example.com")
    client.max_download_bytes = 3
    response = MagicMock()
    response.__enter__.return_value = response
    response.headers = {}
    response.iter_content.return_value = [b"ab", b"cd"]
    target = tmp_path / "target.bin"
    target.write_bytes(b"old")
    with patch.object(client.session, "get", return_value=response), pytest.raises(ValueError):
        client.download_file("https://example.com/data", target)
    assert target.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [target]
    client.close()


def test_sec_subdomains_share_rate_budget():
    limiter = RateLimiter()
    with patch("packages.integrations.http.time.monotonic", return_value=100), patch("packages.integrations.http.time.sleep") as sleep:
        limiter.acquire("https://data.sec.gov/")
        limiter.acquire("https://www.sec.gov/")
        sleep.assert_called_once_with(pytest.approx(0.125))


def test_evidence_never_copies_candidate_identity_or_unattributed_contacts():
    evidence = observed_field_evidence([
        {"contact_type": "email", "value": "a@example.com"},
        {"contact_type": "phone", "value": "555", "source_url": "https://example.com/contact"},
    ])
    assert evidence["names"] == evidence["addresses"] == evidence["emails"] == []
    assert evidence["phones"][0]["value"] == "555"


@pytest.mark.asyncio
async def test_candidate_read_failure_is_not_empty_success():
    from packages.temporal.activities import website_intelligence_activities as activities
    with patch.object(activities, "get_connection", return_value=None), pytest.raises(DatabaseUnavailableError):
        await activities.run_website_candidate_resolution_activity("example", 10)


@pytest.mark.asyncio
async def test_website_verification_write_failure_is_propagated():
    from packages.temporal.activities import website_intelligence_activities as activities
    conn = MagicMock()
    candidate = {"domain": "example.com", "website": "https://example.com", "company_id": "1"}
    with patch.object(activities, "is_safe_url", return_value=(False, "unsafe")), \
            patch.object(activities, "get_connection", return_value=conn), \
            patch.object(activities, "release_connection") as release, \
            patch("psycopg2.extras.execute_values", side_effect=psycopg2.OperationalError("write failed")) as insert:
        with pytest.raises(psycopg2.OperationalError):
            await activities.run_website_verification_activity([candidate])
        assert insert.call_args.kwargs["template"].count("%s") == 14
        conn.rollback.assert_called_once()
        release.assert_called_once_with(conn)


@pytest.mark.asyncio
async def test_robots_denial_prevents_crawling_and_preserves_outcome():
    from packages.temporal.activities import website_intelligence_activities as activities
    rules = MagicMock()
    rules.can_fetch.return_value = False
    conn = MagicMock()
    with patch.object(activities, "get_robots", AsyncMock(return_value=rules)) as robots, \
            patch.object(activities.SafeWebsiteCrawler, "crawl", AsyncMock()) as crawl, \
            patch.object(activities, "get_connection", return_value=conn), \
            patch.object(activities, "release_connection"):
        result = await activities.run_website_crawl_and_enrichment_activity(
            [{"domain": "example.com", "website": "https://example.com", "place_id": "1"}], "run"
        )
    robots.assert_awaited_once_with("https://example.com")
    crawl.assert_not_awaited()
    assert result["domains_robots_blocked"] == 1 and result["domains_crawled"] == 0


@pytest.mark.asyncio
async def test_fenced_workflow_never_marks_quarantine_as_resolved():
    from packages.temporal.workflows import dlq_replay_workflow as module
    wf = module.DLQReplayWorkflow()
    execute = AsyncMock(side_effect=[
        {"records": [{"id": 9, "source_name": "GOVERNANCE_CERTIFICATION_GATE",
                      "raw_payload": {"org_id": "a"}, "retry_count": 1}]},
        {"outcome": "QUARANTINED", "org_id": "a", "quarantine_id": "Q"},
        {"updated": True}, {"records": []},
    ])
    with patch.object(module.workflow, "execute_activity", execute), \
            patch.object(module.workflow, "info", return_value=MagicMock(run_id="test-run")):
        result = await wf._run_fenced({"limit": 2})
    assert result["quarantined"] == 1 and result["replayed"] == 0
    assert execute.await_args_list[2].kwargs["args"][:2] == ["9", "QUARANTINED"]


def test_stage2_unverified_source_domains_and_search_results_are_candidates():
    from packages.enrichment.schemas import stage1_record_to_stage2_input
    from packages.enrichment.search_executor import classify_search_result
    record = stage1_record_to_stage2_input({"id": "source-1", "name": "Acme", "website": "https://example.com"})
    assert record.website and record.verified_domain is None
    assert classify_search_result(record.website, domain="example.com", query_category="company_profile") == "website_candidate"
    assert classify_search_result(record.website, domain="example.com", query_category="company_profile", verified_domain="example.com") == "official_website"
    with pytest.raises(ValueError):
        stage1_record_to_stage2_input({"name": "Missing source identity"})


@pytest.mark.asyncio
async def test_searxng_bad_payload_and_unavailable_engines_fail_closed():
    import httpx
    from packages.integrations.searxng import SearXNGClient, SearXNGError
    for payload in ({"results": {}}, {"results": [], "unresponsive_engines": [["engine", "timeout"]]}):
        client = SearXNGClient("http://searxng.local", http_transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=payload)
        ))
        with pytest.raises(SearXNGError):
            await client.search("Acme")

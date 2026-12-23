"""
Live External MCP Server Connectivity, Authentication & E2E Persistence Tests.
Executes REAL stdio MCP tool calls against official external APIs:
  1. sec_edgar_edgartools (edgar.ai v6.7.0) -> Apple Inc. (AAPL / CIK 0000320193)
  2. sam_gov_pilot (@cliwant/mcp-sam-gov v1.17.0) -> SAM.gov / USAspending live lookup
  3. nonprofit_explorer_pilot (@cyanheads/nonprofit-explorer-mcp-server v0.4.1) -> ProPublica 990
  4. denue_pilot (@pipeworx/mcp-denue v0.2.1) -> verifies missing DENUE_API_TOKEN blocks auth cleanly

Persists real observations into isolated Docker PostgreSQL 16 (:5434) and
verifies Temporal `run_mcp_lookup_activity` end-to-end.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from pathlib import Path

from unittest.mock import patch

import psycopg2
import psycopg2.extras
import pytest
from dotenv import load_dotenv

from packages.mcp_integration.client import McpClientManager, McpInvocationError
from packages.mcp_integration.contracts import McpInvocationRequest, normalize_mcp_to_raw_observation
from packages.mcp_integration.registry import McpServerRegistry
from packages.temporal.activities.open_data_activities import run_mcp_lookup_activity

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS_DIR = REPO_ROOT / "packages" / "infrastructure" / "migrations"
CONTAINER = os.getenv("TEST_PG_CONTAINER", "dataextraction-local-postgres-1")
PG_PORT = int(os.getenv("TEST_PG_PORT", "5434"))

load_dotenv(REPO_ROOT / ".env", override=False)


def _docker_pg_ready() -> bool:
    res = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", CONTAINER],
        text=True,
        capture_output=True,
    )
    return res.returncode == 0 and res.stdout.strip() == "true"


@pytest.fixture
def isolated_pg_db():
    if not _docker_pg_ready():
        pytest.skip(f"Docker container {CONTAINER} not running")
    user = (
        subprocess.run(
            ["docker", "exec", CONTAINER, "printenv", "POSTGRES_USER"],
            text=True,
            capture_output=True,
        ).stdout.strip()
        or "postgres"
    )
    password = subprocess.run(
        ["docker", "exec", CONTAINER, "printenv", "POSTGRES_PASSWORD"],
        text=True,
        capture_output=True,
    ).stdout.strip()
    db_name = f"tmp_test_mcplive_{uuid.uuid4().hex[:8]}"
    subprocess.run(
        ["docker", "exec", CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", "postgres", "-c", f"CREATE DATABASE {db_name};"],
        check=True,
        capture_output=True,
    )
    try:
        conn = psycopg2.connect(host="127.0.0.1", port=PG_PORT, dbname=db_name, user=user, password=password)
        yield db_name, user, conn
        conn.close()
    finally:
        subprocess.run(
            ["docker", "exec", CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", "postgres", "-c", f"DROP DATABASE IF EXISTS {db_name};"],
            check=True,
            capture_output=True,
        )


def _apply_sql(db_name: str, user: str, sql: str) -> None:
    subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", db_name],
        input=sql,
        text=True,
        check=True,
        capture_output=True,
    )


@pytest.mark.asyncio
async def test_live_external_mcp_servers_e2e_and_pg_persistence(isolated_pg_db):
    db_name, user, conn = isolated_pg_db
    _apply_sql(
        db_name,
        user,
        """
        CREATE SCHEMA IF NOT EXISTS raw_dataextraction;
        CREATE SCHEMA IF NOT EXISTS staging_dataextraction;
        """,
    )
    for mig in ("024_v2_observation_master_search.sql", "032_mcp_registry_and_telemetry.sql"):
        _apply_sql(db_name, user, (MIGRATIONS_DIR / mig).read_text(encoding="utf-8"))

    reg = McpServerRegistry()
    mgr = McpClientManager(registry=reg, max_retries=1)

    # 1. SEC EDGAR live tool call via edgar.ai v6.7.0
    sec_res = await mgr.invoke(
        McpInvocationRequest(
            server_id="sec_edgar_edgartools",
            tool_name="edgar_company",
            arguments={"identifier": "AAPL", "include": ["profile"]},
        ),
        conn=conn,
        validate_schema=True,
    )
    sec_text = str(sec_res.payload)
    assert "Apple" in sec_text or "0000320193" in sec_text
    sec_obs = normalize_mcp_to_raw_observation(
        result=sec_res,
        external_id="0000320193",
        classification_system="SIC",
        classification_code="3571",
    )

    # 2. Nonprofit Explorer live tool call via @cyanheads/nonprofit-explorer-mcp-server v0.4.1
    np_res = await mgr.invoke(
        McpInvocationRequest(
            server_id="nonprofit_explorer_pilot",
            tool_name="nonprofit_search_organizations",
            arguments={"query": "American Red Cross"},
        ),
        conn=conn,
        validate_schema=True,
    )
    assert "Red Cross" in str(np_res.payload) or "organizations" in str(np_res.payload).lower()
    np_obs = normalize_mcp_to_raw_observation(result=np_res, external_id="530196605")

    # 3. SAM.gov / USAspending live tool call via @cliwant/mcp-sam-gov v1.17.0
    sam_res = await mgr.invoke(
        McpInvocationRequest(
            server_id="sam_gov_pilot",
            tool_name="sam_search_opportunities",
            arguments={"query": "software", "limit": 2},
        ),
        conn=conn,
        validate_schema=True,
    )
    assert sam_res.payload is not None
    sam_obs = normalize_mcp_to_raw_observation(result=sam_res, external_id="sam_opp_sample")

    # 4. Persist all 3 live observations to enterprise_v2.observations + verify idempotency
    with conn.cursor() as cur:
        for obs, cname, country in (
            (sec_obs, "Apple Inc.", "US"),
            (np_obs, "American Red Cross", "US"),
            (sam_obs, "SAM.gov Opportunity Sample", "US"),
        ):
            for _ in range(2):  # repeat insert must dedup idempotently
                cur.execute(
                    """
                    INSERT INTO enterprise_v2.observations (
                        tenant_id, source_id, external_id, content_hash, collected_at,
                        company_name, country, evidence, accepted
                    ) VALUES ('default', %s, %s, %s, %s::timestamptz, %s, %s, %s::jsonb, TRUE)
                    ON CONFLICT (tenant_id, source_id, external_id, content_hash) DO NOTHING
                    """,
                    (
                        obs["source_id"],
                        obs["external_id"],
                        obs["content_hash"],
                        obs["collected_at"],
                        cname,
                        country,
                        psycopg2.extras.Json(obs["raw_payload"]),
                    ),
                )
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM enterprise_v2.observations")
        assert cur.fetchone()[0] == 3
        cur.execute("SELECT COUNT(*) FROM raw_dataextraction.mcp_invocation_audit WHERE status = 'success'")
        assert cur.fetchone()[0] == 3

    # 5. Temporal activity live invocation (SEC EDGAR) — isolated to :5434 conn
    with (
        patch("packages.temporal.activities.open_data_activities._get_pg_conn", return_value=conn),
        patch("packages.temporal.activities.open_data_activities._release_pg_conn", return_value=None),
    ):
        t_out = await run_mcp_lookup_activity(
            {
                "server_id": "sec_edgar_edgartools",
                "tool_name": "edgar_company",
                "external_id": "0000789019",
                "arguments": {"identifier": "MSFT", "include": ["profile"]},
            }
        )
    assert t_out["status"] == "SUCCESS"
    t_payload_str = str(t_out["observation"]["raw_payload"]).lower()
    assert "microsoft" in t_payload_str and "789019" in t_payload_str

    # 6. INEGI DENUE pilot (@pipeworx/mcp-denue@0.2.1): verify live connectivity & canonical SCIAN mapping
    denue_reg = McpServerRegistry()
    denue_cfg = denue_reg.get("denue_pilot").model_copy(update={"approval_status": "optional", "enabled": True})
    denue_reg.register(denue_cfg)
    denue_mgr = McpClientManager(registry=denue_reg, max_retries=0)
    tools = await denue_mgr.discover_tools("denue_pilot")
    assert len(tools) == 5
    denue_res = await denue_mgr.invoke(
        McpInvocationRequest(
            server_id="denue_pilot",
            tool_name="denue_search_by_name",
            arguments={"name": "OXXO"},
        ),
        conn=conn,
        validate_schema=True,
    )
    items = denue_res.payload.get("items", [])
    assert len(items) > 0
    first_item = items[0]
    assert first_item.get("CLEE") and first_item.get("Id")
    denue_obs = normalize_mcp_to_raw_observation(
        result=denue_res,
        external_id=str(first_item["CLEE"]),
        classification_system="SCIAN",
        classification_code=str(first_item["CLEE"])[5:11],
    )
    assert denue_obs["raw_payload"]["classification"]["system"] == "SCIAN"

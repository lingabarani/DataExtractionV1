-- =============================================================================
-- Migration 032: MCP Server Registry & Invocation Audit Telemetry
-- =============================================================================
-- Canonical `raw_dataextraction` schema (forward-only, idempotent).
-- Stores registered MCP servers (local stdio / authenticated Streamable HTTP),
-- allowlisted tools, secret references (never raw secrets), health metrics,
-- and invocation audit records.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_dataextraction;

CREATE TABLE IF NOT EXISTS raw_dataextraction.mcp_servers (
    server_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    transport VARCHAR(32) NOT NULL CHECK (transport IN ('stdio', 'streamable_http')),
    endpoint_or_command TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    approval_status VARCHAR(64) NOT NULL DEFAULT 'default_deny',
    connector_version VARCHAR(64) NOT NULL DEFAULT '1.0.0',
    source_system VARCHAR(64) NOT NULL,
    allowed_tools JSONB NOT NULL DEFAULT '[]'::jsonb,
    secret_ref VARCHAR(128),
    auth_type VARCHAR(32) NOT NULL DEFAULT 'none',
    credential_expires_at TIMESTAMPTZ,
    rate_limit_rps DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    timeout_seconds DOUBLE PRECISION NOT NULL DEFAULT 30.0,
    last_health_status VARCHAR(32) NOT NULL DEFAULT 'unknown',
    last_success_at TIMESTAMPTZ,
    last_error TEXT,
    request_count BIGINT NOT NULL DEFAULT 0,
    error_count BIGINT NOT NULL DEFAULT 0,
    avg_latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw_dataextraction.mcp_invocation_audit (
    audit_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    trace_id VARCHAR(128) NOT NULL,
    tenant_id VARCHAR(128) NOT NULL DEFAULT 'default',
    actor_id VARCHAR(128),
    server_id VARCHAR(64) NOT NULL,
    tool_name VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL,
    latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_mcp_audit_server_created
    ON raw_dataextraction.mcp_invocation_audit (server_id, created_at DESC);

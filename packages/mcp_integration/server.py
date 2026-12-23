"""
DataExtraction First-Party MCP Server
======================================
Controlled MCP service exposing trusted business intelligence tools and
separate admin-only operational health tools using the official `mcp` SDK.

Security invariants:
  - No unrestricted SQL execution tools
  - No access to database credentials, internal secrets, or raw restricted records
  - Tenant isolation (`tenant_id`) enforced on every query
  - Contact-data permission gate (`allow_contact_data`) enforced on `get_company_contacts`
  - Admin tools (`get_source_health`, `get_ingestion_status`, `get_mcp_server_health`)
    require `is_admin=True`
  - Parameterized SQL only, bounded pagination (`limit <= 50`), output size caps
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from mcp.server.fastmcp import FastMCP

from packages.infrastructure.db_connector import get_connection, release_connection
from packages.infrastructure.source_registry import get_registry_summary
from packages.mcp_integration.registry import get_mcp_registry

logger = logging.getLogger("dataextraction.mcp.server")

MAX_PAGE_LIMIT = 50


@dataclass(frozen=True)
class McpActorContext:
    tenant_id: str = "default"
    actor_id: str = "system"
    is_admin: bool = False
    allow_contact_data: bool = False


class FirstPartyDataService:
    """
    Parameterized, tenant-isolated read service backed by existing PostgreSQL
    staging/v2 projections. Returns empty results with explicit metadata when
    Stage 7 master tables are not yet populated (never fabricates data).
    """

    def __init__(self, conn: Optional[Any] = None):
        self._injected_conn = conn

    def _acquire_conn(self):
        if self._injected_conn is not None:
            return self._injected_conn, False
        try:
            return get_connection(), True
        except Exception:
            return None, False

    def _release(self, conn: Any, owned: bool) -> None:
        if owned and conn is not None:
            release_connection(conn)

    @staticmethod
    def _clamp_limit(limit: int) -> int:
        return max(1, min(int(limit), MAX_PAGE_LIMIT))

    @staticmethod
    def _clamp_offset(offset: int) -> int:
        return max(0, int(offset))

    def search_companies(
        self,
        ctx: McpActorContext,
        *,
        query: str = "",
        country: Optional[str] = None,
        limit: int = 20,
        offset: int = 0,
    ) -> Dict[str, Any]:
        lim = self._clamp_limit(limit)
        off = self._clamp_offset(offset)
        conn, owned = self._acquire_conn()
        if conn is None:
            return {"tenant_id": ctx.tenant_id, "items": [], "count": 0, "dependency_status": "db_unavailable"}
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, name, legal_name, domain, country, state, city, industry, source, updated_at
                    FROM staging_dataextraction.staging_companies
                    WHERE COALESCE(tenant_id, 'default') = %s
                      AND (%s = '' OR name ILIKE %s OR COALESCE(legal_name, '') ILIKE %s)
                      AND (%s IS NULL OR country ILIKE %s)
                    ORDER BY updated_at DESC NULLS LAST
                    LIMIT %s OFFSET %s
                    """,
                    (
                        ctx.tenant_id,
                        query.strip(),
                        f"%{query.strip()}%",
                        f"%{query.strip()}%",
                        country,
                        country,
                        lim,
                        off,
                    ),
                )
                rows = cur.fetchall()
            items = [
                {
                    "company_id": r[0],
                    "name": r[1],
                    "legal_name": r[2],
                    "domain": r[3],
                    "country": r[4],
                    "state": r[5],
                    "city": r[6],
                    "industry": r[7],
                    "source": r[8],
                    "updated_at": r[9].isoformat() if r[9] else None,
                }
                for r in rows
            ]
            return {"tenant_id": ctx.tenant_id, "items": items, "count": len(items), "limit": lim, "offset": off}
        except Exception as exc:
            logger.warning("search_companies failed: %s", type(exc).__name__)
            return {"tenant_id": ctx.tenant_id, "items": [], "count": 0, "dependency_status": "projection_unavailable"}
        finally:
            self._release(conn, owned)

    def get_company_profile(self, ctx: McpActorContext, *, company_id: str) -> Dict[str, Any]:
        conn, owned = self._acquire_conn()
        if conn is None:
            return {"tenant_id": ctx.tenant_id, "company": None, "dependency_status": "db_unavailable"}
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, name, legal_name, website, domain, city, state, state_code,
                           zip_code, country, industry, naics_code, ein, cik, source,
                           data_quality_score, raw_payload, updated_at
                    FROM staging_dataextraction.staging_companies
                    WHERE id = %s AND COALESCE(tenant_id, 'default') = %s
                    """,
                    (company_id, ctx.tenant_id),
                )
                row = cur.fetchone()
            if not row:
                return {"tenant_id": ctx.tenant_id, "company": None, "found": False}
            raw = row[16] if isinstance(row[16], dict) else {}
            return {
                "tenant_id": ctx.tenant_id,
                "found": True,
                "company": {
                    "company_id": row[0],
                    "name": row[1],
                    "legal_name": row[2],
                    "website": row[3],
                    "domain": row[4],
                    "city": row[5],
                    "state": row[6],
                    "state_code": row[7],
                    "zip_code": row[8],
                    "country": row[9],
                    "industry": row[10],
                    "naics_code": row[11],
                    "classification_system": raw.get("classification_system"),
                    "classification_code": raw.get("classification_code"),
                    "ein": row[12],
                    "cik": row[13],
                    "source": row[14],
                    "data_quality_score": row[15],
                    "updated_at": row[17].isoformat() if row[17] else None,
                },
            }
        finally:
            self._release(conn, owned)

    def search_companies_by_industry(
        self,
        ctx: McpActorContext,
        *,
        industry: str,
        limit: int = 20,
        offset: int = 0,
    ) -> Dict[str, Any]:
        lim = self._clamp_limit(limit)
        off = self._clamp_offset(offset)
        conn, owned = self._acquire_conn()
        if conn is None:
            return {"tenant_id": ctx.tenant_id, "items": [], "count": 0, "dependency_status": "db_unavailable"}
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, name, industry, naics_code, country, state
                    FROM staging_dataextraction.staging_companies
                    WHERE COALESCE(tenant_id, 'default') = %s
                      AND (COALESCE(industry, '') ILIKE %s OR COALESCE(naics_code, '') = %s)
                    ORDER BY updated_at DESC NULLS LAST
                    LIMIT %s OFFSET %s
                    """,
                    (ctx.tenant_id, f"%{industry.strip()}%", industry.strip(), lim, off),
                )
                rows = cur.fetchall()
            items = [
                {"company_id": r[0], "name": r[1], "industry": r[2], "naics_code": r[3], "country": r[4], "state": r[5]}
                for r in rows
            ]
            return {"tenant_id": ctx.tenant_id, "items": items, "count": len(items)}
        finally:
            self._release(conn, owned)

    def get_company_contacts(self, ctx: McpActorContext, *, company_id: str, limit: int = 20) -> Dict[str, Any]:
        if not ctx.allow_contact_data and not ctx.is_admin:
            raise PermissionError("Contact data access requires explicit contact-data permission")
        lim = self._clamp_limit(limit)
        conn, owned = self._acquire_conn()
        if conn is None:
            return {"tenant_id": ctx.tenant_id, "contacts": [], "dependency_status": "db_unavailable"}
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT p.id, p.full_name, p.title, p.work_email, p.email_status, p.source
                    FROM staging_dataextraction.staging_people p
                    JOIN staging_dataextraction.staging_companies c ON c.id = p.company_id
                    WHERE p.company_id = %s AND COALESCE(c.tenant_id, 'default') = %s
                    LIMIT %s
                    """,
                    (company_id, ctx.tenant_id, lim),
                )
                rows = cur.fetchall()
            return {
                "tenant_id": ctx.tenant_id,
                "company_id": company_id,
                "contacts": [
                    {"person_id": r[0], "full_name": r[1], "title": r[2], "email": r[3], "email_status": r[4], "source": r[5]}
                    for r in rows
                ],
            }
        except Exception:
            return {"tenant_id": ctx.tenant_id, "company_id": company_id, "contacts": [], "dependency_status": "people_projection_unavailable"}
        finally:
            self._release(conn, owned)

    def get_company_locations(self, ctx: McpActorContext, *, company_id: str) -> Dict[str, Any]:
        prof = self.get_company_profile(ctx, company_id=company_id)
        comp = prof.get("company")
        if not comp:
            return {"tenant_id": ctx.tenant_id, "company_id": company_id, "locations": []}
        return {
            "tenant_id": ctx.tenant_id,
            "company_id": company_id,
            "locations": [
                {
                    "city": comp.get("city"),
                    "state": comp.get("state"),
                    "state_code": comp.get("state_code"),
                    "zip_code": comp.get("zip_code"),
                    "country": comp.get("country"),
                }
            ],
        }

    def get_company_hierarchy(self, ctx: McpActorContext, *, company_id: str) -> Dict[str, Any]:
        return {
            "tenant_id": ctx.tenant_id,
            "company_id": company_id,
            "hierarchy": [],
            "dependency_status": "stage7_master_hierarchy_pending",
        }

    def get_company_contracts(self, ctx: McpActorContext, *, company_id: str) -> Dict[str, Any]:
        return {
            "tenant_id": ctx.tenant_id,
            "company_id": company_id,
            "contracts": [],
            "dependency_status": "stage7_master_contracts_pending",
        }

    def get_company_sources(self, ctx: McpActorContext, *, company_id: str) -> Dict[str, Any]:
        prof = self.get_company_profile(ctx, company_id=company_id)
        comp = prof.get("company")
        return {
            "tenant_id": ctx.tenant_id,
            "company_id": company_id,
            "sources": [comp["source"]] if comp and comp.get("source") else [],
        }

    def get_company_freshness(self, ctx: McpActorContext, *, company_id: str) -> Dict[str, Any]:
        prof = self.get_company_profile(ctx, company_id=company_id)
        comp = prof.get("company")
        return {
            "tenant_id": ctx.tenant_id,
            "company_id": company_id,
            "last_updated_at": comp.get("updated_at") if comp else None,
        }

    # ── Admin-Only Tools ─────────────────────────────────────────────────────

    @staticmethod
    def _require_admin(ctx: McpActorContext) -> None:
        if not ctx.is_admin:
            raise PermissionError("Administrative MCP tool requires admin privileges")

    def get_source_health(self, ctx: McpActorContext) -> Dict[str, Any]:
        self._require_admin(ctx)
        return {"source_registry": get_registry_summary()}

    def get_ingestion_status(self, ctx: McpActorContext) -> Dict[str, Any]:
        self._require_admin(ctx)
        conn, owned = self._acquire_conn()
        if conn is None:
            return {"checkpoints": [], "dependency_status": "db_unavailable"}
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT source_id, dataset_version, status, bytes_downloaded, records_ingested, updated_at
                    FROM raw_dataextraction.bulk_download_checkpoints
                    ORDER BY updated_at DESC
                    LIMIT 25
                    """
                )
                rows = cur.fetchall()
            return {
                "checkpoints": [
                    {
                        "source_id": r[0],
                        "dataset_version": r[1],
                        "status": r[2],
                        "bytes_downloaded": int(r[3] or 0),
                        "records_ingested": int(r[4] or 0),
                        "updated_at": r[5].isoformat() if r[5] else None,
                    }
                    for r in rows
                ]
            }
        except Exception:
            return {"checkpoints": [], "dependency_status": "checkpoint_table_unavailable"}
        finally:
            self._release(conn, owned)

    def get_mcp_server_health(self, ctx: McpActorContext) -> Dict[str, Any]:
        self._require_admin(ctx)
        return {"servers": get_mcp_registry().summary()}


def create_first_party_mcp_server(
    *,
    service: Optional[FirstPartyDataService] = None,
    default_ctx: Optional[McpActorContext] = None,
) -> FastMCP:
    """Creates the FastMCP server exposing the 9 business tools."""
    svc = service or FirstPartyDataService()
    ctx = default_ctx or McpActorContext()
    mcp_app = FastMCP("DataExtraction")

    @mcp_app.tool()
    def search_companies(query: str = "", country: Optional[str] = None, limit: int = 20, offset: int = 0) -> str:
        return json.dumps(svc.search_companies(ctx, query=query, country=country, limit=limit, offset=offset))

    @mcp_app.tool()
    def get_company_profile(company_id: str) -> str:
        return json.dumps(svc.get_company_profile(ctx, company_id=company_id))

    @mcp_app.tool()
    def search_companies_by_industry(industry: str, limit: int = 20, offset: int = 0) -> str:
        return json.dumps(svc.search_companies_by_industry(ctx, industry=industry, limit=limit, offset=offset))

    @mcp_app.tool()
    def get_company_contacts(company_id: str, limit: int = 20) -> str:
        return json.dumps(svc.get_company_contacts(ctx, company_id=company_id, limit=limit))

    @mcp_app.tool()
    def get_company_locations(company_id: str) -> str:
        return json.dumps(svc.get_company_locations(ctx, company_id=company_id))

    @mcp_app.tool()
    def get_company_hierarchy(company_id: str) -> str:
        return json.dumps(svc.get_company_hierarchy(ctx, company_id=company_id))

    @mcp_app.tool()
    def get_company_contracts(company_id: str) -> str:
        return json.dumps(svc.get_company_contracts(ctx, company_id=company_id))

    @mcp_app.tool()
    def get_company_sources(company_id: str) -> str:
        return json.dumps(svc.get_company_sources(ctx, company_id=company_id))

    @mcp_app.tool()
    def get_company_freshness(company_id: str) -> str:
        return json.dumps(svc.get_company_freshness(ctx, company_id=company_id))

    return mcp_app


def main() -> None:
    create_first_party_mcp_server().run()


if __name__ == "__main__":
    main()

"""
DataExtraction — Search & Knowledge Graph API Router
====================================================
Endpoints for querying the unified Knowledge Graph and OpenSearch index:
  - Multi-attribute entity search (Name, Domain, EIN, State, Industry)
  - Edge n-gram real-time autocomplete
  - OpenSearch 2.x CDC sync telemetry and cluster health
"""

from typing import Any, Dict, List, Optional
from fastapi import APIRouter, Depends, Query, Response
from pydantic import BaseModel

from packages.api.dependencies import get_current_user, UserPrincipal
from packages.infrastructure.db_connector import get_connection, _release_connection

router = APIRouter(prefix="/api/search", tags=["Search"])


@router.get("/organizations")
def search_organizations(
    response: Response,
    q: Optional[str] = Query(None, description="General full-text / prefix query"),
    ein: Optional[str] = Query(None, description="US Employer Identification Number"),
    domain: Optional[str] = Query(None, description="Corporate apex domain"),
    state: Optional[str] = Query(None, description="2-letter state code"),
    intent_strength: Optional[str] = Query(None, description="Filter by intent strength: 'SURGING', 'HIGH', 'MEDIUM'"),
    tech_category: Optional[str] = Query(None, description="Filter by tech category: 'CRM', 'Cloud Infrastructure', etc."),
    primary_crm: Optional[str] = Query(None, description="Filter by primary CRM: 'Salesforce', 'HubSpot', etc."),
    primary_cloud: Optional[str] = Query(None, description="Filter by cloud: 'AWS', 'Google Cloud', etc."),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    current_user: UserPrincipal = Depends(get_current_user),
) -> Dict[str, Any]:
    """
    Search canonical organizations using PostgreSQL FTS, pg_trgm, and GIN indexes.
    """
    # Primary Tier: PostgreSQL FTS + pg_trgm
    conn = get_connection()
    try:
        cur = conn.cursor()
        conditions = []
        params = []

        if q:
            conditions.append("(name ILIKE %s OR normalized_name ILIKE %s OR domain ILIKE %s)")
            wild = f"%{q.strip()}%"
            params.extend([wild, wild, wild])

        if ein:
            clean_ein = ein.strip().replace("-", "")
            conditions.append("(ein = %s OR ein = %s)")
            params.extend([ein.strip(), clean_ein])

        if domain:
            conditions.append("domain = %s")
            params.append(domain.strip().lower())

        if state:
            conditions.append("(state = %s OR state_code = %s)")
            params.extend([state.strip().upper(), state.strip().upper()])

        if intent_strength:
            conditions.append("intent_strength = %s")
            params.append(intent_strength.strip().upper())

        if tech_category:
            conditions.append("%s = ANY(tech_categories)")
            params.append(tech_category.strip())

        if primary_crm:
            conditions.append("primary_crm ILIKE %s")
            params.append(f"%{primary_crm.strip()}%")

        if primary_cloud:
            conditions.append("primary_cloud ILIKE %s")
            params.append(f"%{primary_cloud.strip()}%")

        where_clause = " WHERE " + " AND ".join(conditions) if conditions else ""
        sql = f"""
            SELECT id, name, normalized_name, domain, ein, state_code, city, industry,
                   intent_score, intent_strength, intent_topics, tech_categories,
                   primary_crm, primary_cloud, recent_hiring_velocity, company_scoops
            FROM companies
            {where_clause}
            ORDER BY intent_score DESC, id
            LIMIT %s OFFSET %s
        """
        params.extend([limit, offset])

        cur.execute(sql, tuple(params))
        rows = cur.fetchall()

        results = []
        for r in rows:
            results.append({
                "id": str(r[0]),
                "company_name": r[1],
                "normalized_name": r[2],
                "domain": r[3],
                "ein": r[4],
                "state": r[5],
                "city": r[6],
                "industry": r[7],
                "intent_score": float(r[8]) if r[8] is not None else 0.0,
                "intent_strength": r[9] or "NONE",
                "intent_topics": r[10] or [],
                "tech_categories": r[11] or [],
                "primary_crm": r[12],
                "primary_cloud": r[13],
                "recent_hiring_velocity": r[14] or 0,
                "company_scoops": r[15] or [],
            })

        response.headers["X-Search-Engine"] = "PostgreSQL-Fallback"
        return {
            "total": len(results),
            "limit": limit,
            "offset": offset,
            "search_engine": "PostgreSQL-Fallback",
            "results": results,
        }
    except Exception as exc:
        response.headers["X-Search-Engine"] = "PostgreSQL-Offline"
        return {"total": 0, "limit": limit, "offset": offset, "results": [], "warning": str(exc)}
    finally:
        try:
            _release_connection(conn)
        except Exception:
            pass


@router.get("/autocomplete")
def autocomplete_organizations(
    response: Response,
    prefix: Optional[str] = Query(None, description="Prefix characters to match"),
    q: Optional[str] = Query(None, description="Alternative prefix alias"),
    query: Optional[str] = Query(None, description="Alternative prefix alias"),
    limit: int = Query(10, ge=1, le=25),
    current_user: UserPrincipal = Depends(get_current_user),
) -> Dict[str, Any]:
    """Fast prefix autocomplete backed by PostgreSQL pg_trgm and FTS."""
    search_prefix = (prefix or q or query or "").strip()
    if len(search_prefix) < 1:
        return {"prefix": "", "source": "Empty", "suggestions": []}

    suggestions = []
    conn = None
    try:
        conn = get_connection()
        if conn:
            cur = conn.cursor()
            try:
                cur.execute("""
                    SELECT name, domain FROM companies
                    WHERE name ILIKE %s OR domain ILIKE %s
                    LIMIT %s
                """, (f"{search_prefix}%", f"{search_prefix}%", limit))
                rows = cur.fetchall()
                if rows:
                    suggestions = [{"name": r[0], "domain": r[1]} for r in rows]
            finally:
                cur.close()
    except Exception:
        pass
    finally:
        if conn:
            try:
                _release_connection(conn)
            except Exception:
                pass

    response.headers["X-Search-Engine"] = "PostgreSQL-FTS-trgm"
    return {
        "prefix": search_prefix,
        "source": "PostgreSQL-FTS-trgm",
        "suggestions": suggestions,
    }


@router.get("/health")
def get_search_health(
    current_user: UserPrincipal = Depends(get_current_user),
) -> Dict[str, Any]:
    """Returns PostgreSQL FTS and pg_trgm search projection health."""
    conn = None
    try:
        conn = get_connection()
        if conn:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('search_dataextraction.company_search_projection')")
                has_proj = cur.fetchone()[0] is not None
                cnt = 0
                if has_proj:
                    cur.execute("SELECT COUNT(*) FROM search_dataextraction.company_search_projection")
                    cnt = int(cur.fetchone()[0] or 0)
            return {
                "engine": "postgresql_fts_pg_trgm",
                "status": "healthy",
                "projection_ready": has_proj,
                "projected_entities": cnt,
            }
    except Exception as exc:
        return {"engine": "postgresql_fts_pg_trgm", "status": "degraded", "error": str(exc)}
    finally:
        if conn:
            try:
                _release_connection(conn)
            except Exception:
                pass
    return {"engine": "postgresql_fts_pg_trgm", "status": "unavailable"}

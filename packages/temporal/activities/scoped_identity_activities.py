"""Scoped Stage 3 candidate qualification with durable, atomic evidence."""
from __future__ import annotations

import asyncio
import json

from psycopg2.extras import execute_values
from temporalio import activity

from packages.agents.stage_3_identity import compute_candidates, prepare_records
from packages.database.repositories.pipeline_runs import validate_run_id
from packages.database.transactions import transaction
from packages.infrastructure.db_connector import get_connection, release_connection
from packages.infrastructure.config_manager import config_manager


def qualify_scope(scope_id: str, limit: int) -> dict:
    validate_run_id(scope_id)
    policy = config_manager.get_scoped_pipeline_config()
    if not 1 <= limit <= policy["identity_max_records"]:
        raise ValueError("Identity record limit outside configured range")
    with transaction(get_connection, release_connection) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (scope_id,))
            cur.execute("SELECT result FROM staging_dataextraction.pipeline_identity_runs WHERE run_id=%s", (scope_id,))
            prior = cur.fetchone()
            if prior:
                return prior[0]
            # The manifest is the authority. Never proceed with a partial input batch.
            cur.execute("""
                SELECT s.id, s.name, s.country, s.state_code, s.state, s.domain, s.zip_code,
                       s.ein, s.raw_payload->>'rfc' AS rfc
                FROM staging_dataextraction.staging_companies s
                WHERE EXISTS (SELECT 1 FROM staging_dataextraction.pipeline_run_items m
                              WHERE m.run_id=%s AND m.company_id=s.id)
                  AND COALESCE(s.source, '') <> '100K_LOAD_BENCHMARK'
                ORDER BY s.id LIMIT %s
            """, (scope_id, limit + 1))
            columns = [column[0] for column in cur.description]
            rows = [dict(zip(columns, row)) for row in cur.fetchall()]
            if len(rows) > limit:
                return {"status": "BLOCKED", "reason": "Identity record limit exceeded; no partial linkage performed"}
            if not rows:
                return {"status": "SKIPPED", "reason": "No collected companies in this scope"}
            prepared, counters = prepare_records(rows)
            try:
                candidates, estimated = compute_candidates(
                    prepared, threshold=policy["identity_threshold"], max_pairs=policy["identity_max_pairs"],
                    memory_limit_mb=policy["identity_memory_limit_mb"], threads=policy["identity_threads"]
                )
            except ValueError as exc:
                activity.logger.warning("Scoped candidate qualification blocked: %s", type(exc).__name__)
                return {"status": "BLOCKED", "reason": "Identity candidate safety budget or contract violated"}
            result = {"status": "PARTIAL", "reason": "Candidate evidence saved; canonical promotion not qualified",
                      "scope_id": scope_id, "records_examined": len(rows),
                      "records_normalized": counters.get("eligible", 0),
                      "records_ineligible": counters.get("ineligible", 0),
                      "tax_format_valid": counters.get("tax_format_valid", 0),
                      "tax_format_invalid": counters.get("tax_format_invalid", 0),
                      "candidate_pairs": len(candidates), "pair_upper_bound": estimated,
                      "organizations_staged": 0, "clusters_resolved": 0}
            cur.execute("INSERT INTO staging_dataextraction.pipeline_identity_runs(run_id,result) VALUES (%s,%s::jsonb)",
                        (scope_id, json.dumps(result)))
            if candidates:
                execute_values(cur, """INSERT INTO staging_dataextraction.pipeline_identity_candidates
                    (run_id,left_id,right_id,probability,evidence) VALUES %s""",
                    [(scope_id, c["left_id"], c["right_id"], c["probability"],
                      json.dumps({"country": c["country"], "decision": c["decision"]})) for c in candidates],
                    template="(%s,%s,%s,%s,%s::jsonb)", page_size=500)
            return result


@activity.defn(name="qualify_scoped_identity")
async def qualify_scoped_identity_activity(scope_id: str, limit: int) -> dict:
    return await asyncio.to_thread(qualify_scope, scope_id, limit)

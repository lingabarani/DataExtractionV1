"""Transactional DLQ lease and fenced outcome persistence."""
from __future__ import annotations

from typing import Any

from packages.core.exceptions import RecoveryStateError
from packages.database.transactions import transaction

_OUTCOMES = frozenset({"PENDING", "RESOLVED", "QUARANTINED", "REPROCESS_REQUIRED", "ESCALATED"})
_TABLE = "staging_dataextraction.dead_letter_queue"


class DLQRepository:
    def __init__(self, acquire, release):
        self.acquire = acquire
        self.release = release

    def claim(self, token: str, *, source: str | None, exclude: list[int], lease_seconds: int,
              max_attempts: int) -> dict[str, Any] | None:
        """Claim one record in FIFO order, without holding locks during activity execution."""
        if not token or not 1 <= max_attempts <= 20 or not 60 <= lease_seconds <= 86400:
            raise ValueError("Invalid DLQ claim parameters")
        with transaction(self.acquire, self.release) as conn:
            with conn.cursor() as cur:
                # A lost activity response must not claim a second record on retry.
                cur.execute(f"""SELECT id, source_name, raw_payload, retry_count, status, replay_lease_until > NOW()
                    FROM {_TABLE} WHERE replay_claim_id = %s FOR UPDATE""", (token,))
                existing = cur.fetchone()
                if existing:
                    if existing[4] != "REPLAYING" or not existing[5]:
                        raise RecoveryStateError("Claim already finalized")
                    return self._record(existing[:5])
                # Expired leases at the attempt ceiling do not silently remain stuck.
                cur.execute(f"""WITH exhausted AS (
                    SELECT id FROM {_TABLE}
                    WHERE (status = 'PENDING' OR
                           (status = 'REPLAYING' AND replay_lease_until <= NOW()))
                      AND retry_count >= %s AND (%s::text IS NULL OR source_name = %s)
                    ORDER BY created_at, id LIMIT 100 FOR UPDATE SKIP LOCKED
                )
                UPDATE {_TABLE} AS d
                SET status = 'ESCALATED', last_replay_outcome = 'ESCALATED',
                    last_replay_note = 'Replay attempt ceiling reached', replay_lease_until = NULL
                FROM exhausted WHERE d.id = exhausted.id
                """, (max_attempts, source, source))
                cur.execute(f"""WITH candidate AS (
                    SELECT id FROM {_TABLE}
                    WHERE (status = 'PENDING' OR
                          (status = 'REPLAYING' AND replay_lease_until <= NOW()))
                      AND retry_count < %s AND (%s::text IS NULL OR source_name = %s)
                      AND NOT (id = ANY(%s::integer[]))
                    ORDER BY created_at, id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE {_TABLE} AS d
                SET status = 'REPLAYING', replay_claim_id = %s,
                    replay_lease_until = NOW() + make_interval(secs => %s),
                    retry_count = d.retry_count + 1, last_retried_at = NOW()
                FROM candidate WHERE d.id = candidate.id
                RETURNING d.id, d.source_name, d.raw_payload, d.retry_count, d.status
                """, (max_attempts, source, source, exclude, token, lease_seconds))
                row = cur.fetchone()
                return self._record(row) if row else None

    @staticmethod
    def _record(row) -> dict[str, Any]:
        return dict(zip(("id", "source_name", "raw_payload", "retry_count", "status"), row, strict=True))

    def finish(self, record_id: int, token: str, outcome: str, note: str) -> None:
        """Only the active claimant can finalize, and retries are idempotent."""
        if outcome not in _OUTCOMES:
            raise ValueError("Unsupported replay outcome")
        with transaction(self.acquire, self.release) as conn:
            with conn.cursor() as cur:
                cur.execute(f"""UPDATE {_TABLE}
                    SET status = %s, replay_lease_until = NULL,
                        last_replay_outcome = %s, last_replay_note = %s,
                        resolved_at = CASE WHEN %s = 'RESOLVED' THEN NOW() ELSE resolved_at END
                    WHERE id = %s AND replay_claim_id = %s AND status = 'REPLAYING'
                      AND replay_lease_until > NOW()
                    RETURNING id""", (outcome, outcome, note[:500], outcome, record_id, token))
                if cur.fetchone():
                    return
                cur.execute(f"""SELECT status, last_replay_outcome FROM {_TABLE}
                    WHERE id = %s AND replay_claim_id = %s""", (record_id, token))
                if cur.fetchone() == (outcome, outcome):
                    return
                raise RecoveryStateError("Replay claim expired, superseded, or not persisted")

"""
DataExtraction Enterprise — GDPR & CCPA Compliance & Suppression Engine
Implements Right-to-be-Forgotten, Consumer Opt-Out suppression, and automated PII scrubbing.
"""

import hashlib
import logging
import sys
from typing import Any, Dict, List, Optional
from packages.infrastructure.db_connector import get_connection, release_connection, DATABASE_TYPE
from packages.infrastructure.audit_trail_repository import AuditTrailRepository

logger = logging.getLogger("dataextraction.compliance")
if not logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("[%(asctime)s] [%(levelname)s] [COMPLIANCE] %(message)s"))
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)


class ComplianceManager:
    """Enterprise compliance manager enforcing GDPR/CCPA suppression and automated purging."""

    _suppression_cache: Optional[set] = None
    _cache_timestamp: float = 0.0
    _CACHE_TTL: float = 60.0  # 60 seconds

    @classmethod
    def _refresh_cache_if_needed(cls):
        import time
        now = time.time()
        if cls._suppression_cache is not None and (now - cls._cache_timestamp) < cls._CACHE_TTL:
            return
        conn = get_connection()
        try:
            cur = conn.cursor()
            table_name = "kg_audit.suppression_lists" if DATABASE_TYPE == "postgresql" else "suppression_lists"
            cur.execute(f"SELECT hashed_identifier FROM {table_name} WHERE is_active = TRUE")
            cls._suppression_cache = {row[0] for row in cur.fetchall()}
            cls._cache_timestamp = now
            cur.close()
        except Exception as exc:
            logger.warning("Error refreshing suppression cache: %s", exc)
            if cls._suppression_cache is None:
                cls._suppression_cache = set()
        finally:
            release_connection(conn)

    @staticmethod
    def hash_identifier(identifier: str) -> str:
        """Standardized SHA-256 cryptographic hash of normalized identifier."""
        clean = identifier.strip().lower()
        return hashlib.sha256(clean.encode("utf-8")).hexdigest()

    @classmethod
    def register_suppression(
        cls,
        identifier: str,
        identifier_type: str,
        reason: str = "GDPR_FORGOTTEN",
        actor_email: str = "compliance@oneextraction.internal",
    ) -> Dict[str, Any]:
        """Registers a suppression request in kg_audit.suppression_lists."""
        hashed = cls.hash_identifier(identifier)
        clean_type = identifier_type.lower().strip()
        conn = get_connection()

        try:
            cur = conn.cursor()
            if DATABASE_TYPE == "postgresql":
                cur.execute(
                    """
                    INSERT INTO kg_audit.suppression_lists (
                        hashed_identifier, identifier_type, reason, requested_at, is_active
                    )
                    VALUES (%s, %s, %s, NOW(), TRUE)
                    ON CONFLICT (hashed_identifier) DO UPDATE
                    SET is_active = TRUE, reason = EXCLUDED.reason, requested_at = NOW()
                    RETURNING suppression_id;
                    """,
                    (hashed, clean_type, reason),
                )
                suppression_id = str(cur.fetchone()[0])
            else:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS suppression_lists (
                        suppression_id TEXT PRIMARY KEY,
                        hashed_identifier TEXT UNIQUE,
                        identifier_type TEXT,
                        reason TEXT,
                        requested_at TEXT DEFAULT (datetime('now')),
                        is_active INTEGER DEFAULT 1
                    );
                    """
                )
                import uuid
                suppression_id = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT OR REPLACE INTO suppression_lists (
                        suppression_id, hashed_identifier, identifier_type, reason, is_active
                    )
                    VALUES (?, ?, ?, ?, 1)
                    """,
                    (suppression_id, hashed, clean_type, reason),
                )
            conn.commit()
            cur.close()
            cls._suppression_cache = None

            AuditTrailRepository.record_access_event(
                user_id="compliance_engine",
                user_email=actor_email,
                action="COMPLIANCE_OPT_OUT",
                resource_type=clean_type,
                resource_id=hashed,
                metadata={"reason": reason, "suppression_id": suppression_id},
            )

            return {
                "success": True,
                "suppression_id": suppression_id,
                "hashed_identifier": hashed,
                "type": clean_type,
                "reason": reason,
            }
        except Exception as exc:
            logger.error("Failed to register suppression: %s", exc)
            if hasattr(conn, "rollback"):
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            release_connection(conn)

    @classmethod
    def is_suppressed(cls, identifier: str) -> bool:
        """Checks if identifier hash exists in the active suppression list (O(1) memory cached)."""
        cls._refresh_cache_if_needed()
        hashed = cls.hash_identifier(identifier)
        return hashed in cls._suppression_cache

    @classmethod
    def execute_purge(
        cls,
        identifier: str,
        identifier_type: str = "email",
        dry_run: bool = False,
        actor_email: str = "compliance@oneextraction.internal",
    ) -> Dict[str, Any]:
        """
        Executes a GDPR/CCPA purge scrubbing or redacting PII records across all lead tables.
        """
        clean_id = identifier.strip().lower()
        clean_type = identifier_type.lower().strip()
        conn = get_connection()
        scrubbed_counts: Dict[str, int] = {
            "us_leads_view_matches": 0,
            "master_persons": 0,
            "kg_contact_emails": 0,
            "working_emails": 0,
            "discovery_people": 0,
            "mexico_leads": 0,
        }

        try:
            cur = conn.cursor()
            ph = "%s" if DATABASE_TYPE == "postgresql" else "?"

            def _safe_exec(label: str, count_sql: str, update_sql: str, params: tuple) -> None:
                try:
                    if DATABASE_TYPE == "postgresql":
                        cur.execute("SAVEPOINT purge_step")
                    cur.execute(count_sql, params)
                    cnt = int(cur.fetchone()[0])
                    scrubbed_counts[label] = cnt
                    if not dry_run and cnt > 0 and update_sql:
                        cur.execute(update_sql, params)
                    if DATABASE_TYPE == "postgresql":
                        cur.execute("RELEASE SAVEPOINT purge_step")
                except Exception as step_exc:
                    if DATABASE_TYPE == "postgresql":
                        cur.execute("ROLLBACK TO SAVEPOINT purge_step")
                    logger.debug("Compliance purge step %s skipped (%s)", label, step_exc)

            if clean_type == "email":
                _safe_exec(
                    "us_leads_view_matches",
                    f"SELECT COUNT(*) FROM public.us_leads WHERE LOWER(email) = {ph}",
                    "",
                    (clean_id,),
                )
                _safe_exec(
                    "master_persons",
                    f"SELECT COUNT(*) FROM master_dataextraction.persons WHERE LOWER(work_email) = {ph}",
                    f"""
                    UPDATE master_dataextraction.persons
                    SET work_email = '[SUPPRESSED_GDPR]',
                        first_name = '[REDACTED]',
                        last_name = '[REDACTED]',
                        full_name = '[REDACTED_GDPR]',
                        updated_at = NOW()
                    WHERE LOWER(work_email) = {ph}
                    """,
                    (clean_id,),
                )
                _safe_exec(
                    "kg_contact_emails",
                    f"SELECT COUNT(*) FROM kg_core.contact_emails WHERE LOWER(email_address) = {ph}",
                    f"UPDATE kg_core.contact_emails SET email_address = '[SUPPRESSED_GDPR]' WHERE LOWER(email_address) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "working_emails",
                    f"SELECT COUNT(*) FROM staging_dataextraction.working_emails WHERE LOWER(email_address) = {ph}",
                    f"UPDATE staging_dataextraction.working_emails SET email_address = '[SUPPRESSED_GDPR]' WHERE LOWER(email_address) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "discovery_people",
                    f"SELECT COUNT(*) FROM discovery_dataextraction.people WHERE LOWER(email) = {ph}",
                    f"UPDATE discovery_dataextraction.people SET email = '[SUPPRESSED_GDPR]', full_name = '[REDACTED_GDPR]' WHERE LOWER(email) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "master_contact_emails",
                    f"SELECT COUNT(*) FROM master_dataextraction.contact_emails WHERE LOWER(email_address) = {ph}",
                    f"UPDATE master_dataextraction.contact_emails SET email_address = '[SUPPRESSED_GDPR]' WHERE LOWER(email_address) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "staging_companies_email",
                    f"SELECT COUNT(*) FROM staging_dataextraction.staging_companies WHERE LOWER(email) = {ph}",
                    f"UPDATE staging_dataextraction.staging_companies SET email = '[SUPPRESSED_GDPR]' WHERE LOWER(email) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "place_contacts_email",
                    f"SELECT COUNT(*) FROM staging_dataextraction.place_contacts WHERE LOWER(value) = {ph}",
                    f"UPDATE staging_dataextraction.place_contacts SET value = '[SUPPRESSED_GDPR]' WHERE LOWER(value) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "mexico_leads",
                    f"SELECT COUNT(*) FROM public.mexico_leads WHERE LOWER(email) = {ph}",
                    f"UPDATE public.mexico_leads SET email = '[SUPPRESSED_GDPR]', full_name = '[REDACTED_GDPR]', phone = '[SUPPRESSED]', updated_at = NOW() WHERE LOWER(email) = {ph}",
                    (clean_id,),
                )
            elif clean_type == "phone":
                _safe_exec(
                    "staging_companies_phone",
                    f"SELECT COUNT(*) FROM staging_dataextraction.staging_companies WHERE LOWER(phone) = {ph}",
                    f"UPDATE staging_dataextraction.staging_companies SET phone = '[SUPPRESSED_GDPR]' WHERE LOWER(phone) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "place_contacts_phone",
                    f"SELECT COUNT(*) FROM staging_dataextraction.place_contacts WHERE LOWER(value) = {ph}",
                    f"UPDATE staging_dataextraction.place_contacts SET value = '[SUPPRESSED_GDPR]' WHERE LOWER(value) = {ph}",
                    (clean_id,),
                )
                _safe_exec(
                    "mexico_leads_phone",
                    f"SELECT COUNT(*) FROM public.mexico_leads WHERE LOWER(phone) = {ph}",
                    f"UPDATE public.mexico_leads SET phone = '[SUPPRESSED]', updated_at = NOW() WHERE LOWER(phone) = {ph}",
                    (clean_id,),
                )
            elif clean_type == "domain":
                _safe_exec(
                    "us_leads_view_matches",
                    f"SELECT COUNT(*) FROM public.us_leads WHERE LOWER(domain) = {ph}",
                    "",
                    (clean_id,),
                )
                _safe_exec(
                    "kg_contact_emails",
                    f"SELECT COUNT(*) FROM kg_core.contact_emails WHERE LOWER(SPLIT_PART(email_address, '@', 2)) = {ph}",
                    f"UPDATE kg_core.contact_emails SET email_address = '[SUPPRESSED_GDPR]' WHERE LOWER(SPLIT_PART(email_address, '@', 2)) = {ph}",
                    (clean_id,),
                )

            if not dry_run:
                conn.commit()
                # Automatically register suppression
                cls.register_suppression(
                    identifier=clean_id,
                    identifier_type=clean_type,
                    reason="GDPR_PURGE_EXECUTED",
                    actor_email=actor_email,
                )

            cur.close()

            AuditTrailRepository.record_access_event(
                user_id="compliance_engine",
                user_email=actor_email,
                action="COMPLIANCE_PURGE",
                resource_type=clean_type,
                resource_id=cls.hash_identifier(clean_id),
                metadata={
                    "dry_run": dry_run,
                    "scrubbed_counts": scrubbed_counts,
                    "total_affected": sum(scrubbed_counts.values()),
                },
            )

            return {
                "dry_run": dry_run,
                "identifier_type": clean_type,
                "total_affected_records": sum(scrubbed_counts.values()),
                "breakdown": scrubbed_counts,
                "status": "SIMULATED" if dry_run else "EXECUTED_PURGED",
            }
        except Exception as exc:
            logger.error("Error during compliance purge: %s", exc)
            if hasattr(conn, "rollback"):
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            release_connection(conn)


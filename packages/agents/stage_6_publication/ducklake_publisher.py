"""DuckLake curated master dataset publisher and snapshot verifier."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from packages.integrations.ducklake import DuckLakeClient
from packages.services.publication import MasterSnapshotBundle


@runtime_checkable
class LakePublisherProtocol(Protocol):
    """Interface satisfied by DuckLakePublicationAdapter and isolated test adapters."""

    def publish_bundle(
        self,
        bundle: MasterSnapshotBundle,
        *,
        publication_version: str,
    ) -> DuckLakeCommitResult: ...

    def fetch_published_org_hashes(self, canonical_org_ids: list[str]) -> dict[str, str]: ...


@dataclass(frozen=True)
class DuckLakeCommitResult:
    """Result of committing master organization & contact snapshots into DuckLake."""

    snapshot_id: int
    org_rows_written: int
    contact_rows_written: int
    catalog_path: str


class DuckLakePublicationAdapter:
    """Upserts trusted master snapshots into local/shared DuckLake tables without duplicates."""

    def __init__(self, ducklake_client: DuckLakeClient | None = None) -> None:
        self._lake = ducklake_client or DuckLakeClient()

    def publish_bundle(
        self,
        bundle: MasterSnapshotBundle,
        *,
        publication_version: str,
    ) -> DuckLakeCommitResult:
        """Write or replace published canonical rows inside versioned DuckLake tables."""
        alias = self._lake.alias
        with self._lake.connect() as con:
            con.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {alias}.master_organizations (
                    canonical_org_id VARCHAR,
                    publication_version VARCHAR,
                    canonical_name VARCHAR,
                    primary_domain VARCHAR,
                    normalized_phone VARCHAR,
                    country_code VARCHAR,
                    state_code VARCHAR,
                    city VARCHAR,
                    postal_code VARCHAR,
                    primary_industry VARCHAR,
                    taxonomy_code VARCHAR,
                    quality_score DOUBLE,
                    record_sha256 VARCHAR
                )
                """
            )
            con.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {alias}.master_contacts (
                    contact_id VARCHAR,
                    canonical_org_id VARCHAR,
                    publication_version VARCHAR,
                    contact_type VARCHAR,
                    normalized_value VARCHAR,
                    normalized_role VARCHAR,
                    department VARCHAR,
                    validation_status VARCHAR,
                    confidence_score DOUBLE
                )
                """
            )

            org_ids = [o.canonical_org_id for o in bundle.organizations]
            if org_ids:
                placeholders = ", ".join(["?"] * len(org_ids))
                con.execute(
                    f"DELETE FROM {alias}.master_organizations WHERE canonical_org_id IN ({placeholders})",
                    org_ids,
                )
                con.execute(
                    f"DELETE FROM {alias}.master_contacts WHERE canonical_org_id IN ({placeholders})",
                    org_ids,
                )

            org_params = [
                (
                    o.canonical_org_id,
                    publication_version,
                    o.canonical_name,
                    o.primary_domain,
                    o.normalized_phone,
                    o.country_code,
                    o.state_code,
                    o.city,
                    o.postal_code,
                    o.primary_industry,
                    o.taxonomy_code,
                    float(o.quality_score),
                    o.record_sha256,
                )
                for o in bundle.organizations
            ]
            if org_params:
                con.executemany(
                    f"""
                    INSERT INTO {alias}.master_organizations VALUES
                    (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    org_params,
                )

            contact_params = [
                (
                    c.contact_id,
                    c.canonical_org_id,
                    publication_version,
                    c.contact_type,
                    c.normalized_value,
                    c.normalized_role,
                    c.department,
                    c.validation_status,
                    float(c.confidence_score),
                )
                for c in bundle.contacts
            ]
            if contact_params:
                con.executemany(
                    f"""
                    INSERT INTO {alias}.master_contacts VALUES
                    (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    contact_params,
                )

        snapshots = self._lake.list_snapshots()
        latest_snapshot_id = int(snapshots[-1]["snapshot_id"]) if snapshots else 0
        return DuckLakeCommitResult(
            snapshot_id=latest_snapshot_id,
            org_rows_written=len(bundle.organizations),
            contact_rows_written=len(bundle.contacts),
            catalog_path=str(self._lake.catalog_path),
        )

    def fetch_published_org_hashes(self, canonical_org_ids: list[str]) -> dict[str, str]:
        """Query DuckLake master_organizations hashes for parity verification."""
        if not canonical_org_ids:
            return {}
        alias = self._lake.alias
        placeholders = ", ".join(["?"] * len(canonical_org_ids))
        with self._lake.connect() as con:
            tables = {
                row[0]
                for row in con.execute(
                    f"SELECT table_name FROM information_schema.tables WHERE table_catalog = '{alias}'"
                ).fetchall()
            }
            if "master_organizations" not in tables:
                return {}
            rows = con.execute(
                f"""
                SELECT canonical_org_id, record_sha256
                FROM {alias}.master_organizations
                WHERE canonical_org_id IN ({placeholders})
                """,
                canonical_org_ids,
            ).fetchall()
        return {str(r[0]): str(r[1]) for r in rows}

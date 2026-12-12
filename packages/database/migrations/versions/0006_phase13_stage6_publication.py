"""Phase 13 Stage 6 tables in publication_ledger: manifests, master_company_records, outbox, ledger.

Revision ID: 0006_phase13_publication
Revises: 0005_phase12_validation
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0006_phase13_publication"
down_revision: Union[str, Sequence[str], None] = "0005_phase12_validation"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.create_table(
        "publication_manifests",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("publication_version", sa.String(length=64), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("approved_org_count", sa.Integer(), nullable=False),
        sa.Column("published_org_count", sa.Integer(), nullable=False),
        sa.Column("published_contact_count", sa.Integer(), nullable=False),
        sa.Column("snapshot_sha256", sa.String(length=64), nullable=False),
        sa.Column("ducklake_snapshot_id", sa.Integer(), nullable=True),
        sa.Column("parquet_object_uri", sa.String(length=500), nullable=True),
        sa.Column("contacts_parquet_uri", sa.String(length=500), nullable=True),
        sa.Column("manifest_object_uri", sa.String(length=500), nullable=True),
        sa.Column("manifest_payload_json", _JSONType, nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_publication_manifests"),
        sa.UniqueConstraint("publication_version", name="uq_pub_manifest_version"),
        sa.UniqueConstraint("idempotency_key", name="uq_pub_manifest_idem_key"),
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_manifest_status",
        "publication_manifests",
        ["status"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_manifest_run_id",
        "publication_manifests",
        ["run_id"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_manifest_snap_sha",
        "publication_manifests",
        ["snapshot_sha256"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )

    op.create_table(
        "master_company_records",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_id", sa.String(length=64), nullable=False),
        sa.Column("latest_manifest_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("latest_publication_version", sa.String(length=64), nullable=False),
        sa.Column("canonical_name", sa.String(length=300), nullable=False),
        sa.Column("primary_domain", sa.String(length=255), nullable=True),
        sa.Column("normalized_phone", sa.String(length=64), nullable=True),
        sa.Column("country_code", sa.String(length=8), nullable=True),
        sa.Column("state_code", sa.String(length=32), nullable=True),
        sa.Column("city", sa.String(length=150), nullable=True),
        sa.Column("postal_code", sa.String(length=32), nullable=True),
        sa.Column("primary_industry", sa.String(length=150), nullable=True),
        sa.Column("taxonomy_code", sa.String(length=32), nullable=True),
        sa.Column("quality_score", sa.Float(), nullable=False),
        sa.Column("validation_version", sa.String(length=50), nullable=False),
        sa.Column("record_sha256", sa.String(length=64), nullable=False),
        sa.Column("approved_contacts_count", sa.Integer(), nullable=False),
        sa.Column("publication_status", sa.String(length=32), nullable=False),
        sa.Column("profile_json", _JSONType, nullable=False),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["canonical_org_uuid"],
            [f"{DatabaseDomain.IDENTITY_RESOLUTION.value}.canonical_organizations.id"],
            name="fk_master_co_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["latest_manifest_id"],
            [f"{DatabaseDomain.PUBLICATION_LEDGER.value}.publication_manifests.id"],
            name="fk_master_co_manifest_id",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_master_company_records"),
        sa.UniqueConstraint("canonical_org_uuid", name="uq_master_co_canon_org_uuid"),
        sa.UniqueConstraint("canonical_org_id", name="uq_master_co_canon_org_id"),
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_master_co_country_state",
        "master_company_records",
        ["country_code", "state_code"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_master_co_pub_ver",
        "master_company_records",
        ["latest_publication_version"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_master_co_status",
        "master_company_records",
        ["publication_status"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )

    op.create_table(
        "publication_outbox",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("manifest_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("outbox_key", sa.String(length=128), nullable=False),
        sa.Column("event_type", sa.String(length=80), nullable=False),
        sa.Column("target_sink", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("payload_json", _JSONType, nullable=False),
        sa.Column("dispatched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["manifest_id"],
            [f"{DatabaseDomain.PUBLICATION_LEDGER.value}.publication_manifests.id"],
            name="fk_pub_outbox_manifest_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_publication_outbox"),
        sa.UniqueConstraint("outbox_key", name="uq_pub_outbox_key"),
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_outbox_manifest_id",
        "publication_outbox",
        ["manifest_id"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_outbox_status",
        "publication_outbox",
        ["status"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )

    op.create_table(
        "operation_ledger",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("manifest_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("operation_key", sa.String(length=128), nullable=False),
        sa.Column("step_name", sa.String(length=80), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("artifact_uri", sa.String(length=500), nullable=True),
        sa.Column("checksum_sha256", sa.String(length=64), nullable=True),
        sa.Column("details_json", _JSONType, nullable=False),
        sa.Column(
            "occurred_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["manifest_id"],
            [f"{DatabaseDomain.PUBLICATION_LEDGER.value}.publication_manifests.id"],
            name="fk_pub_op_manifest_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_operation_ledger"),
        sa.UniqueConstraint("operation_key", name="uq_pub_op_ledger_key"),
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_op_manifest_id",
        "operation_ledger",
        ["manifest_id"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.create_index(
        "ix_pub_op_step_status",
        "operation_ledger",
        ["step_name", "status"],
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )


def downgrade() -> None:
    op.drop_index(
        "ix_pub_op_step_status",
        table_name="operation_ledger",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_index(
        "ix_pub_op_manifest_id",
        table_name="operation_ledger",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_table("operation_ledger", schema=DatabaseDomain.PUBLICATION_LEDGER.value)

    op.drop_index(
        "ix_pub_outbox_status",
        table_name="publication_outbox",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_index(
        "ix_pub_outbox_manifest_id",
        table_name="publication_outbox",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_table("publication_outbox", schema=DatabaseDomain.PUBLICATION_LEDGER.value)

    op.drop_index(
        "ix_master_co_status",
        table_name="master_company_records",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_index(
        "ix_master_co_pub_ver",
        table_name="master_company_records",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_index(
        "ix_master_co_country_state",
        table_name="master_company_records",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_table("master_company_records", schema=DatabaseDomain.PUBLICATION_LEDGER.value)

    op.drop_index(
        "ix_pub_manifest_snap_sha",
        table_name="publication_manifests",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_index(
        "ix_pub_manifest_run_id",
        table_name="publication_manifests",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_index(
        "ix_pub_manifest_status",
        table_name="publication_manifests",
        schema=DatabaseDomain.PUBLICATION_LEDGER.value,
    )
    op.drop_table("publication_manifests", schema=DatabaseDomain.PUBLICATION_LEDGER.value)

"""Phase 12 Stage 5 tables: validation_results and quarantine_records in validation_quality.

Revision ID: 0005_phase12_validation
Revises: 0004_phase11_contacts
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0005_phase12_validation"
down_revision: Union[str, Sequence[str], None] = "0004_phase11_contacts"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.create_table(
        "validation_results",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("validation_version", sa.String(length=50), nullable=False),
        sa.Column("decision", sa.String(length=32), nullable=False),
        sa.Column("approved_for_publication", sa.Boolean(), nullable=False),
        sa.Column("quality_score", sa.Float(), nullable=False),
        sa.Column("field_score", sa.Float(), nullable=False),
        sa.Column("provenance_score", sa.Float(), nullable=False),
        sa.Column("freshness_score", sa.Float(), nullable=False),
        sa.Column("contact_score", sa.Float(), nullable=False),
        sa.Column("duplicate_check_passed", sa.Boolean(), nullable=False),
        sa.Column("freshness_passed", sa.Boolean(), nullable=False),
        sa.Column("provenance_passed", sa.Boolean(), nullable=False),
        sa.Column("failed_rules_json", _JSONType, nullable=False),
        sa.Column("warnings_json", _JSONType, nullable=False),
        sa.Column("field_checks_json", _JSONType, nullable=False),
        sa.Column("duplicate_conflicts_json", _JSONType, nullable=False),
        sa.Column("revalidation_count", sa.Integer(), nullable=False),
        sa.Column(
            "validated_at",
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
            name="fk_val_res_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_validation_results"),
        sa.UniqueConstraint(
            "canonical_org_uuid",
            "validation_version",
            name="uq_val_res_org_ver",
        ),
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.create_index(
        "ix_val_res_org_uuid",
        "validation_results",
        ["canonical_org_uuid"],
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.create_index(
        "ix_val_res_decision",
        "validation_results",
        ["decision"],
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.create_index(
        "ix_val_res_approved",
        "validation_results",
        ["approved_for_publication"],
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.create_index(
        "ix_val_res_run_id",
        "validation_results",
        ["run_id"],
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )

    op.create_table(
        "quarantine_records",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("canonical_org_uuid", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("validation_result_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("quarantine_reason", sa.String(length=160), nullable=False),
        sa.Column("severity", sa.String(length=32), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("failed_rules_json", _JSONType, nullable=False),
        sa.Column("quarantine_artifact_uri", sa.String(length=500), nullable=True),
        sa.Column("revalidation_attempts", sa.Integer(), nullable=False),
        sa.Column(
            "quarantined_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("resolution_notes", sa.Text(), nullable=True),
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
            name="fk_quarantine_canon_org_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["validation_result_id"],
            [f"{DatabaseDomain.VALIDATION_QUALITY.value}.validation_results.id"],
            name="fk_quarantine_val_res_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_quarantine_records"),
        sa.UniqueConstraint("canonical_org_uuid", name="uq_quarantine_org_uuid"),
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.create_index(
        "ix_quarantine_status",
        "quarantine_records",
        ["status"],
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.create_index(
        "ix_quarantine_reason",
        "quarantine_records",
        ["quarantine_reason"],
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )


def downgrade() -> None:
    op.drop_index(
        "ix_quarantine_reason",
        table_name="quarantine_records",
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.drop_index(
        "ix_quarantine_status",
        table_name="quarantine_records",
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.drop_table("quarantine_records", schema=DatabaseDomain.VALIDATION_QUALITY.value)

    op.drop_index(
        "ix_val_res_run_id",
        table_name="validation_results",
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.drop_index(
        "ix_val_res_approved",
        table_name="validation_results",
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.drop_index(
        "ix_val_res_decision",
        table_name="validation_results",
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.drop_index(
        "ix_val_res_org_uuid",
        table_name="validation_results",
        schema=DatabaseDomain.VALIDATION_QUALITY.value,
    )
    op.drop_table("validation_results", schema=DatabaseDomain.VALIDATION_QUALITY.value)

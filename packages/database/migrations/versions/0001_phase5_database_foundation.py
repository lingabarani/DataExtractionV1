"""Phase 5 database foundation: logical domains, registry, raw, checkpoints, and audit tables.

Revision ID: 0001_phase5_foundation
Revises:
Create Date: 2026-12-09
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import ALL_DOMAINS, DatabaseDomain

revision: str = "0001_phase5_foundation"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    for schema_name in ALL_DOMAINS:
        op.execute(sa.text(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'))

    op.create_table(
        "sources",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("display_name", sa.String(length=200), nullable=False),
        sa.Column("channel", sa.String(length=50), nullable=False),
        sa.Column("connector_class", sa.String(length=200), nullable=False),
        sa.Column("country_scope", _JSONType, nullable=False),
        sa.Column("base_url", sa.String(length=500), nullable=True),
        sa.Column("auth_mode", sa.String(length=50), nullable=False),
        sa.Column("rate_limit_rps", sa.Float(), nullable=False),
        sa.Column("license_name", sa.String(length=200), nullable=False),
        sa.Column("attribution_text", sa.Text(), nullable=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("config_json", _JSONType, nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_sources"),
        sa.UniqueConstraint("source_key", name="uq_sources_source_key"),
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_source_registry_sources_channel",
        "sources",
        ["channel"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_source_registry_sources_source_key",
        "sources",
        ["source_key"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )

    op.create_table(
        "source_policies",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("policy_version", sa.String(length=40), nullable=False),
        sa.Column("approved", sa.Boolean(), nullable=False),
        sa.Column("approved_by", sa.String(length=120), nullable=True),
        sa.Column("approved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("allowed_countries", _JSONType, nullable=False),
        sa.Column("retention_days", sa.Integer(), nullable=False),
        sa.Column("allow_live_collection", sa.Boolean(), nullable=False),
        sa.Column("robots_required", sa.Boolean(), nullable=False),
        sa.Column("notes", sa.Text(), nullable=True),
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
            ["source_id"],
            [f"{DatabaseDomain.SOURCE_REGISTRY.value}.sources.id"],
            name="fk_source_policies_source_id_sources",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_source_policies"),
        sa.UniqueConstraint("source_id", "policy_version", name="uq_source_policies_source_version"),
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )
    op.create_index(
        "ix_source_registry_source_policies_source_id",
        "source_policies",
        ["source_id"],
        schema=DatabaseDomain.SOURCE_REGISTRY.value,
    )

    op.create_table(
        "raw_observations",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("source_channel", sa.String(length=50), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("external_record_id", sa.String(length=255), nullable=False),
        sa.Column("country_code", sa.String(length=8), nullable=True),
        sa.Column("state_code", sa.String(length=32), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("payload_json", _JSONType, nullable=False),
        sa.Column("raw_storage_uri", sa.String(length=500), nullable=True),
        sa.Column(
            "collected_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            [f"{DatabaseDomain.SOURCE_REGISTRY.value}.sources.id"],
            name="fk_raw_observations_source_id_sources",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_raw_observations"),
        sa.UniqueConstraint(
            "source_key",
            "external_record_id",
            "payload_sha256",
            name="uq_raw_observations_source_ext_hash",
        ),
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_observations_channel_collected",
        "raw_observations",
        ["source_channel", "collected_at"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_raw_observations_source_key",
        "raw_observations",
        ["source_key"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_raw_observations_run_id",
        "raw_observations",
        ["run_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_raw_observations_source_id",
        "raw_observations",
        ["source_id"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_raw_observations_source_channel",
        "raw_observations",
        ["source_channel"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_raw_observations_country_code",
        "raw_observations",
        ["country_code"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_raw_observations_state_code",
        "raw_observations",
        ["state_code"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )

    op.create_table(
        "collection_checkpoints",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("source_channel", sa.String(length=50), nullable=False),
        sa.Column("job_key", sa.String(length=255), nullable=False),
        sa.Column("region_code", sa.String(length=64), nullable=True),
        sa.Column("cursor_token", sa.String(length=500), nullable=True),
        sa.Column("tile_id", sa.String(length=120), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("records_collected", sa.Integer(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("checkpoint_state", _JSONType, nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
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
        sa.PrimaryKeyConstraint("id", name="pk_collection_checkpoints"),
        sa.UniqueConstraint("source_key", "job_key", name="uq_collection_checkpoints_source_job"),
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_collection_checkpoints_channel_status",
        "collection_checkpoints",
        ["source_channel", "status"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_collection_checkpoints_source_key",
        "collection_checkpoints",
        ["source_key"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_collection_checkpoints_source_channel",
        "collection_checkpoints",
        ["source_channel"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )
    op.create_index(
        "ix_raw_extraction_collection_checkpoints_region_code",
        "collection_checkpoints",
        ["region_code"],
        schema=DatabaseDomain.RAW_EXTRACTION.value,
    )

    op.create_table(
        "pipeline_runs",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=False),
        sa.Column("stage_name", sa.String(length=80), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=True),
        sa.Column("workflow_id", sa.String(length=200), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("metrics_json", _JSONType, nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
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
        sa.PrimaryKeyConstraint("id", name="pk_pipeline_runs"),
        sa.UniqueConstraint("run_id", name="uq_pipeline_runs_run_id"),
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_pipeline_runs_stage_name",
        "pipeline_runs",
        ["stage_name"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_pipeline_runs_run_id",
        "pipeline_runs",
        ["run_id"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_pipeline_runs_source_key",
        "pipeline_runs",
        ["source_key"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )

    op.create_table(
        "dead_letter_records",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("stage_name", sa.String(length=80), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("run_id", sa.String(length=100), nullable=True),
        sa.Column("external_record_id", sa.String(length=255), nullable=True),
        sa.Column("error_type", sa.String(length=120), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=False),
        sa.Column("payload_json", _JSONType, nullable=False),
        sa.Column("retry_count", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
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
        sa.PrimaryKeyConstraint("id", name="pk_dead_letter_records"),
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_dead_letter_stage_status",
        "dead_letter_records",
        ["stage_name", "status"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_dead_letter_records_stage_name",
        "dead_letter_records",
        ["stage_name"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_dead_letter_records_source_key",
        "dead_letter_records",
        ["source_key"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )
    op.create_index(
        "ix_staging_extraction_dead_letter_records_run_id",
        "dead_letter_records",
        ["run_id"],
        schema=DatabaseDomain.STAGING_EXTRACTION.value,
    )

    op.create_table(
        "audit_events",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=True),
        sa.Column("actor", sa.String(length=150), nullable=False),
        sa.Column("action", sa.String(length=120), nullable=False),
        sa.Column("resource_type", sa.String(length=100), nullable=False),
        sa.Column("resource_id", sa.String(length=255), nullable=True),
        sa.Column("correlation_id", sa.String(length=120), nullable=True),
        sa.Column("metadata_json", _JSONType, nullable=False),
        sa.Column(
            "occurred_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_audit_events"),
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_events_tenant_occurred",
        "audit_events",
        ["tenant_id", "occurred_at"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_compliance_audit_events_tenant_id",
        "audit_events",
        ["tenant_id"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_compliance_audit_events_action",
        "audit_events",
        ["action"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_compliance_audit_events_correlation_id",
        "audit_events",
        ["correlation_id"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )

    op.create_table(
        "field_provenance",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("entity_type", sa.String(length=64), nullable=False),
        sa.Column("entity_id", sa.String(length=255), nullable=False),
        sa.Column("field_name", sa.String(length=120), nullable=False),
        sa.Column("source_key", sa.String(length=100), nullable=False),
        sa.Column("observation_id", sa.Uuid(as_uuid=True), nullable=True),
        sa.Column("extraction_version", sa.String(length=50), nullable=False),
        sa.Column("confidence", sa.Float(), nullable=False),
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["observation_id"],
            [f"{DatabaseDomain.RAW_EXTRACTION.value}.raw_observations.id"],
            name="fk_field_provenance_observation_id_raw_observations",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_field_provenance"),
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_field_provenance_entity",
        "field_provenance",
        ["entity_type", "entity_id", "field_name"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_compliance_field_provenance_source_key",
        "field_provenance",
        ["source_key"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_compliance_field_provenance_observation_id",
        "field_provenance",
        ["observation_id"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )

    op.create_table(
        "suppression_entries",
        sa.Column("id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=100), nullable=True),
        sa.Column("hashed_identifier", sa.String(length=64), nullable=False),
        sa.Column("identifier_type", sa.String(length=50), nullable=False),
        sa.Column("reason", sa.String(length=120), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column(
            "requested_at",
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
        sa.PrimaryKeyConstraint("id", name="pk_suppression_entries"),
        sa.UniqueConstraint("hashed_identifier", "identifier_type", name="uq_suppression_hash_type"),
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_suppression_active_hash",
        "suppression_entries",
        ["hashed_identifier", "is_active"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )
    op.create_index(
        "ix_audit_compliance_suppression_entries_tenant_id",
        "suppression_entries",
        ["tenant_id"],
        schema=DatabaseDomain.AUDIT_COMPLIANCE.value,
    )


def downgrade() -> None:
    op.drop_table("suppression_entries", schema=DatabaseDomain.AUDIT_COMPLIANCE.value)
    op.drop_table("field_provenance", schema=DatabaseDomain.AUDIT_COMPLIANCE.value)
    op.drop_table("audit_events", schema=DatabaseDomain.AUDIT_COMPLIANCE.value)
    op.drop_table("dead_letter_records", schema=DatabaseDomain.STAGING_EXTRACTION.value)
    op.drop_table("pipeline_runs", schema=DatabaseDomain.STAGING_EXTRACTION.value)
    op.drop_table("collection_checkpoints", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_table("raw_observations", schema=DatabaseDomain.RAW_EXTRACTION.value)
    op.drop_table("source_policies", schema=DatabaseDomain.SOURCE_REGISTRY.value)
    op.drop_table("sources", schema=DatabaseDomain.SOURCE_REGISTRY.value)

    for schema_name in reversed(ALL_DOMAINS):
        op.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))

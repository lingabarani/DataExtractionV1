"""Add taxonomy_version_id pinning on gmaps_scrape_tasks and CSV export tracking on gmaps_discovered_businesses.

Revision ID: 0010_gmaps_csv_and_resume
Revises: 0009_gmaps_deep_extraction
Create Date: 2026-12-12
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from packages.database.domains import DatabaseDomain

revision: str = "0010_gmaps_csv_and_resume"
down_revision: Union[str, Sequence[str], None] = "0009_gmaps_deep_extraction"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_JSONType = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")
_RAW = DatabaseDomain.RAW_EXTRACTION.value
_SRC = DatabaseDomain.SOURCE_REGISTRY.value


def upgrade() -> None:
    op.add_column(
        "gmaps_scrape_tasks",
        sa.Column("taxonomy_version_id", sa.Uuid(as_uuid=True), nullable=True),
        schema=_RAW,
    )
    op.create_foreign_key(
        "fk_gm_task_tax_version_id",
        "gmaps_scrape_tasks",
        "taxonomy_versions",
        ["taxonomy_version_id"],
        ["id"],
        source_schema=_RAW,
        referent_schema=_SRC,
        ondelete="SET NULL",
    )
    op.add_column(
        "gmaps_discovered_businesses",
        sa.Column(
            "csv_export_status",
            sa.String(length=32),
            server_default="pending",
            nullable=False,
        ),
        schema=_RAW,
    )
    op.add_column(
        "gmaps_discovered_businesses",
        sa.Column(
            "csv_exported_sections_json",
            _JSONType,
            server_default=sa.text("'[]'"),
            nullable=False,
        ),
        schema=_RAW,
    )


def downgrade() -> None:
    op.drop_column("gmaps_discovered_businesses", "csv_exported_sections_json", schema=_RAW)
    op.drop_column("gmaps_discovered_businesses", "csv_export_status", schema=_RAW)
    op.drop_constraint(
        "fk_gm_task_tax_version_id",
        "gmaps_scrape_tasks",
        schema=_RAW,
        type_="foreignkey",
    )
    op.drop_column("gmaps_scrape_tasks", "taxonomy_version_id", schema=_RAW)

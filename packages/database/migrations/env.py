"""Alembic migration environment configured for multi-schema PostgreSQL domains."""

from __future__ import annotations

from logging.config import fileConfig
from typing import Any

from alembic import context
from sqlalchemy import engine_from_config, pool

import packages.database.models  # noqa: F401
from packages.core.config import get_settings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata

_MANAGED_SCHEMAS = set(ALL_DOMAINS)


def _get_url() -> str:
    configured = config.get_main_option("sqlalchemy.url")
    if configured:
        return configured
    return get_settings().postgres_dsn(driver="postgresql+psycopg2", masked=False)


def _include_name(
    name: str | None,
    type_: str,
    parent_names: Any,
) -> bool:
    if type_ == "schema":
        return name in _MANAGED_SCHEMAS
    if type_ == "table":
        schema_name = parent_names.get("schema_name") if parent_names else None
        return schema_name in _MANAGED_SCHEMAS
    return True


def _include_object(
    obj: Any,
    name: str | None,
    type_: str,
    reflected: bool,
    compare_to: Any,
) -> bool:
    if type_ == "table":
        schema = getattr(obj, "schema", None)
        return schema in _MANAGED_SCHEMAS
    return True


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode without an active DB connection."""
    url = _get_url()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_schemas=True,
        include_name=_include_name,
        include_object=_include_object,
        version_table_schema="public",
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode using configured Engine."""
    section = config.get_section(config.config_ini_section, {})
    section["sqlalchemy.url"] = _get_url()

    connectable = engine_from_config(
        section,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_schemas=True,
            include_name=_include_name,
            include_object=_include_object,
            version_table_schema="public",
        )

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()

"""PostgreSQL integration exports."""

from packages.integrations.postgres.client import check_postgres_health

__all__ = ["check_postgres_health"]

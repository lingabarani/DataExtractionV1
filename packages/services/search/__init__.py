"""Published organization search use cases."""
from __future__ import annotations

import psycopg2

from packages.core.exceptions import DatabaseUnavailableError, SearchUnavailableError
from packages.database.repositories.search import SearchFilters, SearchRepository


class SearchService:
    def __init__(self, repository: SearchRepository):
        self.repository = repository

    def search(self, tenant_id: str, filters: SearchFilters):
        try:
            return self.repository.search(tenant_id, filters)
        except (DatabaseUnavailableError, psycopg2.Error) as exc:
            raise SearchUnavailableError("Published search query failed") from exc

    def autocomplete(self, tenant_id: str, prefix: str, limit: int):
        try:
            return self.repository.autocomplete(tenant_id, prefix, limit)
        except (DatabaseUnavailableError, psycopg2.Error) as exc:
            raise SearchUnavailableError("Published autocomplete query failed") from exc

    def health(self, tenant_id: str):
        try:
            return self.repository.health(tenant_id)
        except (DatabaseUnavailableError, psycopg2.Error) as exc:
            raise SearchUnavailableError("Published search health probe failed") from exc

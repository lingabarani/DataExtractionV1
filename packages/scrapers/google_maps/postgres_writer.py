"""Compatibility exports for the canonical Google Maps integration and repository."""
from packages.integrations.google_maps.normalization import (
    CANONICAL_GMAPS_SOURCE, extract_domain_from_url, calculate_gmaps_quality_score, _normalize_country,
)
from packages.database.repositories.gmaps_writer import (
    upsert_gmaps_places_to_postgres, upsert_gmaps_people_to_postgres,
)

__all__ = [
    "CANONICAL_GMAPS_SOURCE", "extract_domain_from_url", "calculate_gmaps_quality_score",
    "upsert_gmaps_places_to_postgres", "upsert_gmaps_people_to_postgres",
]

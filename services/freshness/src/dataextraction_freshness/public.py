"""Field-level target freshness interface; no crawl or publication effects."""

from .application.refresh_record import classify_field_freshness, record_failed_attempt
from .domain.entities import FieldFreshnessState, FreshnessStatus

__all__ = [
    "FieldFreshnessState",
    "FreshnessStatus",
    "classify_field_freshness",
    "record_failed_attempt",
]

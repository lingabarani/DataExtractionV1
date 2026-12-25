"""Compatibility exports; canonical staging persistence lives in database.repositories."""
from packages.database.repositories.staging_writer import (
    upsert_staging_record, bulk_upsert_staging_records, bulk_upsert_working_records,
    upsert_master_locations, link_organization_locations,
)

__all__ = [
    "upsert_staging_record", "bulk_upsert_staging_records", "bulk_upsert_working_records",
    "upsert_master_locations", "link_organization_locations",
]

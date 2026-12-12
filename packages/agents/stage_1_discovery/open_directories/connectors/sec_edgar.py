"""First Open Directory connector: U.S. SEC EDGAR Official Public Company Dataset."""

from __future__ import annotations

from typing import Any

from packages.agents.stage_1_discovery.open_directories.framework import (
    ConfiguredOpenDirectoryConnector,
    DirectoryAuthConfig,
    DirectoryConnectorConfig,
    DirectoryKind,
    DirectoryPaginationConfig,
    FieldMappingRule,
    metadata_from_directory_config,
)

SEC_EDGAR_SOURCE_KEY = "sec_edgar_us"

SEC_EDGAR_CONFIG = DirectoryConnectorConfig(
    source_key=SEC_EDGAR_SOURCE_KEY,
    display_name="U.S. SEC EDGAR Public Company Registry",
    directory_kind=DirectoryKind.FEDERAL_REGISTRY,
    country_scope=("US",),
    base_url="https://data.sec.gov/submissions/",
    license_name="U.S. Public Domain (17 U.S.C. 105)",
    attribution_text="U.S. Securities and Exchange Commission — EDGAR Public Company Submissions",
    auth=DirectoryAuthConfig(
        mode="user_agent",
        header_name="User-Agent",
        settings_attr="sec_edgar_user_agent",
    ),
    pagination=DirectoryPaginationConfig(
        mode="offset",
        page_size=25,
        records_path="records",
        cursor_path="next_cursor",
        has_more_path="has_more",
    ),
    rate_limit_rps=5.0,
    retry_max_attempts=3,
    retention_days=365,
    external_id_paths=("cik",),
    country_path="country",
    state_path="state_of_incorporation",
    field_mappings=(
        FieldMappingRule("business_name", ("company_name", "name"), transform="strip", required=True),
        FieldMappingRule("registry_id", ("cik",), transform="strip", required=True),
        FieldMappingRule("ticker", ("ticker",), transform="upper"),
        FieldMappingRule("sic_code", ("sic",), transform="strip"),
        FieldMappingRule("category", ("sic_description",), transform="strip"),
        FieldMappingRule("country", ("country",), transform="upper"),
        FieldMappingRule("state", ("state_of_incorporation",), transform="upper"),
        FieldMappingRule("city", ("business_address.city",), transform="strip"),
        FieldMappingRule("postal_code", ("business_address.postal_code",), transform="strip"),
        FieldMappingRule("address", ("business_address.street",), transform="strip"),
        FieldMappingRule("website", ("website",), transform="strip"),
    ),
)

SEC_EDGAR_METADATA = metadata_from_directory_config(SEC_EDGAR_CONFIG)

SEC_EDGAR_FIXTURES: tuple[dict[str, Any], ...] = (
    {
        "cik": "0001900001",
        "company_name": "Lone Star Precision Manufacturing Corp",
        "ticker": "LSPM",
        "sic": "3590",
        "sic_description": "Industrial and Commercial Machinery",
        "country": "US",
        "state_of_incorporation": "TX",
        "business_address": {
            "street": "1420 Industrial Blvd",
            "city": "Austin",
            "postal_code": "78745",
        },
        "website": "https://lonestarprecision.example.com",
        "updated_at": "2026-12-01T00:00:00+00:00",
    },
    {
        "cik": "0001900002",
        "company_name": "Pacific Bay Enterprise Software Inc",
        "ticker": "PBES",
        "sic": "7372",
        "sic_description": "Prepackaged Software",
        "country": "US",
        "state_of_incorporation": "CA",
        "business_address": {
            "street": "520 Market St",
            "city": "San Francisco",
            "postal_code": "94104",
        },
        "website": "https://pacificbaysoft.example.com",
        "updated_at": "2026-12-02T00:00:00+00:00",
    },
    {
        "cik": "0001900003",
        "company_name": "Delaware Maritime Freight Holdings LLC",
        "ticker": "DMFH",
        "sic": "4412",
        "sic_description": "Deep Sea Foreign Transportation",
        "country": "US",
        "state_of_incorporation": "DE",
        "business_address": {
            "street": "900 N Market St",
            "city": "Wilmington",
            "postal_code": "19801",
        },
        "website": "https://delawarefreight.example.com",
        "updated_at": "2026-12-04T00:00:00+00:00",
    },
    {
        "cik": "0001900004",
        "company_name": "Cascade Biotech Diagnostics Inc",
        "ticker": "CBDI",
        "sic": "2835",
        "sic_description": "In Vitro and In Vivo Diagnostic Substances",
        "country": "US",
        "state_of_incorporation": "WA",
        "business_address": {
            "street": "400 Terry Ave N",
            "city": "Seattle",
            "postal_code": "98109",
        },
        "website": "https://cascadebiotech.example.com",
        "updated_at": "2026-12-05T00:00:00+00:00",
    },
)


def create_sec_edgar_connector() -> ConfiguredOpenDirectoryConnector:
    """Instantiate an independent U.S. SEC EDGAR directory connector."""
    return ConfiguredOpenDirectoryConnector(
        SEC_EDGAR_CONFIG,
        fixture_records=SEC_EDGAR_FIXTURES,
    )

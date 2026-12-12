"""Second Open Directory connector: Mexico INEGI DENUE Federal Business Registry."""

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

INEGI_DENUE_SOURCE_KEY = "inegi_denue_mx"

INEGI_DENUE_CONFIG = DirectoryConnectorConfig(
    source_key=INEGI_DENUE_SOURCE_KEY,
    display_name="Mexico INEGI DENUE Federal Business Registry",
    directory_kind=DirectoryKind.FEDERAL_REGISTRY,
    country_scope=("MX",),
    base_url="https://www.inegi.org.mx/app/api/denue/v1/consulta/Buscar/",
    license_name="INEGI Free Use Terms",
    attribution_text="INEGI — Directorio Estadistico Nacional de Unidades Economicas (DENUE)",
    auth=DirectoryAuthConfig(
        mode="query_token",
        query_param_name="token",
        settings_attr="denue_api_token",
    ),
    pagination=DirectoryPaginationConfig(
        mode="offset",
        page_size=25,
        records_path="records",
        cursor_path="next_cursor",
        has_more_path="has_more",
    ),
    rate_limit_rps=2.0,
    retry_max_attempts=3,
    retention_days=365,
    external_id_paths=("Id", "CLEE"),
    country_path="country",
    state_path="Entidad",
    field_mappings=(
        FieldMappingRule("business_name", ("Nombre",), transform="strip", required=True),
        FieldMappingRule("registry_id", ("CLEE", "Id"), transform="strip", required=True),
        FieldMappingRule("category", ("Clase_actividad",), transform="strip"),
        FieldMappingRule("country", ("country",), transform="upper"),
        FieldMappingRule("state", ("Entidad",), transform="upper"),
        FieldMappingRule("city", ("Municipio",), transform="strip"),
        FieldMappingRule("postal_code", ("CP",), transform="strip"),
        FieldMappingRule("phone", ("Telefono",), transform="strip"),
        FieldMappingRule("website", ("Sitio_internet",), transform="strip"),
        FieldMappingRule("latitude", ("Latitud",), transform="float"),
        FieldMappingRule("longitude", ("Longitud",), transform="float"),
    ),
)

INEGI_DENUE_METADATA = metadata_from_directory_config(INEGI_DENUE_CONFIG)

INEGI_DENUE_FIXTURES: tuple[dict[str, Any], ...] = (
    {
        "Id": "DENUE-CMX-9001",
        "CLEE": "0901511111000001",
        "Nombre": "Grupo Industrial Reforma SA de CV",
        "Clase_actividad": "Fabricacion de maquinaria industrial",
        "country": "MX",
        "Entidad": "CMX",
        "Municipio": "Cuauhtemoc",
        "CP": "06600",
        "Telefono": "+52-55-5550-0105",
        "Sitio_internet": "https://industrialreforma.example.mx",
        "Latitud": "19.4243",
        "Longitud": "-99.1642",
        "updated_at": "2026-12-03T00:00:00+00:00",
    },
    {
        "Id": "DENUE-NLE-9002",
        "CLEE": "1903911111000002",
        "Nombre": "Regio Automatizacion y Logistica SA de CV",
        "Clase_actividad": "Servicios de logistica y autotransporte",
        "country": "MX",
        "Entidad": "NLE",
        "Municipio": "Monterrey",
        "CP": "64000",
        "Telefono": "+52-81-5550-0106",
        "Sitio_internet": "https://regioauto.example.mx",
        "Latitud": "25.6694",
        "Longitud": "-100.3099",
        "updated_at": "2026-12-06T00:00:00+00:00",
    },
)


def create_inegi_denue_connector() -> ConfiguredOpenDirectoryConnector:
    """Instantiate an independent Mexico INEGI DENUE federal directory connector."""
    return ConfiguredOpenDirectoryConnector(
        INEGI_DENUE_CONFIG,
        fixture_records=INEGI_DENUE_FIXTURES,
    )

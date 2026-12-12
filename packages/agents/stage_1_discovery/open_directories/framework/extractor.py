"""Declarative JSON extraction rules and field mapper for Open Directory payloads."""

from __future__ import annotations

from typing import Any

from packages.agents.stage_1_discovery.base_connector import RawListingRecord, SourceChannel
from packages.agents.stage_1_discovery.open_directories.framework.config import (
    DirectoryConnectorConfig,
    FieldMappingRule,
)
from packages.core.exceptions import ValidationError


def extract_dot_path(payload: Any, path: str | None) -> Any:
    """Traverse dot-separated keys/indices safely inside JSON-like payloads."""
    if not path or path == "$":
        return payload
    current = payload
    for segment in path.split("."):
        if isinstance(current, dict):
            current = current.get(segment)
        elif isinstance(current, list):
            try:
                idx = int(segment)
            except ValueError:
                return None
            current = current[idx] if 0 <= idx < len(current) else None
        else:
            return None
        if current is None:
            return None
    return current


def _apply_transform(value: Any, transform: str | None) -> Any:
    if value is None or transform is None:
        return value
    if transform == "strip":
        return str(value).strip()
    if transform == "upper":
        return str(value).strip().upper()
    if transform == "lower":
        return str(value).strip().lower()
    if transform == "int":
        return int(value)
    if transform == "float":
        return float(value)
    return value


def _apply_mapping_rule(item: dict[str, Any], rule: FieldMappingRule) -> Any:
    for path in rule.source_paths:
        val = extract_dot_path(item, path)
        if val is not None and str(val).strip() != "":
            return _apply_transform(val, rule.transform)
    if rule.required:
        raise ValidationError(
            f"Missing required mapped field {rule.target_field!r} across paths {rule.source_paths}"
        )
    return None


def extract_directory_records(
    raw_response: dict[str, Any],
    *,
    config: DirectoryConnectorConfig,
    default_country: str | None = None,
    default_state: str | None = None,
) -> list[RawListingRecord]:
    """Apply extraction rules and field mappings cleanly while keeping raw payloads immutable."""
    container = extract_dot_path(raw_response, config.pagination.records_path)
    if container is None:
        return []
    if not isinstance(container, list):
        raise ValidationError(
            f"Expected list at extraction path {config.pagination.records_path!r} "
            f"for {config.source_key!r}"
        )

    records: list[RawListingRecord] = []
    seen_ids: set[str] = set()
    for entry in container:
        if not isinstance(entry, dict):
            continue

        ext_id: str | None = None
        for id_path in config.external_id_paths:
            candidate = extract_dot_path(entry, id_path)
            if candidate is not None and str(candidate).strip():
                ext_id = str(candidate).strip()
                break
        if not ext_id or ext_id in seen_ids:
            continue
        seen_ids.add(ext_id)

        mapped: dict[str, Any] = {}
        for rule in config.field_mappings:
            mapped[rule.target_field] = _apply_mapping_rule(entry, rule)

        country_val = extract_dot_path(entry, config.country_path) or default_country
        state_val = extract_dot_path(entry, config.state_path) or default_state
        country_str = str(country_val).upper() if country_val else None
        state_str = str(state_val).upper() if state_val else None

        records.append(
            RawListingRecord(
                external_record_id=ext_id,
                source_key=config.source_key,
                source_channel=SourceChannel.OPEN_DIRECTORY.value,
                country_code=country_str,
                state_code=state_str,
                raw_payload=dict(entry),
                extracted_fields={
                    **mapped,
                    "directory_kind": config.directory_kind.value,
                    "license_name": config.license_name,
                    "attribution": config.attribution_text,
                },
            )
        )
    return records

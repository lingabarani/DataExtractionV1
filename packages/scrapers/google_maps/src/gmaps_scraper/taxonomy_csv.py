"""Pure Google Maps B2B taxonomy CSV validator and multilingual query helper.

Consolidated from the verified pure subset of `roshan/taxonomy.py` with zero
SQLAlchemy or parallel-schema dependencies.
"""

from __future__ import annotations

import csv
import io
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_REQUIRED_COLUMNS: frozenset[str] = frozenset(
    {
        "category_id",
        "category_name",
        "subcategory_id",
        "subcategory_name",
        "level_3_id",
        "level_3_name",
        "primary_search_query",
        "country_applicability",
        "search_language",
        "parent_category_id",
        "is_active",
    }
)


@dataclass(frozen=True)
class TaxonomySearchTarget:
    """Normalized active search target (General Search or Subcategory/Level 3)."""

    category_id: str
    category_name: str
    subcategory_id: str
    subcategory_name: str
    level_3_id: str | None
    level_3_name: str | None
    is_general_search: bool
    primary_query: str
    alternative_queries: tuple[str, ...]
    search_query_template: str | None
    search_query_es: str | None
    search_language: str
    google_places_type: str | None
    country_applicability: tuple[str, ...] = field(default_factory=tuple)


def _parse_bool(raw: str | None) -> bool:
    return (raw or "").strip().lower() in {"1", "true", "yes", "y"}


def _split_semicolon(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [part.strip() for part in raw.split(";") if part.strip()]


def extract_csv_from_bytes(filename: str, raw_bytes: bytes) -> tuple[str, bytes]:
    """Extract the first CSV member if a ZIP archive is supplied; otherwise pass through."""
    if filename.lower().endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(raw_bytes), "r") as zf:
            csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if not csv_names:
                raise ValueError(f"No CSV file inside taxonomy archive: {filename}")
            return Path(csv_names[0]).name, zf.read(csv_names[0])
    return Path(filename).name, raw_bytes


def parse_taxonomy_csv_bytes(filename: str, raw_bytes: bytes) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
    """Parse and validate taxonomy CSV (or ZIP containing CSV) bytes."""
    _, csv_bytes = extract_csv_from_bytes(filename, raw_bytes)
    text = csv_bytes.decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(text)))
    return validate_taxonomy_csv_rows(rows)


def validate_taxonomy_csv_rows(rows: list[dict[str, str]]) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
    """Validate hierarchy, duplicates, and incomplete mappings across CSV taxonomy rows."""
    if not rows:
        raise ValueError("Taxonomy CSV is empty")

    actual_cols = set(rows[0].keys())
    missing_cols = sorted(_REQUIRED_COLUMNS - actual_cols)
    if missing_cols:
        raise ValueError(f"Taxonomy CSV missing required columns: {missing_cols}")

    seen_keys: set[tuple[str, str, str]] = set()
    l2_pairs: set[tuple[str, str]] = set()
    parsed: list[dict[str, Any]] = []
    warnings: list[str] = []
    missing_es_count = 0
    missing_isic_naics_count = 0

    for idx, row in enumerate(rows, start=1):
        cat_id = (row.get("category_id") or "").strip()
        cat_name = (row.get("category_name") or "").strip()
        sub_id = (row.get("subcategory_id") or "").strip()
        sub_name = (row.get("subcategory_name") or "").strip()
        l3_id = (row.get("level_3_id") or "").strip()
        l3_name = (row.get("level_3_name") or "").strip() or None
        parent_id = (row.get("parent_category_id") or "").strip()

        if not cat_id or not cat_name or not sub_id or not sub_name:
            raise ValueError(f"Taxonomy row {idx} missing category or subcategory identifier/name")

        dedupe_key = (cat_id, sub_id, l3_id)
        if dedupe_key in seen_keys:
            raise ValueError(f"Duplicate taxonomy key at row {idx}: {dedupe_key}")
        seen_keys.add(dedupe_key)

        if not l3_id:
            l2_pairs.add((cat_id, sub_id))

        is_gen = sub_id.endswith("_GEN")
        if not parent_id:
            parent_id = sub_id if l3_id else cat_id
            warnings.append(f"Row {idx} ({sub_id}) missing parent_category_id; defaulted to {parent_id}")
        elif not l3_id and parent_id != cat_id:
            raise ValueError(
                f"Taxonomy row {idx} ({sub_id}) invalid parent_category_id={parent_id!r}, expected {cat_id!r}"
            )
        elif l3_id and parent_id != sub_id:
            raise ValueError(
                f"Taxonomy L3 row {idx} ({l3_id}) invalid parent_category_id={parent_id!r}, expected {sub_id!r}"
            )

        primary_query = (row.get("primary_search_query") or "").strip()
        if not primary_query:
            primary_query = l3_name or sub_name
            warnings.append(
                f"Row {idx} ({l3_id or sub_id}) missing primary_search_query; using name fallback {primary_query!r}"
            )

        countries = [c.upper() for c in _split_semicolon(row.get("country_applicability"))]
        if not countries:
            countries = ["US", "MX"]
            warnings.append(f"Row {idx} ({sub_id}) missing country_applicability; defaulted to US;MX")

        es_query = (row.get("search_query_es") or "").strip() or None
        if es_query is None and "MX" in countries:
            missing_es_count += 1
        if not (row.get("isic_code") or "").strip() or not (row.get("naics_code") or "").strip():
            missing_isic_naics_count += 1

        parsed.append(
            {
                "category_id": cat_id,
                "category_name": cat_name,
                "subcategory_id": sub_id,
                "subcategory_name": sub_name,
                "level_3_id": l3_id,
                "level_3_name": l3_name,
                "parent_category_id": parent_id,
                "is_general_search": is_gen,
                "is_active": _parse_bool(row.get("is_active")),
                "primary_search_query": primary_query,
                "alternative_search_queries": _split_semicolon(row.get("alternative_search_queries")),
                "synonyms": _split_semicolon(row.get("synonyms")),
                "search_query_template": (row.get("search_query_template") or "").strip() or None,
                "search_query_es": es_query,
                "search_language": (row.get("search_language") or "en").strip() or "en",
                "country_applicability": countries,
                "google_places_type": (row.get("google_places_type") or "").strip() or None,
            }
        )

    orphan_l3 = [
        r["level_3_id"]
        for r in parsed
        if r["level_3_id"] and (r["category_id"], r["subcategory_id"]) not in l2_pairs
    ]
    if orphan_l3:
        warnings.append(
            f"{len(orphan_l3)} Level-3 rows reference subcategory parents not present as standalone L2 rows."
        )
    if missing_es_count > 0:
        warnings.append(
            f"{missing_es_count} MX-applicable taxonomy rows lack search_query_es; falling back to template."
        )
    if missing_isic_naics_count > 0:
        warnings.append(
            f"{missing_isic_naics_count} taxonomy rows carry pending ISIC/NAICS mapping codes."
        )

    return parsed, tuple(warnings)


def build_localized_search_query(
    *,
    primary_query: str,
    country_code: str,
    state_name: str,
    search_query_es: str | None = None,
    search_query_template: str | None = None,
) -> tuple[str, str, str]:
    """Return `(query_text, hl, gl)` localized for US (`en`/`us`) or Mexico (`es`/`mx`)."""
    cc = country_code.strip().upper()
    if cc == "MX":
        term = (search_query_es or primary_query).strip()
        return f"{term} en {state_name}, Mexico", "es", "mx"
    if search_query_template and "{location}" in search_query_template:
        return search_query_template.replace("{location}", f"{state_name}, United States"), "en", "us"
    return f"{primary_query.strip()} in {state_name}, United States", "en", "us"


__all__ = [
    "TaxonomySearchTarget",
    "extract_csv_from_bytes",
    "parse_taxonomy_csv_bytes",
    "validate_taxonomy_csv_rows",
    "build_localized_search_query",
]

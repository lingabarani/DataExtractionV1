"""Google Maps Stage 1 B2B taxonomy CSV validator, importer, and query planner."""

from __future__ import annotations

import csv
import hashlib
import io
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.core.config import REPO_ROOT
from packages.core.exceptions import ValidationError
from packages.database.models import TaxonomyEntry, TaxonomyImportVersion
from packages.database.repositories import GoogleMapsStage1Repository

DEFAULT_TAXONOMY_CSV_PATH = (
    REPO_ROOT / "data" / "taxonomy" / "global_b2b_google_maps_taxonomy_v2_expanded.csv"
)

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
class TaxonomyValidationReport:
    """Validation and import summary for a Google Maps B2B taxonomy CSV."""

    version_id: UUID | None
    version_label: str
    file_sha256: str
    already_imported: bool
    total_rows: int
    main_categories_count: int
    general_rows_count: int
    subcategory_rows_count: int
    level3_rows_count: int
    active_rows_count: int
    inactive_rows_count: int
    warnings: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class TaxonomySearchTarget:
    """Normalized active search target (General Search or Subcategory/Level 3)."""

    entry_id: UUID | None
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
    country_applicability: tuple[str, ...]


@dataclass(frozen=True)
class MainCategoryExecutionGroup:
    """Ordered targets for one main category: general search first, then active subcategories."""

    category_id: str
    category_name: str
    targets: tuple[TaxonomySearchTarget, ...]


def _parse_bool(raw: str | None) -> bool:
    return (raw or "").strip().lower() in {"true", "1", "yes", "y"}


def _split_semicolon(raw: str | None) -> list[str]:
    if not raw:
        return []
    parts = [p.strip() for p in raw.replace("|", ";").split(";")]
    return [p for p in parts if p]


def _read_taxonomy_bytes(source_path: Path) -> tuple[str, bytes]:
    if not source_path.exists():
        raise ValidationError(f"Taxonomy source file not found: {source_path}")
    if source_path.suffix.lower() == ".zip":
        with zipfile.ZipFile(source_path, "r") as zf:
            csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if not csv_names:
                raise ValidationError(f"No CSV file inside taxonomy archive: {source_path}")
            return Path(csv_names[0]).name, zf.read(csv_names[0])
    return source_path.name, source_path.read_bytes()


def validate_taxonomy_csv_rows(rows: list[dict[str, str]]) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
    """Validate hierarchy, duplicates, and incomplete mappings across CSV taxonomy rows."""
    if not rows:
        raise ValidationError("Taxonomy CSV is empty")

    actual_cols = set(rows[0].keys())
    missing_cols = sorted(_REQUIRED_COLUMNS - actual_cols)
    if missing_cols:
        raise ValidationError(f"Taxonomy CSV missing required columns: {missing_cols}")

    seen_keys: set[tuple[str, str, str]] = set()
    main_cats: set[str] = set()
    l2_pairs: set[tuple[str, str]] = set()
    parsed: list[dict[str, Any]] = []
    warnings: list[str] = []

    missing_isic_naics_count = 0
    missing_es_count = 0

    for idx, row in enumerate(rows, start=1):
        cat_id = (row.get("category_id") or "").strip()
        cat_name = (row.get("category_name") or "").strip()
        sub_id = (row.get("subcategory_id") or "").strip()
        sub_name = (row.get("subcategory_name") or "").strip()
        l3_id = (row.get("level_3_id") or "").strip()
        l3_name = (row.get("level_3_name") or "").strip() or None
        parent_id = (row.get("parent_category_id") or "").strip()

        if not cat_id or not cat_name or not sub_id or not sub_name:
            raise ValidationError(f"Taxonomy row {idx} missing category or subcategory identifier/name")

        dedupe_key = (cat_id, sub_id, l3_id)
        if dedupe_key in seen_keys:
            raise ValidationError(f"Duplicate taxonomy key at row {idx}: {dedupe_key}")
        seen_keys.add(dedupe_key)

        main_cats.add(cat_id)
        if not l3_id:
            l2_pairs.add((cat_id, sub_id))

        is_gen = sub_id.endswith("_GEN")
        if not parent_id:
            parent_id = sub_id if l3_id else cat_id
            warnings.append(f"Row {idx} ({sub_id}) missing parent_category_id; defaulted to {parent_id}")
        elif not l3_id and parent_id != cat_id:
            raise ValidationError(
                f"Taxonomy row {idx} ({sub_id}) invalid parent_category_id={parent_id!r}, expected {cat_id!r}"
            )
        elif l3_id and parent_id != sub_id:
            raise ValidationError(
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
                "alternative_search_queries_json": _split_semicolon(
                    row.get("alternative_search_queries")
                ),
                "synonyms_json": _split_semicolon(row.get("synonyms")),
                "search_query_template": (row.get("search_query_template") or "").strip() or None,
                "search_query_es": es_query,
                "search_language": (row.get("search_language") or "en").strip() or "en",
                "country_applicability_json": countries,
                "google_places_type": (row.get("google_places_type") or "").strip() or None,
                "google_type_classification": (row.get("google_type_classification") or "").strip()
                or None,
                "business_description": (row.get("business_description") or "").strip() or None,
                "metadata_json": {
                    "example_businesses": (row.get("example_businesses") or "").strip() or None,
                    "isic_code": (row.get("isic_code") or "").strip() or None,
                    "naics_code": (row.get("naics_code") or "").strip() or None,
                    "nace_code": (row.get("nace_code") or "").strip() or None,
                    "isic_revision": (row.get("isic_revision") or "").strip() or None,
                    "naics_version": (row.get("naics_version") or "").strip() or None,
                    "mapping_confidence": (row.get("mapping_confidence") or "").strip() or None,
                    "country_specific_name": (row.get("country_specific_name") or "").strip()
                    or None,
                },
            }
        )

    # Validate Level 3 -> Level 2 parent existence
    orphan_l3 = [
        r["level_3_id"]
        for r in parsed
        if r["level_3_id"] and (r["category_id"], r["subcategory_id"]) not in l2_pairs
    ]
    if orphan_l3:
        warnings.append(
            f"{len(orphan_l3)} Level-3 rows reference subcategory parents not present as standalone L2 rows (preserving under direct subcategory_id)."
        )

    if missing_es_count > 0:
        warnings.append(
            f"{missing_es_count} MX-applicable taxonomy rows lack search_query_es; bilingual query builder will fall back to Spanish template around primary term."
        )
    if missing_isic_naics_count > 0:
        warnings.append(
            f"{missing_isic_naics_count} taxonomy rows carry pending ISIC/NAICS mapping codes (preserved cleanly as null metadata)."
        )

    return parsed, tuple(warnings)


def _extract_csv_from_bytes(filename: str, raw_bytes: bytes) -> tuple[str, bytes]:
    if filename.lower().endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(raw_bytes), "r") as zf:
            csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if not csv_names:
                raise ValidationError(f"No CSV file inside taxonomy archive: {filename}")
            return Path(csv_names[0]).name, zf.read(csv_names[0])
    return Path(filename).name, raw_bytes


def import_taxonomy_bytes(
    session: Session,
    *,
    filename: str,
    raw_bytes: bytes,
    version_label: str | None = None,
    activate: bool = True,
) -> TaxonomyValidationReport:
    """Import and validate an uploaded Google Maps B2B taxonomy CSV/ZIP idempotently."""
    resolved_name, csv_bytes = _extract_csv_from_bytes(filename, raw_bytes)
    file_sha = hashlib.sha256(csv_bytes).hexdigest()
    repo = GoogleMapsStage1Repository(session)

    existing = repo.get_taxonomy_version_by_sha(file_sha)
    if existing is not None:
        if activate and not existing.is_active:
            for ver in session.scalars(select(TaxonomyImportVersion)).all():
                ver.is_active = ver.id == existing.id
            session.flush()
        rows_db = list(
            session.scalars(
                select(TaxonomyEntry).where(TaxonomyEntry.taxonomy_version_id == existing.id)
            ).all()
        )
        return TaxonomyValidationReport(
            version_id=existing.id,
            version_label=existing.version_label,
            file_sha256=existing.file_sha256,
            already_imported=True,
            total_rows=existing.total_rows,
            main_categories_count=existing.main_categories_count,
            general_rows_count=sum(1 for r in rows_db if r.is_general_search),
            subcategory_rows_count=sum(1 for r in rows_db if not r.is_general_search and not r.level_3_id),
            level3_rows_count=sum(1 for r in rows_db if bool(r.level_3_id)),
            active_rows_count=existing.active_rows_count,
            inactive_rows_count=existing.total_rows - existing.active_rows_count,
            warnings=tuple(existing.validation_warnings_json),
        )

    csv_text = csv_bytes.decode("utf-8-sig")
    raw_rows = list(csv.DictReader(io.StringIO(csv_text)))
    parsed_rows, warnings = validate_taxonomy_csv_rows(raw_rows)

    if activate:
        for ver in session.scalars(select(TaxonomyImportVersion)).all():
            ver.is_active = False

    resolved_label = version_label or f"taxonomy-{file_sha[:10]}"
    main_cats = {r["category_id"] for r in parsed_rows}
    active_count = sum(1 for r in parsed_rows if r["is_active"])

    version_row = TaxonomyImportVersion(
        version_label=resolved_label,
        source_filename=resolved_name,
        file_sha256=file_sha,
        total_rows=len(parsed_rows),
        main_categories_count=len(main_cats),
        active_rows_count=active_count,
        is_active=activate,
        validation_warnings_json=list(warnings),
    )
    session.add(version_row)
    session.flush()

    for item in parsed_rows:
        session.add(
            TaxonomyEntry(
                taxonomy_version_id=version_row.id,
                **item,
            )
        )
    session.flush()

    return TaxonomyValidationReport(
        version_id=version_row.id,
        version_label=resolved_label,
        file_sha256=file_sha,
        already_imported=False,
        total_rows=len(parsed_rows),
        main_categories_count=len(main_cats),
        general_rows_count=sum(1 for r in parsed_rows if r["is_general_search"]),
        subcategory_rows_count=sum(
            1 for r in parsed_rows if not r["is_general_search"] and not r["level_3_id"]
        ),
        level3_rows_count=sum(1 for r in parsed_rows if bool(r["level_3_id"])),
        active_rows_count=active_count,
        inactive_rows_count=len(parsed_rows) - active_count,
        warnings=warnings,
    )


def import_taxonomy_file(
    session: Session,
    *,
    source_path: Path = DEFAULT_TAXONOMY_CSV_PATH,
    version_label: str | None = None,
    activate: bool = True,
) -> TaxonomyValidationReport:
    """Import and validate the Google Maps B2B taxonomy CSV/ZIP idempotently into PostgreSQL."""
    filename, raw_bytes = _read_taxonomy_bytes(source_path)
    return import_taxonomy_bytes(
        session,
        filename=filename,
        raw_bytes=raw_bytes,
        version_label=version_label,
        activate=activate,
    )


def build_category_execution_plan(
    entries: list[TaxonomyEntry],
    *,
    country_code: str,
    include_subcategories: bool = True,
    max_subcategories_per_category: int | None = None,
) -> list[MainCategoryExecutionGroup]:
    """Group active country-applicable entries so each category runs General Search then Subcategories."""
    target_country = country_code.strip().upper()
    by_cat: dict[str, list[TaxonomyEntry]] = {}
    cat_names: dict[str, str] = {}

    for entry in entries:
        if not entry.is_active:
            continue
        applicable = {c.upper() for c in (entry.country_applicability_json or [])}
        if applicable and target_country not in applicable:
            continue
        by_cat.setdefault(entry.category_id, []).append(entry)
        cat_names[entry.category_id] = entry.category_name

    groups: list[MainCategoryExecutionGroup] = []
    for cat_id in sorted(by_cat.keys()):
        cat_rows = sorted(
            by_cat[cat_id],
            key=lambda e: (not e.is_general_search, e.subcategory_id, e.level_3_id),
        )
        generals = [e for e in cat_rows if e.is_general_search]
        subs = [e for e in cat_rows if not e.is_general_search]
        if not include_subcategories:
            subs = []
        elif max_subcategories_per_category is not None:
            subs = subs[: max(0, max_subcategories_per_category)]

        ordered = generals + subs
        if not ordered:
            continue
        targets = tuple(
            TaxonomySearchTarget(
                entry_id=e.id,
                category_id=e.category_id,
                category_name=e.category_name,
                subcategory_id=e.subcategory_id,
                subcategory_name=e.subcategory_name,
                level_3_id=e.level_3_id or None,
                level_3_name=e.level_3_name,
                is_general_search=e.is_general_search,
                primary_query=e.primary_search_query,
                alternative_queries=tuple(e.alternative_search_queries_json or []),
                search_query_template=e.search_query_template,
                search_query_es=e.search_query_es,
                search_language=e.search_language,
                google_places_type=e.google_places_type,
                country_applicability=tuple(e.country_applicability_json or ["US", "MX"]),
            )
            for e in ordered
        )
        groups.append(
            MainCategoryExecutionGroup(
                category_id=cat_id,
                category_name=cat_names[cat_id],
                targets=targets,
            )
        )
    return groups


def build_localized_search_query(
    target: TaxonomySearchTarget,
    *,
    country_code: str,
    state_name: str,
    language_preference: str | None = None,
) -> tuple[str, str]:
    """Select English or Spanish Google Maps search text honoring taxonomy metadata."""
    cc = country_code.strip().upper()
    pref = (language_preference or ("es" if cc == "MX" else "en")).lower()

    if cc == "MX" and pref == "es":
        if target.search_query_es:
            raw_es = target.search_query_es
            query_text = (
                raw_es.replace("{city}", "")
                .replace("{state_or_entity}", state_name)
                .replace("{country}", "México")
                .replace(" ,", ",")
                .replace("en ,", "en")
            )
            cleaned = " ".join(query_text.split()).strip(" ,")
            return cleaned, "es"
        base = target.primary_query.replace("near me", "").strip() or target.subcategory_name
        return f"{base} en {state_name}, México", "es"

    base = target.primary_query.replace("near me", "").strip() or target.subcategory_name
    country_label = "USA" if cc == "US" else "Mexico"
    return f"{base} in {state_name}, {country_label}", "en"

"""Thread/async-safe 7-file CSV persistence per (country, state, category) for Stage 1 Google Maps."""

from __future__ import annotations

import asyncio
import csv
import json
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from packages.core.config import REPO_ROOT
from packages.core.exceptions import StorageError
from packages.database.models import (
    GoogleMapsBusinessAttribute,
    GoogleMapsBusinessMedia,
    GoogleMapsBusinessProduct,
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsDiscoveredBusiness,
)

CSV_FILENAMES: tuple[str, ...] = (
    "businesses.csv",
    "business_details.csv",
    "reviews.csv",
    "services.csv",
    "products.csv",
    "attributes.csv",
    "media.csv",
)

_LINKING_FIELDS: tuple[str, ...] = (
    "business_id",
    "place_id",
    "collection_run_id",
    "country_code",
    "state_code",
    "category_id",
    "tile_id",
    "collected_at",
)

CSV_HEADERS: dict[str, tuple[str, ...]] = {
    "businesses.csv": _LINKING_FIELDS
    + (
        "state_name",
        "category_name",
        "subcategory_id",
        "subcategory_name",
        "level_3_id",
        "cid",
        "ftid",
        "business_name",
        "primary_category",
        "additional_categories",
        "address",
        "city",
        "postal_code",
        "latitude",
        "longitude",
        "phone",
        "international_phone",
        "website",
        "listing_url",
        "rating",
        "review_count",
        "raw_observation_id",
    ),
    "business_details.csv": _LINKING_FIELDS
    + (
        "business_name",
        "business_type",
        "business_status",
        "establishment_info",
        "description",
        "street_address",
        "street_number",
        "street_name",
        "county_district",
        "location_map_url",
        "plus_code",
        "branch_info",
        "additional_phones",
        "appointment_url",
        "booking_url",
        "contact_url",
        "emails",
        "timezone",
        "is_open_now",
        "temporarily_closed",
        "permanently_closed",
        "opening_hours_json",
        "special_hours_json",
        "holiday_hours_json",
        "rating_distribution_json",
        "price_info",
        "popular_times_json",
        "live_busyness_json",
        "questions_answers_json",
        "highlights_json",
        "announcements_json",
        "detail_extraction_status",
        "completeness_percent",
        "section_statuses_json",
        "detail_raw_observation_id",
        "extracted_at",
    ),
    "reviews.csv": _LINKING_FIELDS
    + (
        "review_id",
        "reviewer_name",
        "reviewer_profile_url",
        "reviewer_profile_id",
        "review_text",
        "star_rating",
        "published_at",
        "relative_time",
        "review_language",
        "reviewer_photos_json",
        "likes_count",
        "owner_response",
        "owner_response_date",
        "review_url",
        "page_number",
        "raw_observation_id",
    ),
    "services.csv": _LINKING_FIELDS
    + (
        "service_name",
        "service_category",
        "service_description",
        "price_info",
        "service_url",
        "booking_info",
        "raw_observation_id",
    ),
    "products.csv": _LINKING_FIELDS
    + (
        "product_name",
        "product_category",
        "product_description",
        "price_text",
        "currency",
        "image_url",
        "product_url",
        "is_menu_item",
        "raw_observation_id",
    ),
    "attributes.csv": _LINKING_FIELDS
    + (
        "attribute_group",
        "attribute_key",
        "attribute_value",
        "raw_observation_id",
    ),
    "media.csv": _LINKING_FIELDS
    + (
        "photo_id",
        "photo_url",
        "photo_category",
        "description",
        "source_name",
        "raw_observation_id",
    ),
}


@dataclass(frozen=True)
class CsvExportResult:
    """Audit summary of CSV rows written for one business or section."""

    output_dir: Path
    rows_written: int
    exported_sections: tuple[str, ...]
    file_row_counts: dict[str, int] = field(default_factory=dict)
    file_paths: dict[str, str] = field(default_factory=dict)


def _safe_seg(raw: str) -> str:
    cleaned = "".join(ch if (ch.isalnum() or ch in ("-", "_")) else "_" for ch in raw.strip())
    return cleaned or "default"


def _row_dedupe_key(filename: str, row: dict[str, Any]) -> tuple[str, ...]:
    run_id = str(row.get("collection_run_id") or "")
    biz_id = str(row.get("business_id") or "")
    if filename == "businesses.csv":
        return (run_id, biz_id)
    if filename == "business_details.csv":
        return (run_id, biz_id)
    if filename == "reviews.csv":
        return (run_id, biz_id, str(row.get("review_id") or ""))
    if filename == "services.csv":
        return (run_id, biz_id, str(row.get("service_category") or ""), str(row.get("service_name") or ""))
    if filename == "products.csv":
        return (run_id, biz_id, str(row.get("product_category") or ""), str(row.get("product_name") or ""))
    if filename == "attributes.csv":
        return (run_id, biz_id, str(row.get("attribute_group") or ""), str(row.get("attribute_key") or ""))
    if filename == "media.csv":
        return (run_id, biz_id, str(row.get("photo_id") or ""))
    return (run_id, biz_id)


def _json_cell(val: Any) -> str:
    if val is None:
        return ""
    return json.dumps(val, ensure_ascii=False, sort_keys=True)


def _linking_dict(business: GoogleMapsDiscoveredBusiness) -> dict[str, Any]:
    return {
        "business_id": str(business.id),
        "place_id": business.place_id,
        "collection_run_id": business.run_id,
        "country_code": business.country_code,
        "state_code": business.state_code,
        "category_id": business.category_id,
        "tile_id": business.tile_id,
        "collected_at": business.collected_at.isoformat() if business.collected_at else "",
    }


class GoogleMapsCsvExporter:
    """Coordinated, idempotent 7-CSV writer partitioned by (country, state, category)."""

    def __init__(self, *, output_root: Path | None = None) -> None:
        base = (output_root or (REPO_ROOT / "data" / "processed" / "google_maps")).resolve()
        self.output_root = base
        self.output_root.mkdir(parents=True, exist_ok=True)
        self._locks: dict[Path, asyncio.Lock] = {}
        self._thread_locks: dict[Path, threading.Lock] = {}
        self._thread_locks_guard = threading.Lock()
        self._seen_keys: dict[Path, set[tuple[str, ...]]] = {}

    def category_dir(
        self,
        *,
        country_code: str,
        state_code: str,
        category_id: str,
    ) -> Path:
        target = (
            self.output_root
            / _safe_seg(country_code.upper())
            / _safe_seg(state_code.upper())
            / _safe_seg(category_id)
        ).resolve()
        if not target.is_relative_to(self.output_root):
            raise StorageError("Path traversal prevented in Google Maps CSV exporter")
        target.mkdir(parents=True, exist_ok=True)
        return target

    def _get_thread_lock(self, file_path: Path) -> threading.Lock:
        with self._thread_locks_guard:
            lock = self._thread_locks.get(file_path)
            if lock is None:
                lock = threading.Lock()
                self._thread_locks[file_path] = lock
            return lock

    def _get_lock(self, file_path: Path) -> asyncio.Lock:
        lock = self._locks.get(file_path)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[file_path] = lock
        return lock

    def _load_seen_keys(self, file_path: Path, filename: str) -> set[tuple[str, ...]]:
        cached = self._seen_keys.get(file_path)
        if cached is not None:
            return cached
        keys: set[tuple[str, ...]] = set()
        if file_path.exists():
            with file_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    keys.add(_row_dedupe_key(filename, row))
        self._seen_keys[file_path] = keys
        return keys

    def append_rows_sync(
        self,
        *,
        country_code: str,
        state_code: str,
        category_id: str,
        filename: str,
        rows: list[dict[str, Any]],
    ) -> int:
        """Append unique rows atomically to a target category CSV file."""
        if filename not in CSV_HEADERS:
            raise StorageError(f"Unsupported Google Maps CSV table: {filename!r}")
        if not rows:
            return 0

        cat_dir = self.category_dir(
            country_code=country_code,
            state_code=state_code,
            category_id=category_id,
        )
        file_path = cat_dir / filename
        headers = CSV_HEADERS[filename]
        with self._get_thread_lock(file_path):
            seen = self._load_seen_keys(file_path, filename)

            to_write: list[dict[str, Any]] = []
            for r in rows:
                key = _row_dedupe_key(filename, r)
                if key in seen:
                    continue
                seen.add(key)
                to_write.append(r)

            if not to_write:
                return 0

            write_header = not file_path.exists() or file_path.stat().st_size == 0
            last_perm_exc: PermissionError | None = None
            for attempt in range(3):
                try:
                    with file_path.open("a", encoding="utf-8", newline="") as fh:
                        writer = csv.DictWriter(fh, fieldnames=headers, extrasaction="ignore")
                        if write_header:
                            writer.writeheader()
                        for row in to_write:
                            writer.writerow(row)
                    last_perm_exc = None
                    break
                except PermissionError as exc:
                    last_perm_exc = exc
                    if attempt < 2:
                        time.sleep(0.05 * (attempt + 1))
            if last_perm_exc is not None:
                raise last_perm_exc
            return len(to_write)

    async def append_rows(
        self,
        *,
        country_code: str,
        state_code: str,
        category_id: str,
        filename: str,
        rows: list[dict[str, Any]],
    ) -> int:
        """Coroutine-safe locked append into one category CSV file."""
        cat_dir = self.category_dir(
            country_code=country_code,
            state_code=state_code,
            category_id=category_id,
        )
        file_path = cat_dir / filename
        async with self._get_lock(file_path):
            return self.append_rows_sync(
                country_code=country_code,
                state_code=state_code,
                category_id=category_id,
                filename=filename,
                rows=rows,
            )

    def ensure_category_files_sync(
        self,
        *,
        country_code: str,
        state_code: str,
        category_id: str,
    ) -> Path:
        """Ensure all 7 CSV files exist with headers inside the category folder."""
        cat_dir = self.category_dir(
            country_code=country_code,
            state_code=state_code,
            category_id=category_id,
        )
        for fname, headers in CSV_HEADERS.items():
            fpath = cat_dir / fname
            if not fpath.exists():
                with fpath.open("w", encoding="utf-8", newline="") as fh:
                    writer = csv.DictWriter(fh, fieldnames=headers)
                    writer.writeheader()
        return cat_dir

    async def export_discovery_row(self, business: GoogleMapsDiscoveredBusiness) -> int:
        link = _linking_dict(business)
        row = {
            **link,
            "state_name": business.state_name,
            "category_name": business.category_name,
            "subcategory_id": business.subcategory_id,
            "subcategory_name": business.subcategory_name,
            "level_3_id": business.level_3_id or "",
            "cid": business.cid or "",
            "ftid": business.ftid or "",
            "business_name": business.business_name,
            "primary_category": business.primary_category or "",
            "additional_categories": _json_cell(business.additional_categories_json),
            "address": business.address or "",
            "city": business.city or "",
            "postal_code": business.postal_code or "",
            "latitude": business.latitude if business.latitude is not None else "",
            "longitude": business.longitude if business.longitude is not None else "",
            "phone": business.phone or "",
            "international_phone": business.international_phone or "",
            "website": business.website or "",
            "listing_url": business.listing_url or "",
            "rating": business.rating if business.rating is not None else "",
            "review_count": business.review_count if business.review_count is not None else "",
            "raw_observation_id": str(business.raw_observation_id),
        }
        return await self.append_rows(
            country_code=business.country_code,
            state_code=business.state_code,
            category_id=business.category_id,
            filename="businesses.csv",
            rows=[row],
        )

    async def export_business_bundle(
        self,
        *,
        business: GoogleMapsDiscoveredBusiness,
        reviews: list[GoogleMapsBusinessReview],
        services: list[GoogleMapsBusinessService],
        products: list[GoogleMapsBusinessProduct],
        attributes: list[GoogleMapsBusinessAttribute],
        media: list[GoogleMapsBusinessMedia],
    ) -> CsvExportResult:
        """Persist all 7 CSV tables safely for one completely processed business."""
        self.ensure_category_files_sync(
            country_code=business.country_code,
            state_code=business.state_code,
            category_id=business.category_id,
        )
        link = _linking_dict(business)
        cat_dir = self.category_dir(
            country_code=business.country_code,
            state_code=business.state_code,
            category_id=business.category_id,
        )
        total_written = 0
        sections_written: list[str] = []
        file_row_counts: dict[str, int] = {fname: 0 for fname in CSV_FILENAMES}
        file_paths: dict[str, str] = {fname: str(cat_dir / fname) for fname in CSV_FILENAMES}

        # 1. businesses.csv
        w_biz = await self.export_discovery_row(business)
        total_written += w_biz
        file_row_counts["businesses.csv"] = w_biz
        sections_written.append("businesses")

        # 2. business_details.csv
        detail_row = {
            **link,
            "business_name": business.business_name,
            "business_type": business.business_type or "",
            "business_status": business.business_status or "",
            "establishment_info": business.establishment_info or "",
            "description": business.description or "",
            "street_address": business.street_address or "",
            "street_number": business.street_number or "",
            "street_name": business.street_name or "",
            "county_district": business.county_district or "",
            "location_map_url": business.location_map_url or "",
            "plus_code": business.plus_code or "",
            "branch_info": business.branch_info or "",
            "additional_phones": _json_cell(business.additional_phones_json),
            "appointment_url": business.appointment_url or "",
            "booking_url": business.booking_url or "",
            "contact_url": business.contact_url or "",
            "emails": _json_cell(business.emails_json),
            "timezone": business.timezone or "",
            "is_open_now": business.is_open_now if business.is_open_now is not None else "",
            "temporarily_closed": (
                business.temporarily_closed if business.temporarily_closed is not None else ""
            ),
            "permanently_closed": (
                business.permanently_closed if business.permanently_closed is not None else ""
            ),
            "opening_hours_json": _json_cell(business.opening_hours_json),
            "special_hours_json": _json_cell(business.special_hours_json),
            "holiday_hours_json": _json_cell(business.holiday_hours_json),
            "rating_distribution_json": _json_cell(business.rating_distribution_json),
            "price_info": business.price_info or "",
            "popular_times_json": _json_cell(business.popular_times_json),
            "live_busyness_json": _json_cell(business.live_busyness_json),
            "questions_answers_json": _json_cell(business.questions_answers_json),
            "highlights_json": _json_cell(business.highlights_json),
            "announcements_json": _json_cell(business.announcements_json),
            "detail_extraction_status": business.detail_extraction_status,
            "completeness_percent": business.completeness_percent,
            "section_statuses_json": _json_cell(business.section_statuses_json),
            "detail_raw_observation_id": (
                str(business.detail_raw_observation_id)
                if business.detail_raw_observation_id
                else ""
            ),
            "extracted_at": business.extracted_at.isoformat() if business.extracted_at else "",
        }
        w_det = await self.append_rows(
            country_code=business.country_code,
            state_code=business.state_code,
            category_id=business.category_id,
            filename="business_details.csv",
            rows=[detail_row],
        )
        total_written += w_det
        file_row_counts["business_details.csv"] = w_det
        sections_written.append("business_details")

        # 3. reviews.csv
        if reviews:
            rev_rows = [
                {
                    **link,
                    "review_id": r.review_id,
                    "reviewer_name": r.reviewer_name or "",
                    "reviewer_profile_url": r.reviewer_profile_url or "",
                    "reviewer_profile_id": r.reviewer_profile_id or "",
                    "review_text": r.review_text or "",
                    "star_rating": r.star_rating if r.star_rating is not None else "",
                    "published_at": r.published_at.isoformat() if r.published_at else "",
                    "relative_time": r.relative_time or "",
                    "review_language": r.review_language or "",
                    "reviewer_photos_json": _json_cell(r.reviewer_photos_json),
                    "likes_count": r.likes_count if r.likes_count is not None else "",
                    "owner_response": r.owner_response or "",
                    "owner_response_date": (
                        r.owner_response_date.isoformat() if r.owner_response_date else ""
                    ),
                    "review_url": r.review_url or "",
                    "page_number": r.page_number,
                    "raw_observation_id": str(r.raw_observation_id) if r.raw_observation_id else "",
                }
                for r in reviews
            ]
            w_rev = await self.append_rows(
                country_code=business.country_code,
                state_code=business.state_code,
                category_id=business.category_id,
                filename="reviews.csv",
                rows=rev_rows,
            )
            total_written += w_rev
            file_row_counts["reviews.csv"] = w_rev
            sections_written.append("reviews")

        # 4. services.csv
        if services:
            svc_rows = [
                {
                    **link,
                    "service_name": s.service_name,
                    "service_category": s.service_category,
                    "service_description": s.service_description or "",
                    "price_info": s.price_info or "",
                    "service_url": s.service_url or "",
                    "booking_info": s.booking_info or "",
                    "raw_observation_id": str(s.raw_observation_id) if s.raw_observation_id else "",
                }
                for s in services
            ]
            w_svc = await self.append_rows(
                country_code=business.country_code,
                state_code=business.state_code,
                category_id=business.category_id,
                filename="services.csv",
                rows=svc_rows,
            )
            total_written += w_svc
            file_row_counts["services.csv"] = w_svc
            sections_written.append("services")

        # 5. products.csv
        if products:
            prod_rows = [
                {
                    **link,
                    "product_name": p.product_name,
                    "product_category": p.product_category,
                    "product_description": p.product_description or "",
                    "price_text": p.price_text or "",
                    "currency": p.currency or "",
                    "image_url": p.image_url or "",
                    "product_url": p.product_url or "",
                    "is_menu_item": p.is_menu_item,
                    "raw_observation_id": str(p.raw_observation_id) if p.raw_observation_id else "",
                }
                for p in products
            ]
            w_prod = await self.append_rows(
                country_code=business.country_code,
                state_code=business.state_code,
                category_id=business.category_id,
                filename="products.csv",
                rows=prod_rows,
            )
            total_written += w_prod
            file_row_counts["products.csv"] = w_prod
            sections_written.append("products")

        # 6. attributes.csv
        if attributes:
            attr_rows = [
                {
                    **link,
                    "attribute_group": a.attribute_group,
                    "attribute_key": a.attribute_key,
                    "attribute_value": a.attribute_value,
                    "raw_observation_id": str(a.raw_observation_id) if a.raw_observation_id else "",
                }
                for a in attributes
            ]
            w_attr = await self.append_rows(
                country_code=business.country_code,
                state_code=business.state_code,
                category_id=business.category_id,
                filename="attributes.csv",
                rows=attr_rows,
            )
            total_written += w_attr
            file_row_counts["attributes.csv"] = w_attr
            sections_written.append("attributes")

        # 7. media.csv
        if media:
            media_rows = [
                {
                    **link,
                    "photo_id": m.photo_id,
                    "photo_url": m.photo_url,
                    "photo_category": m.photo_category,
                    "description": m.description or "",
                    "source_name": m.source_name,
                    "raw_observation_id": str(m.raw_observation_id) if m.raw_observation_id else "",
                }
                for m in media
            ]
            w_med = await self.append_rows(
                country_code=business.country_code,
                state_code=business.state_code,
                category_id=business.category_id,
                filename="media.csv",
                rows=media_rows,
            )
            total_written += w_med
            file_row_counts["media.csv"] = w_med
            sections_written.append("media")

        return CsvExportResult(
            output_dir=cat_dir,
            rows_written=total_written,
            exported_sections=tuple(sections_written),
            file_row_counts=file_row_counts,
            file_paths=file_paths,
        )

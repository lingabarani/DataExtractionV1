"""Repository for Stage 1 Google Maps taxonomy, internal geo tiles, tasks, and business rows."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import func, select

from packages.agents.stage_1_discovery.google_maps.deep_models import (
    ALL_EXTRACTION_SECTIONS,
    BusinessDetailExtraction,
    ExtractedReviewItem,
    compute_completeness_percent,
    derive_overall_detail_status,
)
from packages.database.models.google_maps import (
    GoogleMapsBusinessAttribute,
    GoogleMapsBusinessMedia,
    GoogleMapsBusinessProduct,
    GoogleMapsBusinessReservation,
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsCsvExportLedger,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsRunBudget,
    GoogleMapsScrapeTask,
    GoogleMapsSearchPage,
    GoogleMapsSectionCheckpoint,
    TaxonomyEntry,
    TaxonomyImportVersion,
)
from packages.database.repositories.audit import AuditProvenanceRepository
from packages.database.repositories.base import BaseRepository


class GoogleMapsStage1Repository(BaseRepository[GoogleMapsScrapeTask]):
    """Manages Google Maps taxonomy entries, geo tiles, task checkpoints, and parsed businesses."""

    model = GoogleMapsScrapeTask

    def get_taxonomy_version_by_sha(self, file_sha256: str) -> TaxonomyImportVersion | None:
        stmt = select(TaxonomyImportVersion).where(
            TaxonomyImportVersion.file_sha256 == file_sha256
        )
        return self.session.scalar(stmt)

    def get_active_taxonomy_version(self) -> TaxonomyImportVersion | None:
        stmt = (
            select(TaxonomyImportVersion)
            .where(TaxonomyImportVersion.is_active.is_(True))
            .order_by(TaxonomyImportVersion.created_at.desc())
            .limit(1)
        )
        return self.session.scalar(stmt)

    def get_taxonomy_version(self, version_id: UUID) -> TaxonomyImportVersion | None:
        return self.session.get(TaxonomyImportVersion, version_id)

    def list_root_tiles_for_state(
        self,
        *,
        country_code: str,
        state_code: str,
    ) -> list[GoogleMapsGeoTile]:
        stmt = (
            select(GoogleMapsGeoTile)
            .where(
                GoogleMapsGeoTile.country_code == country_code.strip().upper(),
                GoogleMapsGeoTile.state_code == state_code.strip().upper(),
                GoogleMapsGeoTile.boundary_method == "polygon_grid",
            )
            .order_by(GoogleMapsGeoTile.row_idx.asc(), GoogleMapsGeoTile.col_idx.asc())
        )
        return list(self.session.scalars(stmt).all())

    def list_active_entries_for_country(
        self,
        *,
        version_id: UUID,
        country_code: str,
        category_ids: list[str] | None = None,
    ) -> list[TaxonomyEntry]:
        stmt = (
            select(TaxonomyEntry)
            .where(
                TaxonomyEntry.taxonomy_version_id == version_id,
                TaxonomyEntry.is_active.is_(True),
            )
            .order_by(
                TaxonomyEntry.category_id.asc(),
                TaxonomyEntry.is_general_search.desc(),
                TaxonomyEntry.subcategory_id.asc(),
                TaxonomyEntry.level_3_id.asc(),
            )
        )
        if category_ids:
            stmt = stmt.where(TaxonomyEntry.category_id.in_(category_ids))
        target = country_code.strip().upper()
        entries = list(self.session.scalars(stmt).all())
        return [
            e
            for e in entries
            if not e.country_applicability_json
            or target in {c.upper() for c in e.country_applicability_json}
        ]

    def upsert_geo_tile(
        self,
        *,
        tile_id: str,
        country_code: str,
        state_code: str,
        state_name: str,
        row_idx: int,
        col_idx: int,
        min_lat: float,
        max_lat: float,
        min_lon: float,
        max_lon: float,
        center_lat: float,
        center_lon: float,
        radius_km: float,
        overlap_km: float,
        boundary_method: str,
        clipped_area_ratio: float = 1.0,
        polygon_wkt: str | None = None,
        metadata_json: dict[str, Any] | None = None,
    ) -> GoogleMapsGeoTile:
        from sqlalchemy import text

        existing = self.session.scalar(
            select(GoogleMapsGeoTile).where(GoogleMapsGeoTile.tile_id == tile_id)
        )
        if existing is not None:
            existing.min_lat = min_lat
            existing.max_lat = max_lat
            existing.min_lon = min_lon
            existing.max_lon = max_lon
            existing.center_lat = center_lat
            existing.center_lon = center_lon
            existing.radius_km = radius_km
            existing.overlap_km = overlap_km
            existing.boundary_method = boundary_method
            existing.clipped_area_ratio = clipped_area_ratio
            if polygon_wkt is not None:
                existing.polygon_wkt = polygon_wkt
            existing.metadata_json = dict(metadata_json or {})
            self.session.flush()
            target_row = existing
        else:
            row = GoogleMapsGeoTile(
                tile_id=tile_id,
                country_code=country_code,
                state_code=state_code,
                state_name=state_name,
                row_idx=row_idx,
                col_idx=col_idx,
                min_lat=min_lat,
                max_lat=max_lat,
                min_lon=min_lon,
                max_lon=max_lon,
                center_lat=center_lat,
                center_lon=center_lon,
                radius_km=radius_km,
                overlap_km=overlap_km,
                boundary_method=boundary_method,
                clipped_area_ratio=clipped_area_ratio,
                polygon_wkt=polygon_wkt,
                metadata_json=dict(metadata_json or {}),
            )
            self.session.add(row)
            self.session.flush()
            target_row = row

        if (
            polygon_wkt
            and self.session.bind is not None
            and self.session.bind.dialect.name == "postgresql"
        ):
            self.session.execute(
                text(
                    "UPDATE raw_extraction.gmaps_geo_tiles "
                    "SET geom = ST_GeomFromText(:wkt, 4326) WHERE id = :tid"
                ),
                {"wkt": polygon_wkt, "tid": target_row.id},
            )
        return target_row

    def get_or_create_task(
        self,
        *,
        run_id: str,
        task_key: str,
        source_id: UUID,
        taxonomy_entry_id: UUID | None,
        geo_tile_uuid: UUID | None,
        country_code: str,
        state_code: str,
        state_name: str,
        category_id: str,
        category_name: str,
        subcategory_id: str,
        subcategory_name: str,
        level_3_id: str | None,
        tile_id: str,
        search_query: str,
        search_language: str,
        taxonomy_version_id: UUID | None = None,
        parent_task_id: UUID | None = None,
    ) -> tuple[GoogleMapsScrapeTask, bool]:
        existing = self.session.scalar(
            select(GoogleMapsScrapeTask).where(
                GoogleMapsScrapeTask.run_id == run_id,
                GoogleMapsScrapeTask.task_key == task_key,
            )
        )
        if existing is not None:
            if taxonomy_version_id is not None and existing.taxonomy_version_id is None:
                existing.taxonomy_version_id = taxonomy_version_id
            if parent_task_id is not None and existing.parent_task_id is None:
                existing.parent_task_id = parent_task_id
            return existing, False

        row = GoogleMapsScrapeTask(
            run_id=run_id,
            task_key=task_key,
            source_id=source_id,
            taxonomy_entry_id=taxonomy_entry_id,
            taxonomy_version_id=taxonomy_version_id,
            geo_tile_uuid=geo_tile_uuid,
            parent_task_id=parent_task_id,
            country_code=country_code,
            state_code=state_code,
            state_name=state_name,
            category_id=category_id,
            category_name=category_name,
            subcategory_id=subcategory_id,
            subcategory_name=subcategory_name,
            level_3_id=level_3_id,
            tile_id=tile_id,
            search_query=search_query,
            search_language=search_language,
            status="pending",
        )
        return self.add(row), True

    def mark_task_status(
        self,
        task: GoogleMapsScrapeTask,
        *,
        status: str,
        pages_fetched: int | None = None,
        records_discovered: int | None = None,
        zero_result_flag: bool | None = None,
        retry_count: int | None = None,
        cursor_token: str | None = None,
        error_type: str | None = None,
        last_error: str | None = None,
        response_metadata_json: dict[str, Any] | None = None,
        pagination_status: str | None = None,
        coverage_status: str | None = None,
        subdivision_reason: str | None = None,
    ) -> GoogleMapsScrapeTask:
        now = datetime.now(timezone.utc)
        task.status = status
        if status in {"running", "searching"} and task.started_at is None:
            task.started_at = now
        if status in {
            "completed",
            "completed_zero_results",
            "limit_reached",
            "coverage_uncertain",
            "max_depth_reached",
            "failed",
            "blocked",
            "cancelled",
        }:
            task.completed_at = now
        if pages_fetched is not None:
            task.pages_fetched = pages_fetched
        if records_discovered is not None:
            task.records_discovered = records_discovered
        if zero_result_flag is not None:
            task.zero_result_flag = zero_result_flag
        if retry_count is not None:
            task.retry_count = retry_count
        if cursor_token is not None:
            task.cursor_token = cursor_token
        task.error_type = error_type
        task.last_error = last_error
        if response_metadata_json is not None:
            task.response_metadata_json = dict(response_metadata_json)
        if pagination_status is not None:
            task.pagination_status = pagination_status
        if coverage_status is not None:
            task.coverage_status = coverage_status
        if subdivision_reason is not None:
            task.subdivision_reason = subdivision_reason
        self.session.flush()
        return task

    def upsert_discovered_business(
        self,
        *,
        raw_observation_id: UUID,
        task_id: UUID,
        taxonomy_entry_id: UUID | None,
        source_id: UUID,
        run_id: str,
        country_code: str,
        state_code: str,
        state_name: str,
        category_id: str,
        category_name: str,
        subcategory_id: str,
        subcategory_name: str,
        level_3_id: str | None,
        tile_id: str,
        place_id: str,
        cid: str | None,
        ftid: str | None,
        business_name: str,
        primary_category: str | None,
        additional_categories: list[str],
        address: str | None,
        city: str | None,
        postal_code: str | None,
        latitude: float | None,
        longitude: float | None,
        phone: str | None,
        international_phone: str | None,
        website: str | None,
        listing_url: str | None,
        rating: float | None,
        review_count: int | None,
        business_status: str | None,
        description: str | None,
        opening_hours: dict[str, Any] | None,
        price_info: str | None,
        services: list[str],
        attributes: dict[str, Any],
        metadata: dict[str, Any],
    ) -> tuple[GoogleMapsDiscoveredBusiness, bool]:
        existing = self.session.scalar(
            select(GoogleMapsDiscoveredBusiness).where(
                GoogleMapsDiscoveredBusiness.task_id == task_id,
                GoogleMapsDiscoveredBusiness.place_id == place_id,
            )
        )
        if existing is not None:
            return existing, False

        row = GoogleMapsDiscoveredBusiness(
            raw_observation_id=raw_observation_id,
            task_id=task_id,
            taxonomy_entry_id=taxonomy_entry_id,
            source_id=source_id,
            run_id=run_id,
            country_code=country_code,
            state_code=state_code,
            state_name=state_name,
            category_id=category_id,
            category_name=category_name,
            subcategory_id=subcategory_id,
            subcategory_name=subcategory_name,
            level_3_id=level_3_id,
            tile_id=tile_id,
            place_id=place_id,
            cid=cid,
            ftid=ftid,
            business_name=business_name,
            primary_category=primary_category,
            additional_categories_json=list(additional_categories),
            address=address,
            city=city,
            postal_code=postal_code,
            latitude=latitude,
            longitude=longitude,
            phone=phone,
            international_phone=international_phone,
            website=website,
            listing_url=listing_url,
            rating=rating,
            review_count=review_count,
            business_status=business_status,
            description=description,
            opening_hours_json=opening_hours,
            price_info=price_info,
            services_json=list(services),
            attributes_json=dict(attributes),
            metadata_json=dict(metadata),
        )
        self.session.add(row)
        self.session.flush()
        return row, True

    def count_businesses_for_category(
        self,
        *,
        run_id: str | None = None,
        country_code: str,
        state_code: str,
        category_id: str,
    ) -> int:
        stmt = (
            select(func.count())
            .select_from(GoogleMapsDiscoveredBusiness)
            .where(
                GoogleMapsDiscoveredBusiness.country_code == country_code,
                GoogleMapsDiscoveredBusiness.state_code == state_code,
                GoogleMapsDiscoveredBusiness.category_id == category_id,
            )
        )
        if run_id is not None:
            stmt = stmt.where(GoogleMapsDiscoveredBusiness.run_id == run_id)
        return int(self.session.scalar(stmt) or 0)

    def get_section_checkpoint(
        self,
        *,
        discovered_business_id: UUID,
        section_name: str,
    ) -> GoogleMapsSectionCheckpoint | None:
        return self.session.scalar(
            select(GoogleMapsSectionCheckpoint).where(
                GoogleMapsSectionCheckpoint.discovered_business_id == discovered_business_id,
                GoogleMapsSectionCheckpoint.section_name == section_name,
            )
        )

    def upsert_section_checkpoint(
        self,
        *,
        business: GoogleMapsDiscoveredBusiness,
        section_name: str,
        status: str,
        available_records: int | None = None,
        collected_records: int | None = None,
        pages_processed: int | None = None,
        failed_pages: int | None = None,
        next_cursor_token: str | None = None,
        clear_cursor: bool = False,
        retry_count: int | None = None,
        last_error: str | None = None,
        last_collected_at: datetime | None = None,
        partial_reason: str | None = None,
    ) -> GoogleMapsSectionCheckpoint:
        chk = self.get_section_checkpoint(
            discovered_business_id=business.id,
            section_name=section_name,
        )
        if chk is None:
            chk = GoogleMapsSectionCheckpoint(
                discovered_business_id=business.id,
                run_id=business.run_id,
                task_id=business.task_id,
                place_id=business.place_id,
                section_name=section_name,
                status=status,
                available_records=available_records or 0,
                collected_records=collected_records or 0,
                pages_processed=pages_processed or 0,
                failed_pages=failed_pages or 0,
                next_cursor_token=None if clear_cursor else next_cursor_token,
                retry_count=retry_count or 0,
                last_error=last_error,
                last_collected_at=last_collected_at,
                partial_reason=partial_reason,
            )
            self.session.add(chk)
        else:
            chk.status = status
            if available_records is not None:
                chk.available_records = available_records
            if collected_records is not None:
                chk.collected_records = collected_records
            if pages_processed is not None:
                chk.pages_processed = pages_processed
            if failed_pages is not None:
                chk.failed_pages = failed_pages
            if clear_cursor:
                chk.next_cursor_token = None
            elif next_cursor_token is not None:
                chk.next_cursor_token = next_cursor_token
            if retry_count is not None:
                chk.retry_count = retry_count
            chk.last_error = last_error
            if last_collected_at is not None:
                chk.last_collected_at = last_collected_at
            if partial_reason is not None:
                chk.partial_reason = partial_reason
            elif status in {"completed", "not_available", "not_applicable"}:
                chk.partial_reason = None

        statuses = dict(business.section_statuses_json or {})
        statuses[section_name] = status
        business.section_statuses_json = statuses
        self.session.flush()
        return chk

    def apply_business_detail_extraction(
        self,
        business: GoogleMapsDiscoveredBusiness,
        *,
        detail: BusinessDetailExtraction,
        detail_raw_observation_id: UUID | None,
        extracted_at: datetime | None = None,
    ) -> GoogleMapsDiscoveredBusiness:
        """Persist full structured business details, child records, section statuses, and provenance."""
        now = extracted_at or datetime.now(timezone.utc)
        if detail.cid:
            business.cid = detail.cid
        if detail.ftid:
            business.ftid = detail.ftid
        if detail.business_name:
            business.business_name = detail.business_name
        if detail.primary_category:
            business.primary_category = detail.primary_category
        if detail.additional_categories:
            business.additional_categories_json = list(detail.additional_categories)
        if detail.description is not None:
            business.description = detail.description
        business.business_type = detail.business_type
        if detail.business_status is not None:
            business.business_status = detail.business_status
        business.establishment_info = detail.establishment_info
        if detail.listing_url:
            business.listing_url = detail.listing_url
        if detail.address:
            business.address = detail.address
        business.street_address = detail.street_address
        business.street_number = detail.street_number
        business.street_name = detail.street_name
        if detail.city:
            business.city = detail.city
        business.county_district = detail.county_district
        if detail.postal_code:
            business.postal_code = detail.postal_code
        if detail.latitude is not None:
            business.latitude = detail.latitude
        if detail.longitude is not None:
            business.longitude = detail.longitude
        business.location_map_url = detail.location_map_url
        business.plus_code = detail.plus_code
        business.branch_info = detail.branch_info
        if detail.phone:
            business.phone = detail.phone
        business.additional_phones_json = list(detail.additional_phones)
        if detail.international_phone:
            business.international_phone = detail.international_phone
        if detail.website:
            business.website = detail.website
        business.appointment_url = detail.appointment_url
        business.booking_url = detail.booking_url
        business.contact_url = detail.contact_url
        business.emails_json = list(detail.emails)
        business.opening_hours_json = detail.opening_hours
        business.timezone = detail.timezone
        business.is_open_now = detail.is_open_now
        business.temporarily_closed = detail.temporarily_closed
        business.permanently_closed = detail.permanently_closed
        business.special_hours_json = list(detail.special_hours)
        business.holiday_hours_json = list(detail.holiday_hours)
        if detail.price_info is not None:
            business.price_info = detail.price_info
        if detail.rating is not None:
            business.rating = detail.rating
        if detail.review_count is not None:
            business.review_count = detail.review_count
        business.rating_distribution_json = dict(detail.rating_distribution)
        business.services_json = [svc.service_name for svc in detail.services]
        business.attributes_json = {
            f"{attr.attribute_group}:{attr.attribute_key}": attr.attribute_value
            for attr in detail.attributes
        }
        business.popular_times_json = detail.popular_times
        business.live_busyness_json = detail.live_busyness
        business.questions_answers_json = list(detail.questions_answers)
        business.highlights_json = list(detail.highlights)
        business.announcements_json = list(detail.announcements)
        business.related_businesses_json = list(detail.related_businesses)
        if detail_raw_observation_id is not None:
            business.detail_raw_observation_id = detail_raw_observation_id
        business.extracted_at = now

        # Upsert normalized Services
        for svc in detail.services:
            cat = svc.service_category or ""
            existing_svc = self.session.scalar(
                select(GoogleMapsBusinessService).where(
                    GoogleMapsBusinessService.discovered_business_id == business.id,
                    GoogleMapsBusinessService.service_category == cat,
                    GoogleMapsBusinessService.service_name == svc.service_name,
                )
            )
            if existing_svc is None:
                self.session.add(
                    GoogleMapsBusinessService(
                        discovered_business_id=business.id,
                        raw_observation_id=detail_raw_observation_id,
                        source_id=business.source_id,
                        run_id=business.run_id,
                        task_id=business.task_id,
                        taxonomy_entry_id=business.taxonomy_entry_id,
                        place_id=business.place_id,
                        service_name=svc.service_name,
                        service_description=svc.service_description,
                        service_category=cat,
                        price_info=svc.price_info,
                        service_url=svc.service_url,
                        booking_info=svc.booking_info,
                        collected_at=business.collected_at,
                        extracted_at=now,
                    )
                )

        # Upsert normalized Products / Menu Items
        for prod in detail.products:
            pcat = prod.product_category or ""
            existing_prod = self.session.scalar(
                select(GoogleMapsBusinessProduct).where(
                    GoogleMapsBusinessProduct.discovered_business_id == business.id,
                    GoogleMapsBusinessProduct.product_category == pcat,
                    GoogleMapsBusinessProduct.product_name == prod.product_name,
                )
            )
            if existing_prod is None:
                self.session.add(
                    GoogleMapsBusinessProduct(
                        discovered_business_id=business.id,
                        raw_observation_id=detail_raw_observation_id,
                        source_id=business.source_id,
                        run_id=business.run_id,
                        task_id=business.task_id,
                        taxonomy_entry_id=business.taxonomy_entry_id,
                        place_id=business.place_id,
                        product_name=prod.product_name,
                        product_description=prod.product_description,
                        product_category=pcat,
                        price_text=prod.price_text,
                        currency=prod.currency,
                        image_url=prod.image_url,
                        product_url=prod.product_url,
                        is_menu_item=prod.is_menu_item,
                        collected_at=business.collected_at,
                        extracted_at=now,
                    )
                )

        # Upsert flexible Attributes
        for attr in detail.attributes:
            existing_attr = self.session.scalar(
                select(GoogleMapsBusinessAttribute).where(
                    GoogleMapsBusinessAttribute.discovered_business_id == business.id,
                    GoogleMapsBusinessAttribute.attribute_group == attr.attribute_group,
                    GoogleMapsBusinessAttribute.attribute_key == attr.attribute_key,
                )
            )
            if existing_attr is None:
                self.session.add(
                    GoogleMapsBusinessAttribute(
                        discovered_business_id=business.id,
                        raw_observation_id=detail_raw_observation_id,
                        source_id=business.source_id,
                        run_id=business.run_id,
                        task_id=business.task_id,
                        taxonomy_entry_id=business.taxonomy_entry_id,
                        place_id=business.place_id,
                        attribute_group=attr.attribute_group,
                        attribute_key=attr.attribute_key,
                        attribute_value=attr.attribute_value,
                        collected_at=business.collected_at,
                        extracted_at=now,
                    )
                )
            else:
                existing_attr.attribute_value = attr.attribute_value
                existing_attr.extracted_at = now

        # Upsert Media / Photos
        for media_item in detail.media:
            existing_media = self.session.scalar(
                select(GoogleMapsBusinessMedia).where(
                    GoogleMapsBusinessMedia.discovered_business_id == business.id,
                    GoogleMapsBusinessMedia.photo_id == media_item.photo_id,
                )
            )
            if existing_media is None:
                self.session.add(
                    GoogleMapsBusinessMedia(
                        discovered_business_id=business.id,
                        raw_observation_id=detail_raw_observation_id,
                        source_id=business.source_id,
                        run_id=business.run_id,
                        task_id=business.task_id,
                        taxonomy_entry_id=business.taxonomy_entry_id,
                        place_id=business.place_id,
                        photo_id=media_item.photo_id,
                        photo_url=media_item.photo_url,
                        photo_category=media_item.photo_category,
                        description=media_item.description,
                        source_name=media_item.source_name,
                        collected_at=business.collected_at,
                        extracted_at=now,
                    )
                )

        # Record section checkpoints (preserve reviews status if already updated separately)
        existing_statuses = dict(business.section_statuses_json or {})
        merged_statuses = dict(detail.section_statuses)
        if existing_statuses.get("reviews") in {"completed", "partial", "blocked", "failed"}:
            merged_statuses["reviews"] = existing_statuses["reviews"]

        section_counts = {
            "services": len(detail.services),
            "products": len(detail.products),
            "attributes": len(detail.attributes),
            "photos": len(detail.media),
            "questions_answers": len(detail.questions_answers),
        }
        for sec in ALL_EXTRACTION_SECTIONS:
            if sec == "reviews" and existing_statuses.get("reviews") in {
                "completed",
                "partial",
                "blocked",
                "failed",
            }:
                continue
            st = merged_statuses.get(sec, "not_available")
            cnt = section_counts.get(sec, 1 if st == "completed" else 0)
            self.upsert_section_checkpoint(
                business=business,
                section_name=sec,
                status=st,
                available_records=cnt,
                collected_records=cnt if st in {"completed", "partial"} else 0,
                pages_processed=1 if st in {"completed", "partial", "not_available"} else 0,
                last_collected_at=now if st in {"completed", "partial"} else None,
            )

        # Record field-level provenance for traced key fields
        prov_repo = AuditProvenanceRepository(self.session)
        traced_fields = {
            "business_name": business.business_name,
            "address": business.address,
            "phone": business.phone,
            "website": business.website,
            "opening_hours": business.opening_hours_json,
            "rating": business.rating,
            "services": detail.services,
            "products": detail.products,
            "attributes": detail.attributes,
            "media": detail.media,
        }
        for field_name, field_val in traced_fields.items():
            if field_val:
                prov_repo.record_provenance(
                    entity_type="gmaps_discovered_business",
                    entity_id=str(business.id),
                    field_name=field_name,
                    source_key="google_maps_places",
                    observation_id=detail_raw_observation_id or business.raw_observation_id,
                    extraction_version=detail.parser_version,
                    confidence=1.0,
                )

        self.sync_business_completeness(business)
        self.session.flush()
        return business

    def upsert_business_reviews(
        self,
        business: GoogleMapsDiscoveredBusiness,
        *,
        reviews: list[ExtractedReviewItem],
        page_number: int,
        reviews_raw_observation_id: UUID | None,
    ) -> tuple[int, int]:
        """Idempotently persist one page of reviews deduplicated by (discovered_business_id, review_id)."""
        now = datetime.now(timezone.utc)
        inserted = 0
        deduped = 0
        for rev in reviews:
            existing = self.session.scalar(
                select(GoogleMapsBusinessReview).where(
                    GoogleMapsBusinessReview.discovered_business_id == business.id,
                    GoogleMapsBusinessReview.review_id == rev.review_id,
                )
            )
            if existing is not None:
                deduped += 1
                continue
            self.session.add(
                GoogleMapsBusinessReview(
                    discovered_business_id=business.id,
                    raw_observation_id=reviews_raw_observation_id,
                    source_id=business.source_id,
                    run_id=business.run_id,
                    task_id=business.task_id,
                    taxonomy_entry_id=business.taxonomy_entry_id,
                    place_id=business.place_id,
                    review_id=rev.review_id,
                    reviewer_name=rev.reviewer_name,
                    reviewer_profile_url=rev.reviewer_profile_url,
                    reviewer_profile_id=rev.reviewer_profile_id,
                    review_text=rev.review_text,
                    star_rating=rev.star_rating,
                    published_at=rev.published_at,
                    relative_time=rev.relative_time,
                    review_language=rev.review_language,
                    reviewer_photos_json=list(rev.reviewer_photos),
                    likes_count=rev.likes_count,
                    owner_response=rev.owner_response,
                    owner_response_date=rev.owner_response_date,
                    review_url=rev.review_url,
                    page_number=page_number,
                    collected_at=now,
                    extracted_at=now,
                )
            )
            inserted += 1

        if inserted > 0 and reviews_raw_observation_id is not None:
            AuditProvenanceRepository(self.session).record_provenance(
                entity_type="gmaps_discovered_business",
                entity_id=str(business.id),
                field_name="reviews",
                source_key="google_maps_places",
                observation_id=reviews_raw_observation_id,
                extraction_version="gmaps_reviews_v1",
                confidence=1.0,
            )

        self.session.flush()
        return inserted, deduped

    def sync_business_completeness(
        self,
        business: GoogleMapsDiscoveredBusiness,
    ) -> GoogleMapsDiscoveredBusiness:
        """Recompute overall status, completeness_percent, and extraction_metrics_json."""
        statuses = dict(business.section_statuses_json or {})
        checkpoints = list(
            self.session.scalars(
                select(GoogleMapsSectionCheckpoint).where(
                    GoogleMapsSectionCheckpoint.discovered_business_id == business.id
                )
            ).all()
        )
        for chk in checkpoints:
            statuses[chk.section_name] = chk.status
        for sec in ALL_EXTRACTION_SECTIONS:
            statuses.setdefault(sec, "pending")

        business.section_statuses_json = statuses
        business.completeness_percent = compute_completeness_percent(statuses)
        business.detail_extraction_status = derive_overall_detail_status(statuses)

        reviews_count = int(
            self.session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessReview)
                .where(GoogleMapsBusinessReview.discovered_business_id == business.id)
            )
            or 0
        )
        services_count = int(
            self.session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessService)
                .where(GoogleMapsBusinessService.discovered_business_id == business.id)
            )
            or 0
        )
        products_count = int(
            self.session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessProduct)
                .where(GoogleMapsBusinessProduct.discovered_business_id == business.id)
            )
            or 0
        )
        media_count = int(
            self.session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessMedia)
                .where(GoogleMapsBusinessMedia.discovered_business_id == business.id)
            )
            or 0
        )
        attributes_count = int(
            self.session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessAttribute)
                .where(GoogleMapsBusinessAttribute.discovered_business_id == business.id)
            )
            or 0
        )
        rev_chk = next((c for c in checkpoints if c.section_name == "reviews"), None)
        business.extraction_metrics_json = {
            "available_records": sum(c.available_records for c in checkpoints),
            "collected_records": reviews_count + services_count + products_count + media_count + attributes_count,
            "reviews_collected": reviews_count,
            "services_collected": services_count,
            "products_collected": products_count,
            "attributes_collected": attributes_count,
            "photos_indexed": media_count,
            "pages_processed": sum(c.pages_processed for c in checkpoints),
            "failed_pages": sum(c.failed_pages for c in checkpoints),
            "retry_count": sum(c.retry_count for c in checkpoints),
            "next_pagination_checkpoint": rev_chk.next_cursor_token if rev_chk else None,
            "last_collected_at": (
                business.extracted_at.isoformat() if business.extracted_at else None
            ),
        }
        self.session.flush()
        return business

    def get_business_full_profile(
        self,
        business_id: UUID,
    ) -> dict[str, Any] | None:
        """Load complete business profile with reviews, services, products, attributes, media, checkpoints, and provenance."""
        business = self.session.get(GoogleMapsDiscoveredBusiness, business_id)
        if business is None:
            return None

        reviews = list(
            self.session.scalars(
                select(GoogleMapsBusinessReview)
                .where(GoogleMapsBusinessReview.discovered_business_id == business.id)
                .order_by(
                    GoogleMapsBusinessReview.page_number.asc(),
                    GoogleMapsBusinessReview.published_at.desc(),
                )
            ).all()
        )
        services = list(
            self.session.scalars(
                select(GoogleMapsBusinessService)
                .where(GoogleMapsBusinessService.discovered_business_id == business.id)
                .order_by(GoogleMapsBusinessService.service_category.asc(), GoogleMapsBusinessService.service_name.asc())
            ).all()
        )
        products = list(
            self.session.scalars(
                select(GoogleMapsBusinessProduct)
                .where(GoogleMapsBusinessProduct.discovered_business_id == business.id)
                .order_by(GoogleMapsBusinessProduct.product_category.asc(), GoogleMapsBusinessProduct.product_name.asc())
            ).all()
        )
        attributes = list(
            self.session.scalars(
                select(GoogleMapsBusinessAttribute)
                .where(GoogleMapsBusinessAttribute.discovered_business_id == business.id)
                .order_by(GoogleMapsBusinessAttribute.attribute_group.asc(), GoogleMapsBusinessAttribute.attribute_key.asc())
            ).all()
        )
        media = list(
            self.session.scalars(
                select(GoogleMapsBusinessMedia)
                .where(GoogleMapsBusinessMedia.discovered_business_id == business.id)
                .order_by(GoogleMapsBusinessMedia.photo_category.asc(), GoogleMapsBusinessMedia.photo_id.asc())
            ).all()
        )
        checkpoints = list(
            self.session.scalars(
                select(GoogleMapsSectionCheckpoint)
                .where(GoogleMapsSectionCheckpoint.discovered_business_id == business.id)
                .order_by(GoogleMapsSectionCheckpoint.section_name.asc())
            ).all()
        )
        provenance = AuditProvenanceRepository(self.session).list_provenance(
            entity_type="gmaps_discovered_business",
            entity_id=str(business.id),
        )
        return {
            "business": business,
            "reviews": reviews,
            "services": services,
            "products": products,
            "attributes": attributes,
            "media": media,
            "checkpoints": checkpoints,
            "provenance": provenance,
        }

    def list_incomplete_businesses_for_task(
        self,
        task_id: UUID,
    ) -> list[GoogleMapsDiscoveredBusiness]:
        """Return businesses in a tile task that still have pending/running/failed extraction or unexported CSV."""
        from sqlalchemy import or_

        stmt = (
            select(GoogleMapsDiscoveredBusiness)
            .where(
                GoogleMapsDiscoveredBusiness.task_id == task_id,
                or_(
                    GoogleMapsDiscoveredBusiness.detail_extraction_status.in_(
                        ["pending", "running", "failed"]
                    ),
                    GoogleMapsDiscoveredBusiness.csv_export_status != "completed",
                ),
            )
            .order_by(GoogleMapsDiscoveredBusiness.collected_at.asc())
        )
        return list(self.session.scalars(stmt).all())

    def mark_csv_exported(
        self,
        business: GoogleMapsDiscoveredBusiness,
        *,
        status: str,
        sections: list[str],
    ) -> GoogleMapsDiscoveredBusiness:
        business.csv_export_status = status
        business.csv_exported_sections_json = list(dict.fromkeys(sections))
        self.session.flush()
        return business

    def record_search_page(
        self,
        *,
        search_task_id: UUID,
        run_id: str,
        tile_id: str,
        category_id: str,
        page_number: int,
        offset_or_cursor: str | None,
        requested_count: int,
        returned_count: int,
        http_status: int,
        response_sha256: str,
        pagination_status: str,
        has_more: bool,
        raw_observation_id: UUID | None = None,
        collected_at: datetime | None = None,
    ) -> GoogleMapsSearchPage:
        existing = self.session.scalar(
            select(GoogleMapsSearchPage).where(
                GoogleMapsSearchPage.search_task_id == search_task_id,
                GoogleMapsSearchPage.page_number == page_number,
            )
        )
        now = collected_at or datetime.now(timezone.utc)
        if existing is not None:
            existing.offset_or_cursor = offset_or_cursor
            existing.requested_count = requested_count
            existing.returned_count = returned_count
            existing.http_status = http_status
            existing.response_sha256 = response_sha256
            existing.pagination_status = pagination_status
            existing.has_more = has_more
            if raw_observation_id is not None:
                existing.raw_observation_id = raw_observation_id
            existing.collected_at = now
            self.session.flush()
            return existing

        page = GoogleMapsSearchPage(
            search_task_id=search_task_id,
            raw_observation_id=raw_observation_id,
            run_id=run_id,
            tile_id=tile_id,
            category_id=category_id,
            page_number=page_number,
            offset_or_cursor=offset_or_cursor,
            requested_count=requested_count,
            returned_count=returned_count,
            http_status=http_status,
            response_sha256=response_sha256,
            pagination_status=pagination_status,
            has_more=has_more,
            collected_at=now,
        )
        self.session.add(page)
        self.session.flush()
        return page

    def get_last_search_page(self, search_task_id: UUID) -> GoogleMapsSearchPage | None:
        return self.session.scalar(
            select(GoogleMapsSearchPage)
            .where(GoogleMapsSearchPage.search_task_id == search_task_id)
            .order_by(GoogleMapsSearchPage.page_number.desc())
            .limit(1)
        )

    def list_search_pages(self, search_task_id: UUID) -> list[GoogleMapsSearchPage]:
        return list(
            self.session.scalars(
                select(GoogleMapsSearchPage)
                .where(GoogleMapsSearchPage.search_task_id == search_task_id)
                .order_by(GoogleMapsSearchPage.page_number.asc())
            ).all()
        )

    def reserve_business_atomically(
        self,
        *,
        run_id: str,
        country_code: str,
        state_code: str,
        category_id: str,
        place_id: str,
        cid: str | None,
        task_id: UUID,
        max_businesses: int | None,
        scope_key: str = "global",
        worker_id: str | None = None,
    ) -> tuple[bool, GoogleMapsBusinessReservation | None]:
        from sqlalchemy.exc import IntegrityError

        existing = self.session.scalar(
            select(GoogleMapsBusinessReservation).where(
                GoogleMapsBusinessReservation.run_id == run_id,
                GoogleMapsBusinessReservation.category_id == category_id,
                GoogleMapsBusinessReservation.place_id == place_id,
            )
        )
        if existing is not None:
            return True, existing

        is_pg = (
            self.session.bind is not None
            and self.session.bind.dialect.name == "postgresql"
        )
        budget_stmt = select(GoogleMapsRunBudget).where(
            GoogleMapsRunBudget.run_id == run_id,
            GoogleMapsRunBudget.scope_key == scope_key,
        )
        if is_pg:
            budget_stmt = budget_stmt.with_for_update()

        budget = self.session.scalar(budget_stmt)
        if budget is None:
            try:
                with self.session.begin_nested():
                    budget = GoogleMapsRunBudget(
                        run_id=run_id,
                        scope_key=scope_key,
                        max_businesses=max_businesses,
                        reserved_count=0,
                    )
                    self.session.add(budget)
                    self.session.flush()
            except IntegrityError:
                budget = self.session.scalar(budget_stmt)

        assert budget is not None
        if max_businesses is not None and budget.max_businesses is None:
            budget.max_businesses = max_businesses

        effective_limit = (
            max_businesses if max_businesses is not None else budget.max_businesses
        )
        if effective_limit is not None and budget.reserved_count >= effective_limit:
            return False, None

        try:
            with self.session.begin_nested():
                reservation = GoogleMapsBusinessReservation(
                    run_id=run_id,
                    country_code=country_code,
                    state_code=state_code,
                    category_id=category_id,
                    place_id=place_id,
                    cid=cid,
                    task_id=task_id,
                    worker_id=worker_id,
                    status="reserved",
                )
                self.session.add(reservation)
                budget.reserved_count += 1
                self.session.flush()
            return True, reservation
        except IntegrityError:
            existing = self.session.scalar(
                select(GoogleMapsBusinessReservation).where(
                    GoogleMapsBusinessReservation.run_id == run_id,
                    GoogleMapsBusinessReservation.category_id == category_id,
                    GoogleMapsBusinessReservation.place_id == place_id,
                )
            )
            return (True, existing) if existing is not None else (False, None)

    def update_reservation_status(
        self,
        *,
        run_id: str,
        category_id: str,
        place_id: str,
        status: str,
        discovered_business_id: UUID | None = None,
    ) -> GoogleMapsBusinessReservation | None:
        res = self.session.scalar(
            select(GoogleMapsBusinessReservation).where(
                GoogleMapsBusinessReservation.run_id == run_id,
                GoogleMapsBusinessReservation.category_id == category_id,
                GoogleMapsBusinessReservation.place_id == place_id,
            )
        )
        if res is None:
            return None
        res.status = status
        if discovered_business_id is not None:
            res.discovered_business_id = discovered_business_id
        self.session.flush()
        return res

    def get_run_reservation_counters(self, run_id: str) -> dict[str, int]:
        rows = self.session.execute(
            select(
                GoogleMapsBusinessReservation.status,
                func.count(GoogleMapsBusinessReservation.id),
            )
            .where(GoogleMapsBusinessReservation.run_id == run_id)
            .group_by(GoogleMapsBusinessReservation.status)
        ).all()
        by_status = {str(status): int(cnt) for status, cnt in rows}
        unique_places = int(
            self.session.scalar(
                select(func.count(func.distinct(GoogleMapsBusinessReservation.place_id))).where(
                    GoogleMapsBusinessReservation.run_id == run_id
                )
            )
            or 0
        )
        return {
            "total_reserved": sum(by_status.values()),
            "unique_places": unique_places,
            "reserved": by_status.get("reserved", 0),
            "completed": by_status.get("completed", 0),
            "partial": by_status.get("partial", 0),
            "failed": by_status.get("failed", 0),
            "exported": by_status.get("exported", 0),
        }

    def upsert_csv_export_ledger(
        self,
        *,
        run_id: str,
        discovered_business_id: UUID,
        country_code: str,
        state_code: str,
        category_id: str,
        csv_filename: str,
        status: str,
        row_count: int = 0,
        file_path: str | None = None,
        last_error: str | None = None,
        exported_at: datetime | None = None,
    ) -> GoogleMapsCsvExportLedger:
        entry = self.session.scalar(
            select(GoogleMapsCsvExportLedger).where(
                GoogleMapsCsvExportLedger.discovered_business_id == discovered_business_id,
                GoogleMapsCsvExportLedger.csv_filename == csv_filename,
            )
        )
        if entry is None:
            entry = GoogleMapsCsvExportLedger(
                run_id=run_id,
                discovered_business_id=discovered_business_id,
                country_code=country_code,
                state_code=state_code,
                category_id=category_id,
                csv_filename=csv_filename,
                status=status,
                row_count=row_count,
                file_path=file_path,
                last_error=last_error,
                exported_at=exported_at,
            )
            self.session.add(entry)
        else:
            entry.status = status
            entry.row_count = row_count
            if file_path is not None:
                entry.file_path = file_path
            entry.last_error = last_error
            if exported_at is not None:
                entry.exported_at = exported_at
        self.session.flush()
        return entry

    def list_incomplete_csv_exports(
        self,
        run_id: str,
        *,
        state_code: str | None = None,
        category_id: str | None = None,
    ) -> list[GoogleMapsDiscoveredBusiness]:
        stmt = select(GoogleMapsDiscoveredBusiness).where(
            GoogleMapsDiscoveredBusiness.run_id == run_id,
            GoogleMapsDiscoveredBusiness.csv_export_status != "completed",
        )
        if state_code is not None:
            stmt = stmt.where(GoogleMapsDiscoveredBusiness.state_code == state_code)
        if category_id is not None:
            stmt = stmt.where(GoogleMapsDiscoveredBusiness.category_id == category_id)
        stmt = stmt.order_by(GoogleMapsDiscoveredBusiness.collected_at.asc())
        return list(self.session.scalars(stmt).all())

    def reconcile_csv_exports(self, run_id: str) -> dict[str, Any]:
        total_businesses = int(
            self.session.scalar(
                select(func.count(GoogleMapsDiscoveredBusiness.id)).where(
                    GoogleMapsDiscoveredBusiness.run_id == run_id
                )
            )
            or 0
        )
        biz_csv_rows = self.session.execute(
            select(
                GoogleMapsDiscoveredBusiness.csv_export_status,
                func.count(GoogleMapsDiscoveredBusiness.id),
            )
            .where(GoogleMapsDiscoveredBusiness.run_id == run_id)
            .group_by(GoogleMapsDiscoveredBusiness.csv_export_status)
        ).all()
        biz_by_csv_status = {str(st): int(c) for st, c in biz_csv_rows}

        ledger_rows = self.session.execute(
            select(
                GoogleMapsCsvExportLedger.csv_filename,
                GoogleMapsCsvExportLedger.status,
                func.count(GoogleMapsCsvExportLedger.id),
                func.coalesce(func.sum(GoogleMapsCsvExportLedger.row_count), 0),
            )
            .where(GoogleMapsCsvExportLedger.run_id == run_id)
            .group_by(
                GoogleMapsCsvExportLedger.csv_filename,
                GoogleMapsCsvExportLedger.status,
            )
        ).all()
        files: dict[str, dict[str, int]] = {}
        for fname, st, cnt, rows_sum in ledger_rows:
            bucket = files.setdefault(str(fname), {"rows": 0})
            bucket[str(st)] = int(cnt)
            bucket["rows"] = int(bucket["rows"]) + int(rows_sum or 0)

        return {
            "run_id": run_id,
            "total_businesses_in_db": total_businesses,
            "exported_businesses": biz_by_csv_status.get("completed", 0),
            "pending_businesses": biz_by_csv_status.get("pending", 0),
            "failed_businesses": biz_by_csv_status.get("failed", 0),
            "partial_businesses": biz_by_csv_status.get("partial", 0),
            "files": files,
        }

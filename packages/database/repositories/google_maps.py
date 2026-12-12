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
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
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
        metadata_json: dict[str, Any] | None = None,
    ) -> GoogleMapsGeoTile:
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
            existing.metadata_json = dict(metadata_json or {})
            self.session.flush()
            return existing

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
            metadata_json=dict(metadata_json or {}),
        )
        self.session.add(row)
        self.session.flush()
        return row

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
    ) -> tuple[GoogleMapsScrapeTask, bool]:
        existing = self.session.scalar(
            select(GoogleMapsScrapeTask).where(
                GoogleMapsScrapeTask.run_id == run_id,
                GoogleMapsScrapeTask.task_key == task_key,
            )
        )
        if existing is not None:
            return existing, False

        row = GoogleMapsScrapeTask(
            run_id=run_id,
            task_key=task_key,
            source_id=source_id,
            taxonomy_entry_id=taxonomy_entry_id,
            geo_tile_uuid=geo_tile_uuid,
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
    ) -> GoogleMapsScrapeTask:
        now = datetime.now(timezone.utc)
        task.status = status
        if status == "running" and task.started_at is None:
            task.started_at = now
        if status in {"completed", "completed_zero_results", "limit_reached", "failed", "cancelled"}:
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

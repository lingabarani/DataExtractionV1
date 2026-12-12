"""Stage 1 deep per-business enrichment coordinator (details, paginated reviews, services, products, attributes, media)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import CollectionMode
from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.google_maps.deep_models import (
    ALL_EXTRACTION_SECTIONS,
)
from packages.agents.stage_1_discovery.google_maps.parser import GoogleMapsParseError
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.core.config import PlatformSettings
from packages.core.exceptions import BlockedAccessError, ConnectorError, RateLimitError
from packages.core.logging import get_logger, redact_text
from packages.database.models import (
    GoogleMapsBusinessMedia,
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsDiscoveredBusiness,
)
from packages.database.repositories import DeadLetterRepository, GoogleMapsStage1Repository

_logger = get_logger("packages.agents.stage_1_discovery.google_maps.deep_extractor")


@asynccontextmanager
async def _maybe_lock(lock: asyncio.Lock | None) -> AsyncIterator[None]:
    if lock is None:
        yield
        return
    async with lock:
        yield


@dataclass(frozen=True)
class DeepExtractionOutcome:
    """Per-business deep extraction telemetry summary."""

    discovered_business_id: UUID
    place_id: str
    detail_status: str
    completeness_percent: float
    reviews_inserted: int
    reviews_total: int
    services_count: int
    photos_count: int
    blocked: bool = False
    failed: bool = False


async def enrich_discovered_business_deep(
    session: Session,
    *,
    business: GoogleMapsDiscoveredBusiness,
    connector: GoogleMapsConnector,
    raw_store: GoogleMapsRawStore,
    settings: PlatformSettings,
    mode: CollectionMode = CollectionMode.FIXTURE,
    max_review_pages: int = 10,
    max_retries: int | None = None,
    db_lock: asyncio.Lock | None = None,
) -> DeepExtractionOutcome:
    """Fetch & persist deep profile, paginated reviews, services, products, attributes, and media.

    Network HTTP calls execute outside ``db_lock``; DB/raw-file persistence runs serialized when
    ``db_lock`` is provided so concurrent tile tasks never share the same Session concurrently.
    """
    repo = GoogleMapsStage1Repository(session)
    dlq = DeadLetterRepository(session)
    effective_retries = max(
        0, max_retries if max_retries is not None else settings.google_maps_max_retries
    )
    source_key = GOOGLE_MAPS_SOURCE_KEY

    async with _maybe_lock(db_lock):
        if business.detail_extraction_status == "completed":
            return _build_outcome(session, business)
        detail_chk = repo.get_section_checkpoint(
            discovered_business_id=business.id,
            section_name="business_details",
        )

    base_extracted = {
        "place_id": business.place_id,
        "cid": business.cid,
        "ftid": business.ftid,
        "business_name": business.business_name,
        "primary_category": business.primary_category,
        "additional_categories": list(business.additional_categories_json or []),
        "address": business.address,
        "city": business.city,
        "postal_code": business.postal_code,
        "country": business.country_code,
        "state": business.state_code,
        "latitude": business.latitude,
        "longitude": business.longitude,
        "phone": business.phone,
        "international_phone": business.international_phone,
        "website": business.website,
        "listing_url": business.listing_url,
        "rating": business.rating,
        "review_count": business.review_count,
        "business_status": business.business_status,
        "description": business.description,
        "opening_hours": business.opening_hours_json,
        "price_info": business.price_info,
    }

    # Step 1: Fetch & persist full Business Details (A-E, G-J) unless already extracted cleanly
    need_details = detail_chk is None or detail_chk.status not in {"completed"}
    detail_blocked = False
    detail_failed = False

    if need_details:
        retries = detail_chk.retry_count if detail_chk else 0
        while True:
            try:
                parsed_detail, raw_detail_payload = await connector.fetch_business_details(
                    business.place_id,
                    base_extracted=base_extracted,
                    listing_url=business.listing_url,
                    mode=mode,
                    settings=settings,
                )
                async with _maybe_lock(db_lock):
                    raw_obs_id, _uri = raw_store.persist_deep_payload(
                        session,
                        source_id=business.source_id,
                        source_key=source_key,
                        run_id=business.run_id,
                        place_id=business.place_id,
                        section="business_details",
                        raw_payload=raw_detail_payload,
                        country_code=business.country_code,
                        state_code=business.state_code,
                        page_number=1,
                    )
                    repo.apply_business_detail_extraction(
                        business,
                        detail=parsed_detail,
                        detail_raw_observation_id=raw_obs_id,
                    )
                    session.commit()
                break
            except BlockedAccessError as exc:
                detail_blocked = True
                err_msg = redact_text(str(exc))
                async with _maybe_lock(db_lock):
                    for sec in ("business_details", "contact_information", "operating_hours"):
                        repo.upsert_section_checkpoint(
                            business=business,
                            section_name=sec,
                            status="blocked",
                            last_error=err_msg,
                        )
                    repo.sync_business_completeness(business)
                    dlq.record_failure(
                        stage_name="stage_1_discovery_detail",
                        source_key=source_key,
                        error_type="BlockedAccessError",
                        error_message=err_msg,
                        run_id=business.run_id,
                        external_record_id=business.place_id,
                        payload_json={"section": "business_details"},
                    )
                    session.commit()
                break
            except GoogleMapsParseError as exc:
                detail_failed = True
                err_msg = redact_text(str(exc))
                async with _maybe_lock(db_lock):
                    repo.upsert_section_checkpoint(
                        business=business,
                        section_name="business_details",
                        status="failed",
                        failed_pages=1,
                        retry_count=retries,
                        last_error=err_msg,
                    )
                    repo.sync_business_completeness(business)
                    dlq.record_failure(
                        stage_name="stage_1_discovery_detail",
                        source_key=source_key,
                        error_type="GoogleMapsParseError",
                        error_message=err_msg,
                        run_id=business.run_id,
                        external_record_id=business.place_id,
                        payload_json={"section": "business_details"},
                    )
                    session.commit()
                break
            except (RateLimitError, ConnectorError) as exc:
                if getattr(exc, "retryable", True) and retries < effective_retries:
                    retries += 1
                    await asyncio.sleep(min(1.0, 0.05 * (2**retries)))
                    continue
                detail_failed = True
                err_msg = redact_text(str(exc))
                err_type = type(exc).__name__
                async with _maybe_lock(db_lock):
                    repo.upsert_section_checkpoint(
                        business=business,
                        section_name="business_details",
                        status="failed",
                        failed_pages=1,
                        retry_count=retries,
                        last_error=err_msg,
                    )
                    repo.sync_business_completeness(business)
                    dlq.record_failure(
                        stage_name="stage_1_discovery_detail",
                        source_key=source_key,
                        error_type=err_type,
                        error_message=err_msg,
                        run_id=business.run_id,
                        external_record_id=business.place_id,
                        payload_json={"section": "business_details"},
                    )
                    session.commit()
                break

    # Step 2: Paginated Reviews Collection (F) unless details blocked or reviews already terminal
    async with _maybe_lock(db_lock):
        rev_chk = repo.get_section_checkpoint(
            discovered_business_id=business.id,
            section_name="reviews",
        )
        existing_rev_count = int(
            session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessReview)
                .where(GoogleMapsBusinessReview.discovered_business_id == business.id)
            )
            or 0
        )

    total_rev_inserted = 0
    if not detail_blocked and (
        rev_chk is None or rev_chk.status not in {"completed", "not_available"}
    ):
        cursor: str | None = rev_chk.next_cursor_token if rev_chk else None
        pages_done = rev_chk.pages_processed if rev_chk else 0
        failed_pages = rev_chk.failed_pages if rev_chk else 0
        rev_retries = rev_chk.retry_count if rev_chk else 0
        available_rev = (
            (rev_chk.available_records if rev_chk else 0) or (business.review_count or 0)
        )

        while pages_done < max(1, max_review_pages):
            next_page_num = pages_done + 1
            try:
                rev_page, raw_rev_payload = await connector.fetch_reviews_page(
                    business.place_id,
                    cursor_token=cursor,
                    page_number=next_page_num,
                    mode=mode,
                    settings=settings,
                )
            except BlockedAccessError as exc:
                detail_blocked = True
                err_msg = redact_text(str(exc))
                async with _maybe_lock(db_lock):
                    repo.upsert_section_checkpoint(
                        business=business,
                        section_name="reviews",
                        status="blocked",
                        available_records=available_rev,
                        collected_records=existing_rev_count + total_rev_inserted,
                        pages_processed=pages_done,
                        failed_pages=failed_pages + 1,
                        next_cursor_token=cursor,
                        retry_count=rev_retries,
                        last_error=err_msg,
                    )
                    repo.sync_business_completeness(business)
                    session.commit()
                break
            except GoogleMapsParseError as exc:
                failed_pages += 1
                err_msg = redact_text(str(exc))
                async with _maybe_lock(db_lock):
                    collected_total = existing_rev_count + total_rev_inserted
                    repo.upsert_section_checkpoint(
                        business=business,
                        section_name="reviews",
                        status="partial" if collected_total > 0 else "failed",
                        available_records=available_rev,
                        collected_records=collected_total,
                        pages_processed=pages_done,
                        failed_pages=failed_pages,
                        next_cursor_token=cursor,
                        retry_count=rev_retries,
                        last_error=err_msg,
                    )
                    repo.sync_business_completeness(business)
                    session.commit()
                break
            except (RateLimitError, ConnectorError) as exc:
                if getattr(exc, "retryable", True) and rev_retries < effective_retries:
                    rev_retries += 1
                    await asyncio.sleep(min(1.0, 0.05 * (2**rev_retries)))
                    continue
                failed_pages += 1
                err_msg = redact_text(str(exc))
                async with _maybe_lock(db_lock):
                    collected_total = existing_rev_count + total_rev_inserted
                    repo.upsert_section_checkpoint(
                        business=business,
                        section_name="reviews",
                        status="partial" if collected_total > 0 else "failed",
                        available_records=available_rev,
                        collected_records=collected_total,
                        pages_processed=pages_done,
                        failed_pages=failed_pages,
                        next_cursor_token=cursor,
                        retry_count=rev_retries,
                        last_error=err_msg,
                    )
                    repo.sync_business_completeness(business)
                    session.commit()
                break

            if rev_page.total_available_reviews is not None:
                available_rev = max(available_rev, rev_page.total_available_reviews)

            async with _maybe_lock(db_lock):
                rev_obs_id, _uri = raw_store.persist_deep_payload(
                    session,
                    source_id=business.source_id,
                    source_key=source_key,
                    run_id=business.run_id,
                    place_id=business.place_id,
                    section="reviews",
                    raw_payload=raw_rev_payload,
                    country_code=business.country_code,
                    state_code=business.state_code,
                    page_number=next_page_num,
                )
                inserted_this_page, _ded = repo.upsert_business_reviews(
                    business,
                    reviews=rev_page.reviews,
                    page_number=next_page_num,
                    reviews_raw_observation_id=rev_obs_id,
                )
                total_rev_inserted += inserted_this_page
                pages_done += 1
                cursor = rev_page.next_page_token
                collected_now = existing_rev_count + total_rev_inserted

                if not rev_page.reviews and pages_done == 1 and not cursor and available_rev == 0:
                    rev_status = "not_available"
                elif cursor is not None and pages_done >= max_review_pages:
                    rev_status = "partial"
                elif cursor is not None:
                    rev_status = "running"
                elif available_rev > collected_now and collected_now == 0:
                    rev_status = "not_available"
                elif available_rev > collected_now:
                    rev_status = "partial"
                else:
                    rev_status = "completed"

                repo.upsert_section_checkpoint(
                    business=business,
                    section_name="reviews",
                    status=rev_status,
                    available_records=available_rev,
                    collected_records=collected_now,
                    pages_processed=pages_done,
                    failed_pages=failed_pages,
                    next_cursor_token=cursor,
                    clear_cursor=(cursor is None),
                    retry_count=rev_retries,
                    last_collected_at=datetime.now(timezone.utc),
                )
                repo.sync_business_completeness(business)
                session.commit()

            if cursor is None:
                break

    # Ensure every known section has an explicit status & completeness is synced
    async with _maybe_lock(db_lock):
        statuses = dict(business.section_statuses_json or {})
        for sec in ALL_EXTRACTION_SECTIONS:
            statuses.setdefault(sec, "not_available")
        business.section_statuses_json = statuses
        repo.sync_business_completeness(business)
        session.commit()
        return _build_outcome(
            session,
            business,
            reviews_inserted=total_rev_inserted,
            blocked=detail_blocked,
            failed=detail_failed,
        )


def _build_outcome(
    session: Session,
    business: GoogleMapsDiscoveredBusiness,
    *,
    reviews_inserted: int = 0,
    blocked: bool = False,
    failed: bool = False,
) -> DeepExtractionOutcome:
    reviews_total = int(
        session.scalar(
            select(func.count())
            .select_from(GoogleMapsBusinessReview)
            .where(GoogleMapsBusinessReview.discovered_business_id == business.id)
        )
        or 0
    )
    services_count = int(
        session.scalar(
            select(func.count())
            .select_from(GoogleMapsBusinessService)
            .where(GoogleMapsBusinessService.discovered_business_id == business.id)
        )
        or 0
    )
    photos_count = int(
        session.scalar(
            select(func.count())
            .select_from(GoogleMapsBusinessMedia)
            .where(GoogleMapsBusinessMedia.discovered_business_id == business.id)
        )
        or 0
    )
    return DeepExtractionOutcome(
        discovered_business_id=business.id,
        place_id=business.place_id,
        detail_status=business.detail_extraction_status,
        completeness_percent=business.completeness_percent,
        reviews_inserted=reviews_inserted,
        reviews_total=reviews_total,
        services_count=services_count,
        photos_count=photos_count,
        blocked=blocked or business.detail_extraction_status == "blocked",
        failed=failed or business.detail_extraction_status == "failed",
    )

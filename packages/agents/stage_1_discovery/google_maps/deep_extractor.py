"""Stage 1 deep per-business enrichment coordinator with raw-first capture, Playwright fallback, and 7-CSV export."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from packages.agents.stage_1_discovery.base_connector import CollectionMode
from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.google_maps.csv_exporter import (
    CSV_FILENAMES,
    GoogleMapsCsvExporter,
)
from packages.agents.stage_1_discovery.google_maps.deep_models import (
    ALL_EXTRACTION_SECTIONS,
)
from packages.agents.stage_1_discovery.google_maps.deep_parser import (
    parse_business_detail_payload,
    parse_reviews_page_payload,
)
from packages.agents.stage_1_discovery.google_maps.parser import GoogleMapsParseError
from packages.agents.stage_1_discovery.google_maps.search_rpc import detect_block_signal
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
    csv_rows_written: int = 0


def _build_base_extracted(business: GoogleMapsDiscoveredBusiness) -> dict[str, Any]:
    return {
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
    enable_playwright_fallback: bool = False,
    csv_exporter: GoogleMapsCsvExporter | None = None,
    db_lock: asyncio.Lock | None = None,
) -> DeepExtractionOutcome:
    """Fetch & persist raw responses first, extract all sections sequentially, checkpoint, and write 7 CSVs."""
    repo = GoogleMapsStage1Repository(session)
    dlq = DeadLetterRepository(session)
    effective_retries = max(
        0, max_retries if max_retries is not None else settings.google_maps_max_retries
    )
    source_key = GOOGLE_MAPS_SOURCE_KEY

    async with _maybe_lock(db_lock):
        if business.detail_extraction_status == "completed" and (
            csv_exporter is None or business.csv_export_status == "completed"
        ):
            return _build_outcome(session, business)
        detail_chk = repo.get_section_checkpoint(
            discovered_business_id=business.id,
            section_name="business_details",
        )

    base_extracted = _build_base_extracted(business)
    need_details = (
        detail_chk is None
        or detail_chk.status not in {"completed", "partial"}
        or detail_chk.failed_pages > 0
        or bool(detail_chk.last_error)
    )
    detail_blocked = False
    detail_failed = False
    playwright_rendered_reviews: list[dict[str, Any]] = []
    pw_reviews_checked = False
    pw_reviews_present = False

    if need_details:
        retries = detail_chk.retry_count if detail_chk else 0
        while True:
            try:
                raw_detail_payload, source_tag, status_code = await connector.fetch_raw_business_details(
                    business.place_id,
                    base_extracted=base_extracted,
                    listing_url=business.listing_url,
                    mode=mode,
                    settings=settings,
                )

                # MANDATORY: Persist raw payload BEFORE inspecting HTTP status / parsing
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
                    business.detail_raw_observation_id = raw_obs_id
                    session.commit()

                if source_tag != "fixture":
                    if status_code == 429:
                        raise RateLimitError(
                            "Google Maps detail request rate-limited (HTTP 429)",
                            source_name=source_key,
                            retry_after_seconds=60.0,
                        )
                    if status_code in (401, 403):
                        raise BlockedAccessError(
                            f"Google Maps detail blocked (HTTP {status_code})",
                            source_name=source_key,
                            details={"status_code": status_code, "place_id": business.place_id},
                        )
                    if status_code >= 400:
                        raise ConnectorError(
                            f"Google Maps detail error HTTP {status_code}",
                            source_name=source_key,
                            status_code=status_code,
                            retryable=status_code >= 500,
                        )
                    if isinstance(raw_detail_payload, str):
                        sig = detect_block_signal(raw_detail_payload)
                        if sig is not None:
                            raise BlockedAccessError(
                                f"Google Maps detail blocked ({sig!r})",
                                source_name=source_key,
                                details={"block_signal": sig, "place_id": business.place_id},
                            )

                try:
                    parsed_detail = parse_business_detail_payload(
                        raw_detail_payload,
                        place_id=business.place_id,
                        base_extracted=base_extracted,
                    )
                    used_obs_id = raw_obs_id
                except GoogleMapsParseError:
                    if (
                        mode == CollectionMode.SEARCH_RPC
                        and (enable_playwright_fallback or connector._playwright_client is not None)
                    ):
                        parsed_detail, pw_raw_payload, _pw_tag = (
                            await connector.fetch_playwright_fallback_details(
                                business.place_id,
                                base_extracted=base_extracted,
                                listing_url=business.listing_url,
                                settings=settings,
                            )
                        )
                        rendered_dict = dict(pw_raw_payload.get("rendered_payload") or {})
                        playwright_rendered_reviews = list(rendered_dict.get("reviews") or [])
                        pw_reviews_checked = bool(rendered_dict.get("_reviews_tab_checked", False))
                        pw_reviews_present = bool(rendered_dict.get("_reviews_tab_present", False))
                        async with _maybe_lock(db_lock):
                            used_obs_id, _pw_uri = raw_store.persist_deep_payload(
                                session,
                                source_id=business.source_id,
                                source_key=source_key,
                                run_id=business.run_id,
                                place_id=business.place_id,
                                section="business_details_playwright",
                                raw_payload=pw_raw_payload,
                                country_code=business.country_code,
                                state_code=business.state_code,
                                page_number=1,
                            )
                            business.detail_raw_observation_id = used_obs_id
                            session.commit()
                    else:
                        raise

                async with _maybe_lock(db_lock):
                    repo.apply_business_detail_extraction(
                        business,
                        detail=parsed_detail,
                        detail_raw_observation_id=used_obs_id,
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

    # Step 2: Persist Playwright DOM reviews if captured as fallback, otherwise paginate HTTP/Fixture reviews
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
    if (
        not detail_blocked
        and playwright_rendered_reviews
        and (rev_chk is None or rev_chk.status not in {"completed"})
    ):
        pw_rev_payload = {
            "total_available_reviews": business.review_count or len(playwright_rendered_reviews),
            "next_page_token": None,
            "reviews": playwright_rendered_reviews,
        }
        pw_rev_page = parse_reviews_page_payload(
            pw_rev_payload, place_id=business.place_id, page_number=1
        )
        async with _maybe_lock(db_lock):
            rev_obs_id, _uri = raw_store.persist_deep_payload(
                session,
                source_id=business.source_id,
                source_key=source_key,
                run_id=business.run_id,
                place_id=business.place_id,
                section="reviews_playwright",
                raw_payload=pw_rev_payload,
                country_code=business.country_code,
                state_code=business.state_code,
                page_number=1,
            )
            ins, _ded = repo.upsert_business_reviews(
                business,
                reviews=pw_rev_page.reviews,
                page_number=1,
                reviews_raw_observation_id=rev_obs_id,
            )
            total_rev_inserted += ins
            collected_now = existing_rev_count + total_rev_inserted
            avail = business.review_count or collected_now
            repo.upsert_section_checkpoint(
                business=business,
                section_name="reviews",
                status="completed" if collected_now >= avail else "partial",
                available_records=avail,
                collected_records=collected_now,
                pages_processed=1,
                failed_pages=0,
                clear_cursor=True,
                last_collected_at=datetime.now(timezone.utc),
            )
            repo.sync_business_completeness(business)
            session.commit()
    elif (
        not detail_blocked
        and pw_reviews_checked
        and (rev_chk is None or rev_chk.status not in {"completed"})
    ):
        async with _maybe_lock(db_lock):
            avail = business.review_count or 0
            repo.upsert_section_checkpoint(
                business=business,
                section_name="reviews",
                status="not_available" if (not pw_reviews_present or avail == 0) else "failed",
                available_records=avail,
                collected_records=existing_rev_count,
                pages_processed=1,
                failed_pages=0 if (not pw_reviews_present or avail == 0) else 1,
                clear_cursor=True,
                last_error=(
                    None
                    if (not pw_reviews_present or avail == 0)
                    else "Playwright Reviews tab present but yielded 0 extracted reviews"
                ),
                last_collected_at=datetime.now(timezone.utc),
            )
            repo.sync_business_completeness(business)
            session.commit()
    elif not detail_blocked and (
        rev_chk is None
        or rev_chk.status in {"pending", "running", "failed"}
        or (rev_chk.status == "partial" and bool(rev_chk.next_cursor_token))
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
                raw_rev_payload, rev_source_tag, rev_status_code = (
                    await connector.fetch_raw_reviews_page(
                        business.place_id,
                        cursor_token=cursor,
                        page_number=next_page_num,
                        mode=mode,
                        settings=settings,
                    )
                )
                # MANDATORY: Persist raw review page BEFORE inspecting status / parsing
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
                    session.commit()

                if rev_source_tag != "fixture":
                    if rev_status_code == 429:
                        raise RateLimitError(
                            "Google Maps reviews rate-limited (HTTP 429)",
                            source_name=source_key,
                            retry_after_seconds=60.0,
                        )
                    if rev_status_code in (401, 403):
                        raise BlockedAccessError(
                            f"Google Maps reviews blocked (HTTP {rev_status_code})",
                            source_name=source_key,
                            details={"status_code": rev_status_code, "place_id": business.place_id},
                        )
                    if rev_status_code >= 400:
                        raise ConnectorError(
                            f"Google Maps reviews error HTTP {rev_status_code}",
                            source_name=source_key,
                            status_code=rev_status_code,
                            retryable=rev_status_code >= 500,
                        )

                rev_page = parse_reviews_page_payload(
                    raw_rev_payload,
                    place_id=business.place_id,
                    page_number=next_page_num,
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
                        partial_reason=(
                            "extraction_incomplete"
                            if (existing_rev_count + total_rev_inserted) > 0
                            else None
                        ),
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
                        partial_reason="temporary_failure" if collected_total > 0 else None,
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
                        partial_reason="temporary_failure" if collected_total > 0 else None,
                    )
                    repo.sync_business_completeness(business)
                    session.commit()
                break

            if rev_page.total_available_reviews is not None:
                available_rev = max(available_rev, rev_page.total_available_reviews)

            async with _maybe_lock(db_lock):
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

                rev_partial_reason: str | None = None
                if not rev_page.reviews and pages_done == 1 and not cursor and available_rev == 0:
                    rev_status = "not_available"
                elif cursor is not None and pages_done >= max_review_pages:
                    rev_status = "partial"
                    rev_partial_reason = "result_cap"
                elif cursor is not None:
                    rev_status = "running"
                elif available_rev > collected_now and collected_now == 0:
                    rev_status = "not_available"
                elif available_rev > collected_now:
                    rev_status = "partial"
                    rev_partial_reason = (
                        "temporary_failure" if failed_pages > 0 else "source_limited"
                    )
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
                    partial_reason=rev_partial_reason,
                )
                repo.sync_business_completeness(business)
                session.commit()

            if cursor is None:
                break

    # Finalize completeness and export all 7 CSV tables for this business (Option A)
    async with _maybe_lock(db_lock):
        statuses = dict(business.section_statuses_json or {})
        for sec in ALL_EXTRACTION_SECTIONS:
            statuses.setdefault(sec, "not_available")
        business.section_statuses_json = statuses
        repo.sync_business_completeness(business)
        bundle = repo.get_business_full_profile(business.id) if csv_exporter is not None else None
        session.commit()

    csv_rows_written = 0
    if csv_exporter is not None and bundle is not None:
        try:
            csv_res = await csv_exporter.export_business_bundle(
                business=business,
                reviews=bundle["reviews"],
                services=bundle["services"],
                products=bundle["products"],
                attributes=bundle["attributes"],
                media=bundle["media"],
            )
            csv_rows_written = csv_res.rows_written
            now_exp = datetime.now(timezone.utc)
            async with _maybe_lock(db_lock):
                for fname in CSV_FILENAMES:
                    cnt = int(csv_res.file_row_counts.get(fname, 0))
                    fpath = csv_res.file_paths.get(fname)
                    repo.upsert_csv_export_ledger(
                        run_id=business.run_id,
                        discovered_business_id=business.id,
                        country_code=business.country_code,
                        state_code=business.state_code,
                        category_id=business.category_id,
                        csv_filename=fname,
                        status="completed" if cnt > 0 else "skipped",
                        row_count=cnt,
                        file_path=fpath,
                        last_error=None,
                        exported_at=now_exp if cnt > 0 else None,
                    )
                repo.mark_csv_exported(
                    business,
                    status="completed",
                    sections=list(csv_res.exported_sections),
                )
                session.commit()
        except Exception as csv_exc:
            err_txt = redact_text(str(csv_exc))
            async with _maybe_lock(db_lock):
                for fname in CSV_FILENAMES:
                    repo.upsert_csv_export_ledger(
                        run_id=business.run_id,
                        discovered_business_id=business.id,
                        country_code=business.country_code,
                        state_code=business.state_code,
                        category_id=business.category_id,
                        csv_filename=fname,
                        status="failed",
                        row_count=0,
                        last_error=err_txt,
                    )
                repo.mark_csv_exported(
                    business,
                    status="failed",
                    sections=[],
                )
                session.commit()

    async with _maybe_lock(db_lock):
        return _build_outcome(
            session,
            business,
            reviews_inserted=total_rev_inserted,
            blocked=detail_blocked,
            failed=detail_failed,
            csv_rows_written=csv_rows_written,
        )


def _build_outcome(
    session: Session,
    business: GoogleMapsDiscoveredBusiness,
    *,
    reviews_inserted: int = 0,
    blocked: bool = False,
    failed: bool = False,
    csv_rows_written: int = 0,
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
        csv_rows_written=csv_rows_written,
    )


async def retry_pending_csv_exports(
    session: Session,
    *,
    run_id: str,
    csv_exporter: GoogleMapsCsvExporter,
    state_code: str | None = None,
    category_id: str | None = None,
) -> dict[str, int]:
    """Re-export pending or failed CSV bundles strictly from PostgreSQL without re-scraping."""
    repo = GoogleMapsStage1Repository(session)
    pending_businesses = repo.list_incomplete_csv_exports(
        run_id,
        state_code=state_code,
        category_id=category_id,
    )
    recovered = 0
    failed = 0
    rows_written = 0
    for biz in pending_businesses:
        bundle = repo.get_business_full_profile(biz.id)
        if bundle is None:
            continue
        try:
            csv_res = await csv_exporter.export_business_bundle(
                business=biz,
                reviews=bundle["reviews"],
                services=bundle["services"],
                products=bundle["products"],
                attributes=bundle["attributes"],
                media=bundle["media"],
            )
            now_exp = datetime.now(timezone.utc)
            for fname in CSV_FILENAMES:
                cnt = int(csv_res.file_row_counts.get(fname, 0))
                repo.upsert_csv_export_ledger(
                    run_id=biz.run_id,
                    discovered_business_id=biz.id,
                    country_code=biz.country_code,
                    state_code=biz.state_code,
                    category_id=biz.category_id,
                    csv_filename=fname,
                    status="completed" if cnt > 0 else "skipped",
                    row_count=cnt,
                    file_path=csv_res.file_paths.get(fname),
                    last_error=None,
                    exported_at=now_exp if cnt > 0 else None,
                )
            repo.mark_csv_exported(
                biz,
                status="completed",
                sections=list(csv_res.exported_sections),
            )
            session.commit()
            recovered += 1
            rows_written += csv_res.rows_written
        except Exception as exc:
            err_txt = redact_text(str(exc))
            for fname in CSV_FILENAMES:
                repo.upsert_csv_export_ledger(
                    run_id=biz.run_id,
                    discovered_business_id=biz.id,
                    country_code=biz.country_code,
                    state_code=biz.state_code,
                    category_id=biz.category_id,
                    csv_filename=fname,
                    status="failed",
                    row_count=0,
                    last_error=err_txt,
                )
            repo.mark_csv_exported(biz, status="failed", sections=[])
            session.commit()
            failed += 1
    return {
        "pending_checked": len(pending_businesses),
        "recovered_businesses": recovered,
        "failed_businesses": failed,
        "rows_written": rows_written,
    }

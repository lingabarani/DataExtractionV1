"""Google Maps Stage 1 taxonomy, progress tracking, and Country->State->Category storage API."""

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from apps.api.app.dependencies import get_db_session
from apps.api.app.schemas.google_maps import (
    BusinessAttributeItem,
    BusinessFullProfileResponse,
    BusinessMediaItem,
    BusinessProductItem,
    BusinessReviewItem,
    BusinessServiceItem,
    CategoryProgressItem,
    CountryProgressItem,
    DeepExtractionCounters,
    DiscoveredBusinessItem,
    FieldProvenanceItem,
    RunProgressResponse,
    SectionCheckpointItem,
    StateProgressItem,
    StorageCategoryNode,
    StorageCountryNode,
    StorageHierarchyResponse,
    StorageStateNode,
    SubcategoryProgressItem,
    TaxonomyCatalogResponse,
    TaxonomyCategoryNode,
    TaxonomyImportResponse,
)
from packages.agents.stage_1_discovery.google_maps import (
    DEFAULT_TAXONOMY_CSV_PATH,
    build_category_execution_plan,
    import_taxonomy_file,
)
from packages.database.models import (
    GoogleMapsBusinessMedia,
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsScrapeTask,
    GoogleMapsSectionCheckpoint,
)
from packages.database.repositories import GoogleMapsStage1Repository

router = APIRouter()

_COUNTRY_NAMES = {"US": "USA", "MX": "Mexico"}


@router.post(
    "/taxonomy/import",
    response_model=TaxonomyImportResponse,
    summary="Import & validate attached Google Maps B2B taxonomy CSV",
)
def import_google_maps_taxonomy(
    session: Annotated[Session, Depends(get_db_session)],
) -> TaxonomyImportResponse:
    report = import_taxonomy_file(session, source_path=DEFAULT_TAXONOMY_CSV_PATH)
    session.commit()
    return TaxonomyImportResponse(
        version_id=str(report.version_id) if report.version_id else None,
        version_label=report.version_label,
        file_sha256=report.file_sha256,
        already_imported=report.already_imported,
        total_rows=report.total_rows,
        main_categories_count=report.main_categories_count,
        general_rows_count=report.general_rows_count,
        subcategory_rows_count=report.subcategory_rows_count,
        level3_rows_count=report.level3_rows_count,
        active_rows_count=report.active_rows_count,
        inactive_rows_count=report.inactive_rows_count,
        warnings=list(report.warnings),
    )


@router.get(
    "/taxonomy",
    response_model=TaxonomyCatalogResponse,
    summary="Inspect active country-applicable Google Maps taxonomy categories",
)
def get_google_maps_taxonomy(
    session: Annotated[Session, Depends(get_db_session)],
    country_code: Annotated[str, Query(max_length=8)] = "US",
) -> TaxonomyCatalogResponse:
    repo = GoogleMapsStage1Repository(session)
    ver = repo.get_active_taxonomy_version()
    if ver is None:
        return TaxonomyCatalogResponse(
            version_label=None,
            country_code=country_code.upper(),
            categories_count=0,
            categories=[],
        )
    entries = repo.list_active_entries_for_country(version_id=ver.id, country_code=country_code)
    groups = build_category_execution_plan(entries, country_code=country_code)
    nodes = [
        TaxonomyCategoryNode(
            category_id=g.category_id,
            category_name=g.category_name,
            active_targets_count=len(g.targets),
            general_query=next((t.primary_query for t in g.targets if t.is_general_search), None),
            subcategories=[
                {
                    "subcategory_id": t.subcategory_id,
                    "subcategory_name": t.subcategory_name,
                    "level_3_id": t.level_3_id,
                    "level_3_name": t.level_3_name,
                    "primary_query": t.primary_query,
                    "search_query_es": t.search_query_es,
                }
                for t in g.targets
                if not t.is_general_search
            ],
        )
        for g in groups
    ]
    return TaxonomyCatalogResponse(
        version_label=ver.version_label,
        country_code=country_code.upper(),
        categories_count=len(nodes),
        categories=nodes,
    )


@router.get(
    "/runs/{run_id}/progress",
    response_model=RunProgressResponse,
    summary="Country -> State -> Category run progress (internal tiles omitted)",
)
def get_run_progress(
    run_id: str,
    session: Annotated[Session, Depends(get_db_session)],
) -> RunProgressResponse:
    tasks = list(
        session.scalars(
            select(GoogleMapsScrapeTask)
            .where(GoogleMapsScrapeTask.run_id == run_id)
            .order_by(
                GoogleMapsScrapeTask.country_code.asc(),
                GoogleMapsScrapeTask.state_code.asc(),
                GoogleMapsScrapeTask.category_id.asc(),
            )
        ).all()
    )
    by_country: dict[str, dict[str, dict[str, list[GoogleMapsScrapeTask]]]] = {}
    for t in tasks:
        by_country.setdefault(t.country_code, {}).setdefault(t.state_code, {}).setdefault(
            t.category_id, []
        ).append(t)

    countries_out: list[CountryProgressItem] = []
    for cc in sorted(by_country.keys(), key=lambda c: (c != "US", c)):
        states_map = by_country[cc]
        state_items: list[StateProgressItem] = []
        country_completed_states = 0
        country_biz = 0

        for sc in sorted(states_map.keys()):
            cats_map = states_map[sc]
            cat_items: list[CategoryProgressItem] = []
            state_name = sc
            completed_cats = 0
            pending_cats = 0
            failed_cats = 0
            state_biz = 0

            for cat_id in sorted(cats_map.keys()):
                cat_tasks = cats_map[cat_id]
                state_name = cat_tasks[0].state_name
                cat_name = cat_tasks[0].category_name

                succ = sum(1 for tk in cat_tasks if tk.status == "completed")
                zero = sum(1 for tk in cat_tasks if tk.status == "completed_zero_results")
                lim = sum(1 for tk in cat_tasks if tk.status == "limit_reached")
                fail = sum(1 for tk in cat_tasks if tk.status == "failed")
                pend = sum(
                    1 for tk in cat_tasks if tk.status in {"pending", "running", "retry_pending"}
                )
                retried = sum(1 for tk in cat_tasks if tk.retry_count > 0)
                retries = sum(tk.retry_count for tk in cat_tasks)
                biz_total = sum(tk.records_discovered for tk in cat_tasks)
                last_upd_candidates = [tk.updated_at for tk in cat_tasks if tk.updated_at is not None]
                last_upd: datetime | None = max(last_upd_candidates) if last_upd_candidates else None

                if pend > 0:
                    cat_status = "running"
                    pending_cats += 1
                elif fail > 0 and (succ + zero + lim) == 0:
                    cat_status = "failed"
                    failed_cats += 1
                elif fail > 0:
                    cat_status = "completed_with_failures"
                    failed_cats += 1
                elif lim > 0 and (succ + zero) == 0:
                    cat_status = "limit_reached"
                    completed_cats += 1
                elif succ == 0 and lim == 0 and zero == len(cat_tasks):
                    cat_status = "completed_zero_results"
                    completed_cats += 1
                else:
                    cat_status = "completed"
                    completed_cats += 1
                state_biz += biz_total

                # Subcategory rollups (aggregated across internal tiles)
                sub_map: dict[str, list[GoogleMapsScrapeTask]] = {}
                for tk in cat_tasks:
                    sub_map.setdefault(tk.subcategory_id, []).append(tk)
                sub_items = [
                    SubcategoryProgressItem(
                        subcategory_id=sub_id,
                        subcategory_name=sub_tks[0].subcategory_name,
                        status=(
                            "running"
                            if any(x.status in {"pending", "running", "retry_pending"} for x in sub_tks)
                            else (
                                "failed"
                                if all(x.status == "failed" for x in sub_tks)
                                else (
                                    "limit_reached"
                                    if any(x.status == "limit_reached" for x in sub_tks)
                                    and not any(x.status == "completed" for x in sub_tks)
                                    else (
                                        "completed_zero_results"
                                        if all(x.status == "completed_zero_results" for x in sub_tks)
                                        else "completed"
                                    )
                                )
                            )
                        ),
                        total_tasks=len(sub_tks),
                        successful_tasks=sum(1 for x in sub_tks if x.status == "completed"),
                        zero_result_tasks=sum(
                            1 for x in sub_tks if x.status == "completed_zero_results"
                        ),
                        limit_reached_tasks=sum(1 for x in sub_tks if x.status == "limit_reached"),
                        failed_tasks=sum(1 for x in sub_tks if x.status == "failed"),
                        retried_tasks=sum(1 for x in sub_tks if x.retry_count > 0),
                        retry_count=sum(x.retry_count for x in sub_tks),
                        businesses_discovered=sum(x.records_discovered for x in sub_tks),
                    )
                    for sub_id, sub_tks in sorted(sub_map.items())
                ]

                cat_items.append(
                    CategoryProgressItem(
                        category_id=cat_id,
                        category_name=cat_name,
                        status=cat_status,
                        total_tasks=len(cat_tasks),
                        total_discovered_businesses=biz_total,
                        successful_tasks=succ,
                        zero_result_tasks=zero,
                        limit_reached_tasks=lim,
                        failed_tasks=fail,
                        retried_tasks=retried,
                        retry_count=retries,
                        last_updated=last_upd,
                        subcategories=sub_items,
                    )
                )

            total_cats = len(cats_map)
            if total_cats > 0 and pending_cats == 0 and failed_cats == 0:
                country_completed_states += 1
            country_biz += state_biz
            pct = round(((completed_cats + failed_cats) / total_cats) * 100.0, 2) if total_cats else 0.0
            state_items.append(
                StateProgressItem(
                    country_code=cc,
                    state_code=sc,
                    state_name=state_name,
                    total_categories=total_cats,
                    completed_categories=completed_cats,
                    pending_categories=pending_cats,
                    failed_categories=failed_cats,
                    total_discovered_businesses=state_biz,
                    overall_progress_percent=pct,
                    categories=cat_items,
                )
            )

        total_states = len(state_items)
        c_pct = round((country_completed_states / total_states) * 100.0, 2) if total_states else 0.0
        countries_out.append(
            CountryProgressItem(
                country_code=cc,
                country_name=_COUNTRY_NAMES.get(cc, cc),
                total_states=total_states,
                completed_states=country_completed_states,
                total_discovered_businesses=country_biz,
                overall_progress_percent=c_pct,
                states=state_items,
            )
        )

    return RunProgressResponse(run_id=run_id, countries=countries_out)


@router.get(
    "/storage",
    response_model=StorageHierarchyResponse,
    summary="Visible Country -> State -> Category storage tree & businesses (no tile folders)",
)
def get_google_maps_storage_hierarchy(
    session: Annotated[Session, Depends(get_db_session)],
    run_id: Annotated[str | None, Query(max_length=100)] = None,
    country_code: Annotated[str | None, Query(max_length=8)] = None,
    state_code: Annotated[str | None, Query(max_length=32)] = None,
    category_id: Annotated[str | None, Query(max_length=40)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> StorageHierarchyResponse:
    base_stmt = select(GoogleMapsDiscoveredBusiness)
    if run_id:
        base_stmt = base_stmt.where(GoogleMapsDiscoveredBusiness.run_id == run_id)
    if country_code:
        base_stmt = base_stmt.where(
            GoogleMapsDiscoveredBusiness.country_code == country_code.strip().upper()
        )
    if state_code:
        base_stmt = base_stmt.where(
            GoogleMapsDiscoveredBusiness.state_code == state_code.strip().upper()
        )
    if category_id:
        base_stmt = base_stmt.where(
            GoogleMapsDiscoveredBusiness.category_id == category_id.strip()
        )

    all_rows = list(
        session.scalars(
            base_stmt.order_by(
                GoogleMapsDiscoveredBusiness.country_code.asc(),
                GoogleMapsDiscoveredBusiness.state_code.asc(),
                GoogleMapsDiscoveredBusiness.category_id.asc(),
                GoogleMapsDiscoveredBusiness.collected_at.desc(),
            )
        ).all()
    )

    tree: dict[str, dict[str, tuple[str, dict[str, tuple[str, int]]]]] = {}
    for row in all_rows:
        c_bucket = tree.setdefault(row.country_code, {})
        if row.state_code not in c_bucket:
            c_bucket[row.state_code] = (row.state_name, {})
        state_name, cat_bucket = c_bucket[row.state_code]
        prev_name, prev_cnt = cat_bucket.get(row.category_id, (row.category_name, 0))
        cat_bucket[row.category_id] = (prev_name, prev_cnt + 1)

    country_nodes: list[StorageCountryNode] = []
    for cc in sorted(tree.keys(), key=lambda c: (c != "US", c)):
        state_nodes: list[StorageStateNode] = []
        c_total = 0
        for sc in sorted(tree[cc].keys()):
            s_name, cat_map = tree[cc][sc]
            cat_nodes = [
                StorageCategoryNode(category_id=cid, category_name=cname, business_count=cnt)
                for cid, (cname, cnt) in sorted(cat_map.items())
            ]
            s_total = sum(cn.business_count for cn in cat_nodes)
            c_total += s_total
            state_nodes.append(
                StorageStateNode(
                    state_code=sc,
                    state_name=s_name,
                    business_count=s_total,
                    categories=cat_nodes,
                )
            )
        country_nodes.append(
            StorageCountryNode(
                country_code=cc,
                country_name=_COUNTRY_NAMES.get(cc, cc),
                business_count=c_total,
                states=state_nodes,
            )
        )

    page_rows = all_rows[offset : offset + limit]
    records_out = [
        DiscoveredBusinessItem(
            id=str(r.id),
            run_id=r.run_id,
            country_code=r.country_code,
            state_code=r.state_code,
            state_name=r.state_name,
            category_id=r.category_id,
            category_name=r.category_name,
            subcategory_id=r.subcategory_id,
            subcategory_name=r.subcategory_name,
            place_id=r.place_id,
            cid=r.cid,
            ftid=r.ftid,
            business_name=r.business_name,
            primary_category=r.primary_category,
            additional_categories=list(r.additional_categories_json),
            address=r.address,
            city=r.city,
            postal_code=r.postal_code,
            latitude=r.latitude,
            longitude=r.longitude,
            phone=r.phone,
            international_phone=r.international_phone,
            website=r.website,
            listing_url=r.listing_url,
            rating=r.rating,
            review_count=r.review_count,
            business_status=r.business_status,
            description=r.description,
            price_info=r.price_info,
            services=list(r.services_json or []),
            detail_extraction_status=r.detail_extraction_status,
            completeness_percent=float(r.completeness_percent or 0.0),
            reviews_collected=int((r.extraction_metrics_json or {}).get("reviews_collected", 0)),
            services_collected=int((r.extraction_metrics_json or {}).get("services_collected", len(r.services_json or []))),
            photos_indexed=int((r.extraction_metrics_json or {}).get("photos_indexed", 0)),
            collected_at=r.collected_at,
        )
        for r in page_rows
    ]

    biz_ids = [r.id for r in all_rows]
    if biz_ids:
        rev_total = int(
            session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessReview)
                .where(GoogleMapsBusinessReview.discovered_business_id.in_(biz_ids))
            )
            or 0
        )
        svc_total = int(
            session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessService)
                .where(GoogleMapsBusinessService.discovered_business_id.in_(biz_ids))
            )
            or 0
        )
        media_total = int(
            session.scalar(
                select(func.count())
                .select_from(GoogleMapsBusinessMedia)
                .where(GoogleMapsBusinessMedia.discovered_business_id.in_(biz_ids))
            )
            or 0
        )
        failed_sec = int(
            session.scalar(
                select(func.count())
                .select_from(GoogleMapsSectionCheckpoint)
                .where(
                    GoogleMapsSectionCheckpoint.discovered_business_id.in_(biz_ids),
                    GoogleMapsSectionCheckpoint.status == "failed",
                )
            )
            or 0
        )
        blocked_sec = int(
            session.scalar(
                select(func.count())
                .select_from(GoogleMapsSectionCheckpoint)
                .where(
                    GoogleMapsSectionCheckpoint.discovered_business_id.in_(biz_ids),
                    GoogleMapsSectionCheckpoint.status == "blocked",
                )
            )
            or 0
        )
    else:
        rev_total = svc_total = media_total = failed_sec = blocked_sec = 0

    with_details = sum(
        1 for r in all_rows if r.detail_extraction_status in {"completed", "partial"}
    )
    partially_extracted = sum(1 for r in all_rows if r.detail_extraction_status == "partial")
    fully_extracted = sum(1 for r in all_rows if r.detail_extraction_status == "completed")

    return StorageHierarchyResponse(
        total_businesses=len(all_rows),
        countries=country_nodes,
        records=records_out,
        deep_counters=DeepExtractionCounters(
            businesses_discovered=len(all_rows),
            businesses_with_details=with_details,
            businesses_partially_extracted=partially_extracted,
            businesses_fully_extracted=fully_extracted,
            reviews_collected=rev_total,
            services_collected=svc_total,
            photos_indexed=media_total,
            failed_extraction_tasks=failed_sec,
            blocked_requests=blocked_sec,
        ),
    )


@router.get(
    "/businesses/{business_id}",
    response_model=BusinessFullProfileResponse,
    summary="Complete traceable Google Maps company profile with reviews, services, products, attributes, media, provenance, and extraction history",
)
def get_google_maps_business_profile(
    business_id: UUID,
    session: Annotated[Session, Depends(get_db_session)],
) -> BusinessFullProfileResponse:
    repo = GoogleMapsStage1Repository(session)
    bundle = repo.get_business_full_profile(business_id)
    if bundle is None:
        raise HTTPException(status_code=404, detail="Google Maps business record not found")

    b = bundle["business"]
    return BusinessFullProfileResponse(
        id=str(b.id),
        run_id=b.run_id,
        country_code=b.country_code,
        state_code=b.state_code,
        state_name=b.state_name,
        category_id=b.category_id,
        category_name=b.category_name,
        subcategory_id=b.subcategory_id,
        subcategory_name=b.subcategory_name,
        place_id=b.place_id,
        cid=b.cid,
        ftid=b.ftid,
        business_name=b.business_name,
        primary_category=b.primary_category,
        additional_categories=list(b.additional_categories_json or []),
        description=b.description,
        business_type=b.business_type,
        business_status=b.business_status,
        establishment_info=b.establishment_info,
        listing_url=b.listing_url,
        address=b.address,
        street_address=b.street_address,
        street_number=b.street_number,
        street_name=b.street_name,
        city=b.city,
        county_district=b.county_district,
        postal_code=b.postal_code,
        latitude=b.latitude,
        longitude=b.longitude,
        location_map_url=b.location_map_url,
        plus_code=b.plus_code,
        branch_info=b.branch_info,
        phone=b.phone,
        additional_phones=list(b.additional_phones_json or []),
        international_phone=b.international_phone,
        website=b.website,
        appointment_url=b.appointment_url,
        booking_url=b.booking_url,
        contact_url=b.contact_url,
        emails=list(b.emails_json or []),
        opening_hours=b.opening_hours_json,
        timezone=b.timezone,
        is_open_now=b.is_open_now,
        temporarily_closed=b.temporarily_closed,
        permanently_closed=b.permanently_closed,
        special_hours=list(b.special_hours_json or []),
        holiday_hours=list(b.holiday_hours_json or []),
        price_info=b.price_info,
        rating=b.rating,
        review_count=b.review_count,
        rating_distribution=dict(b.rating_distribution_json or {}),
        popular_times=b.popular_times_json,
        live_busyness=b.live_busyness_json,
        questions_answers=list(b.questions_answers_json or []),
        highlights=list(b.highlights_json or []),
        announcements=list(b.announcements_json or []),
        related_businesses=list(b.related_businesses_json or []),
        detail_extraction_status=b.detail_extraction_status,
        completeness_percent=float(b.completeness_percent or 0.0),
        section_statuses=dict(b.section_statuses_json or {}),
        extraction_metrics=dict(b.extraction_metrics_json or {}),
        raw_observation_id=str(b.raw_observation_id),
        detail_raw_observation_id=(
            str(b.detail_raw_observation_id) if b.detail_raw_observation_id else None
        ),
        collected_at=b.collected_at,
        extracted_at=b.extracted_at,
        reviews=[
            BusinessReviewItem(
                id=str(rv.id),
                review_id=rv.review_id,
                reviewer_name=rv.reviewer_name,
                reviewer_profile_url=rv.reviewer_profile_url,
                reviewer_profile_id=rv.reviewer_profile_id,
                review_text=rv.review_text,
                star_rating=rv.star_rating,
                published_at=rv.published_at,
                relative_time=rv.relative_time,
                review_language=rv.review_language,
                reviewer_photos=list(rv.reviewer_photos_json or []),
                likes_count=rv.likes_count,
                owner_response=rv.owner_response,
                owner_response_date=rv.owner_response_date,
                review_url=rv.review_url,
                page_number=rv.page_number,
            )
            for rv in bundle["reviews"]
        ],
        services=[
            BusinessServiceItem(
                id=str(sv.id),
                service_name=sv.service_name,
                service_description=sv.service_description,
                service_category=sv.service_category,
                price_info=sv.price_info,
                service_url=sv.service_url,
                booking_info=sv.booking_info,
            )
            for sv in bundle["services"]
        ],
        products=[
            BusinessProductItem(
                id=str(pr.id),
                product_name=pr.product_name,
                product_description=pr.product_description,
                product_category=pr.product_category,
                price_text=pr.price_text,
                currency=pr.currency,
                image_url=pr.image_url,
                product_url=pr.product_url,
                is_menu_item=pr.is_menu_item,
            )
            for pr in bundle["products"]
        ],
        attributes=[
            BusinessAttributeItem(
                id=str(at.id),
                attribute_group=at.attribute_group,
                attribute_key=at.attribute_key,
                attribute_value=at.attribute_value,
            )
            for at in bundle["attributes"]
        ],
        media=[
            BusinessMediaItem(
                id=str(md.id),
                photo_id=md.photo_id,
                photo_url=md.photo_url,
                photo_category=md.photo_category,
                description=md.description,
                source_name=md.source_name,
            )
            for md in bundle["media"]
        ],
        section_checkpoints=[
            SectionCheckpointItem(
                section_name=chk.section_name,
                status=chk.status,
                available_records=chk.available_records,
                collected_records=chk.collected_records,
                pages_processed=chk.pages_processed,
                failed_pages=chk.failed_pages,
                next_cursor_token=chk.next_cursor_token,
                retry_count=chk.retry_count,
                last_error=chk.last_error,
                last_collected_at=chk.last_collected_at,
            )
            for chk in bundle["checkpoints"]
        ],
        provenance=[
            FieldProvenanceItem(
                field_name=pv.field_name,
                source_key=pv.source_key,
                observation_id=str(pv.observation_id) if pv.observation_id else None,
                extraction_version=pv.extraction_version,
                confidence=pv.confidence,
                observed_at=pv.observed_at,
            )
            for pv in bundle["provenance"]
        ],
    )

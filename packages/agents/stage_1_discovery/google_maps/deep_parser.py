"""Structured parsers for deep Google Maps Stage 1 business details, reviews, services, products, attributes, and media."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Any

from packages.agents.stage_1_discovery.google_maps.deep_models import (
    ALL_EXTRACTION_SECTIONS,
    VALID_PHOTO_CATEGORIES,
    BusinessDetailExtraction,
    ExtractedAttributeItem,
    ExtractedMediaItem,
    ExtractedProductItem,
    ExtractedReviewItem,
    ExtractedServiceItem,
    ReviewsPageResult,
)
from packages.agents.stage_1_discovery.google_maps.search_rpc import (
    GoogleMapsParseError,
    _extract_app_initialization_data,
    detect_block_signal,
    strip_google_xssi_prefix,
)
from packages.core.exceptions import BlockedAccessError

GOOGLE_MAPS_SOURCE_NAME = "google_maps_places"
GOOGLE_MAPS_DETAIL_PARSER_VERSION = "gmaps_detail_v1"
GOOGLE_MAPS_REVIEWS_PARSER_VERSION = "gmaps_reviews_v1"

_JSON_LD_RE = re.compile(
    r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.DOTALL | re.IGNORECASE,
)
_STREET_SPLIT_RE = re.compile(r"^\s*(\d+[A-Za-z0-9\-/]*)\s+(.+?)\s*$")
_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")


def _clean_str(val: Any) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def _clean_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _clean_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _parse_iso_datetime(val: Any) -> datetime | None:
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    text = _clean_str(val)
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _split_street_number_and_name(street_address: str | None) -> tuple[str | None, str | None]:
    """Extract unambiguous leading street number and street name without fabricating."""
    if not street_address:
        return None, None
    first_part = street_address.split(",")[0].strip()
    m = _STREET_SPLIT_RE.match(first_part)
    if not m:
        return None, first_part or None
    return m.group(1).strip(), m.group(2).strip()


def _extract_json_ld_local_business(html_text: str) -> dict[str, Any] | None:
    """Extract schema.org LocalBusiness / Organization JSON-LD if present in public HTML."""
    for raw_block in _JSON_LD_RE.findall(html_text):
        try:
            parsed = json.loads(raw_block.strip())
        except ValueError:
            continue
        candidates = parsed if isinstance(parsed, list) else [parsed]
        for item in candidates:
            if not isinstance(item, dict):
                continue
            item_type = str(item.get("@type") or "").lower()
            if item_type and any(
                k in item_type
                for k in ("business", "organization", "hospital", "hotel", "medical", "place", "store")
            ):
                return item
            if "name" in item and ("address" in item or "telephone" in item):
                return item
    return None


def _normalize_opening_hours(raw_hours: Any) -> dict[str, Any] | None:
    """Normalize weekly intervals into ``{"days": {...}}`` or preserve valid structured dict."""
    if raw_hours is None:
        return None
    if isinstance(raw_hours, dict):
        return dict(raw_hours) if raw_hours else None
    if isinstance(raw_hours, list):
        days: dict[str, list[dict[str, str]]] = {}
        for spec in raw_hours:
            if not isinstance(spec, dict):
                continue
            day_names = spec.get("dayOfWeek")
            opens = _clean_str(spec.get("opens"))
            closes = _clean_str(spec.get("closes"))
            if isinstance(day_names, str):
                day_names = [day_names]
            if isinstance(day_names, list):
                for d in day_names:
                    key = str(d).rsplit("/", 1)[-1].strip()
                    if key:
                        days.setdefault(key, []).append(
                            {"opens": opens or "", "closes": closes or ""}
                        )
        return {"days": days} if days else None
    return None


def _normalize_services(raw_services: Any) -> list[ExtractedServiceItem]:
    items: list[ExtractedServiceItem] = []
    if not isinstance(raw_services, list):
        return items
    seen: set[tuple[str, str]] = set()
    for entry in raw_services:
        if isinstance(entry, str):
            name = _clean_str(entry)
            if not name:
                continue
            key = (name.lower(), "")
            if key not in seen:
                seen.add(key)
                items.append(ExtractedServiceItem(service_name=name))
        elif isinstance(entry, dict):
            name = _clean_str(entry.get("service_name") or entry.get("name"))
            if not name:
                continue
            cat = _clean_str(entry.get("service_category") or entry.get("category"))
            key = (name.lower(), (cat or "").lower())
            if key in seen:
                continue
            seen.add(key)
            items.append(
                ExtractedServiceItem(
                    service_name=name,
                    service_description=_clean_str(
                        entry.get("service_description") or entry.get("description")
                    ),
                    service_category=cat,
                    price_info=_clean_str(entry.get("price_info") or entry.get("price")),
                    service_url=_clean_str(entry.get("service_url") or entry.get("url")),
                    booking_info=_clean_str(entry.get("booking_info")),
                )
            )
    return items


def _normalize_products(raw_products: Any) -> list[ExtractedProductItem]:
    items: list[ExtractedProductItem] = []
    if not isinstance(raw_products, list):
        return items
    seen: set[tuple[str, str]] = set()
    for entry in raw_products:
        if not isinstance(entry, dict):
            continue
        name = _clean_str(entry.get("product_name") or entry.get("name"))
        if not name:
            continue
        cat = _clean_str(entry.get("product_category") or entry.get("category"))
        key = (name.lower(), (cat or "").lower())
        if key in seen:
            continue
        seen.add(key)
        items.append(
            ExtractedProductItem(
                product_name=name,
                product_description=_clean_str(
                    entry.get("product_description") or entry.get("description")
                ),
                product_category=cat,
                price_text=_clean_str(entry.get("price_text") or entry.get("price")),
                currency=_clean_str(entry.get("currency")),
                image_url=_clean_str(entry.get("image_url") or entry.get("image")),
                product_url=_clean_str(entry.get("product_url") or entry.get("url")),
                is_menu_item=bool(entry.get("is_menu_item", False)),
            )
        )
    return items


def _normalize_attributes(raw_attrs: Any) -> list[ExtractedAttributeItem]:
    items: list[ExtractedAttributeItem] = []
    seen: set[tuple[str, str]] = set()
    if isinstance(raw_attrs, list):
        for entry in raw_attrs:
            if not isinstance(entry, dict):
                continue
            grp = _clean_str(entry.get("attribute_group") or entry.get("group")) or "general"
            key_name = _clean_str(entry.get("attribute_key") or entry.get("key"))
            val = entry.get("attribute_value") if "attribute_value" in entry else entry.get("value")
            if not key_name or val is None:
                continue
            val_str = ", ".join(str(x) for x in val) if isinstance(val, list) else str(val).strip()
            if not val_str:
                continue
            dedupe = (grp.lower(), key_name.lower())
            if dedupe not in seen:
                seen.add(dedupe)
                items.append(
                    ExtractedAttributeItem(
                        attribute_group=grp,
                        attribute_key=key_name,
                        attribute_value=val_str,
                    )
                )
    elif isinstance(raw_attrs, dict):
        for grp_or_key, val in raw_attrs.items():
            if isinstance(val, dict):
                for sub_k, sub_v in val.items():
                    if sub_v is None:
                        continue
                    v_str = (
                        ", ".join(str(x) for x in sub_v)
                        if isinstance(sub_v, list)
                        else str(sub_v).strip()
                    )
                    if v_str:
                        dedupe = (str(grp_or_key).lower(), str(sub_k).lower())
                        if dedupe not in seen:
                            seen.add(dedupe)
                            items.append(
                                ExtractedAttributeItem(
                                    attribute_group=str(grp_or_key),
                                    attribute_key=str(sub_k),
                                    attribute_value=v_str,
                                )
                            )
            elif val is not None:
                v_str = ", ".join(str(x) for x in val) if isinstance(val, list) else str(val).strip()
                if v_str:
                    dedupe = ("general", str(grp_or_key).lower())
                    if dedupe not in seen:
                        seen.add(dedupe)
                        items.append(
                            ExtractedAttributeItem(
                                attribute_group="general",
                                attribute_key=str(grp_or_key),
                                attribute_value=v_str,
                            )
                        )
    return items


def _normalize_media(raw_media: Any) -> list[ExtractedMediaItem]:
    items: list[ExtractedMediaItem] = []
    if not isinstance(raw_media, list):
        return items
    seen: set[str] = set()
    for idx, entry in enumerate(raw_media):
        if isinstance(entry, str):
            url = _clean_str(entry)
            if not url:
                continue
            photo_id = f"photo_{idx}_{abs(hash(url)) % 1000000}"
            cat = "other"
            desc = None
            src = GOOGLE_MAPS_SOURCE_NAME
        elif isinstance(entry, dict):
            url = _clean_str(entry.get("photo_url") or entry.get("url"))
            if not url:
                continue
            photo_id = _clean_str(entry.get("photo_id") or entry.get("id")) or f"photo_{idx}"
            raw_cat = (_clean_str(entry.get("photo_category") or entry.get("category")) or "other").lower()
            cat = raw_cat if raw_cat in VALID_PHOTO_CATEGORIES else "other"
            desc = _clean_str(entry.get("description") or entry.get("caption"))
            src = _clean_str(entry.get("source_name") or entry.get("source")) or GOOGLE_MAPS_SOURCE_NAME
        else:
            continue
        if photo_id in seen:
            continue
        seen.add(photo_id)
        items.append(
            ExtractedMediaItem(
                photo_id=photo_id,
                photo_url=url,
                photo_category=cat,  # type: ignore[arg-type]
                description=desc,
                source_name=src,
            )
        )
    return items


def parse_business_detail_payload(
    raw_payload: dict[str, Any] | str,
    *,
    place_id: str,
    base_extracted: dict[str, Any] | None = None,
) -> BusinessDetailExtraction:
    """Parse structured fixture JSON, JSON-LD public HTML, or validated detail payload safely."""
    base = dict(base_extracted or {})
    payload_dict: dict[str, Any]

    if isinstance(raw_payload, str):
        if not raw_payload.strip():
            raise GoogleMapsParseError(
                "Empty business detail response body",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                retryable=True,
            )
        block_sig = detect_block_signal(raw_payload)
        if block_sig is not None:
            raise BlockedAccessError(
                f"Google Maps access restricted during detail fetch ({block_sig!r})",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                details={"block_signal": block_sig, "place_id": place_id},
            )
        cleaned = strip_google_xssi_prefix(raw_payload)
        try:
            loaded = json.loads(cleaned)
            if not isinstance(loaded, dict):
                raise GoogleMapsParseError(
                    "Unexpected non-object JSON payload in detail response",
                    source_name=GOOGLE_MAPS_SOURCE_NAME,
                    retryable=False,
                )
            payload_dict = loaded
        except ValueError as exc:
            json_ld = _extract_json_ld_local_business(raw_payload)
            if json_ld is not None:
                raw_addr = json_ld.get("address")
                addr_obj: dict[str, Any] = raw_addr if isinstance(raw_addr, dict) else {}
                raw_geo = json_ld.get("geo")
                geo_obj: dict[str, Any] = raw_geo if isinstance(raw_geo, dict) else {}
                raw_agg = json_ld.get("aggregateRating")
                agg_obj: dict[str, Any] = raw_agg if isinstance(raw_agg, dict) else {}
                payload_dict = {
                    "business_name": json_ld.get("name"),
                    "description": json_ld.get("description"),
                    "phone": json_ld.get("telephone"),
                    "website": json_ld.get("url"),
                    "street_address": addr_obj.get("streetAddress"),
                    "city": addr_obj.get("addressLocality"),
                    "state": addr_obj.get("addressRegion"),
                    "postal_code": addr_obj.get("postalCode"),
                    "country": addr_obj.get("addressCountry"),
                    "latitude": geo_obj.get("latitude"),
                    "longitude": geo_obj.get("longitude"),
                    "rating": agg_obj.get("ratingValue"),
                    "review_count": agg_obj.get("reviewCount"),
                    "opening_hours": _normalize_opening_hours(
                        json_ld.get("openingHoursSpecification")
                    ),
                    "price_info": json_ld.get("priceRange"),
                    "media": json_ld.get("photo") or json_ld.get("image") or [],
                    "_source_format": "schema_org_json_ld",
                    "_raw_html_length": len(raw_payload),
                }
            else:
                app_state = _extract_app_initialization_data(raw_payload)
                p_tuple: list[Any] | None = None
                if isinstance(app_state, list):
                    if len(app_state) > 6 and isinstance(app_state[6], list) and len(app_state[6]) > 11:
                        p_tuple = app_state[6]
                    elif (
                        len(app_state) > 0
                        and isinstance(app_state[0], list)
                        and len(app_state[0]) > 1
                        and isinstance(app_state[0][1], list)
                        and len(app_state[0][1]) > 1
                        and isinstance(app_state[0][1][1], list)
                        and len(app_state[0][1][1]) > 14
                        and isinstance(app_state[0][1][1][14], list)
                    ):
                        p_tuple = app_state[0][1][1][14]
                if not p_tuple or not (len(p_tuple) > 11 and p_tuple[11]):
                    raise GoogleMapsParseError(
                        "Detail HTML response did not contain block signal, JSON-LD, or verified APP_INITIALIZATION_STATE place data",
                        source_name=GOOGLE_MAPS_SOURCE_NAME,
                        retryable=False,
                    ) from exc

                raw_phone = (
                    p_tuple[178][0][0]
                    if len(p_tuple) > 178
                    and isinstance(p_tuple[178], list)
                    and p_tuple[178]
                    and isinstance(p_tuple[178][0], list)
                    and p_tuple[178][0]
                    else None
                )
                raw_e164 = (
                    p_tuple[178][0][3]
                    if len(p_tuple) > 178
                    and isinstance(p_tuple[178], list)
                    and p_tuple[178]
                    and isinstance(p_tuple[178][0], list)
                    and len(p_tuple[178][0]) > 3
                    else None
                )
                cats = (
                    [str(c).strip() for c in p_tuple[13] if c is not None and str(c).strip()]
                    if len(p_tuple) > 13 and isinstance(p_tuple[13], list)
                    else []
                )
                payload_dict = {
                    "business_name": _clean_str(p_tuple[11]),
                    "ftid": _clean_str(p_tuple[10]) if len(p_tuple) > 10 else None,
                    "primary_category": cats[0] if cats else None,
                    "additional_categories": cats,
                    "address": _clean_str(p_tuple[39]) if len(p_tuple) > 39 else None,
                    "website": (
                        _clean_str(p_tuple[7][0])
                        if len(p_tuple) > 7 and isinstance(p_tuple[7], list) and p_tuple[7]
                        else None
                    ),
                    "phone": _clean_str(raw_phone),
                    "international_phone": _clean_str(raw_e164),
                    "latitude": (
                        _clean_float(p_tuple[9][2])
                        if len(p_tuple) > 9 and isinstance(p_tuple[9], list) and len(p_tuple[9]) > 2
                        else None
                    ),
                    "longitude": (
                        _clean_float(p_tuple[9][3])
                        if len(p_tuple) > 9 and isinstance(p_tuple[9], list) and len(p_tuple[9]) > 3
                        else None
                    ),
                    "rating": (
                        _clean_float(p_tuple[4][7])
                        if len(p_tuple) > 4 and isinstance(p_tuple[4], list) and len(p_tuple[4]) > 7
                        else None
                    ),
                    "review_count": (
                        _clean_int(p_tuple[4][8])
                        if len(p_tuple) > 4 and isinstance(p_tuple[4], list) and len(p_tuple[4]) > 8
                        else None
                    ),
                    "_source_format": "app_initialization_state",
                    "_raw_html_length": len(raw_payload),
                }
    elif isinstance(raw_payload, dict):
        payload_dict = dict(raw_payload)
    else:
        raise GoogleMapsParseError(
            "Unsupported detail payload type",
            source_name=GOOGLE_MAPS_SOURCE_NAME,
            retryable=False,
        )

    street_address = _clean_str(payload_dict.get("street_address") or base.get("street_address"))
    full_address = _clean_str(payload_dict.get("address") or base.get("address"))
    inferred_num, inferred_street = _split_street_number_and_name(street_address or full_address)
    street_number = _clean_str(payload_dict.get("street_number")) or inferred_num
    street_name = _clean_str(payload_dict.get("street_name")) or inferred_street

    # Strictly preserve verified public emails if exposed by source; never fabricate
    raw_emails = payload_dict.get("emails") or []
    verified_emails = [
        str(e).strip().lower()
        for e in (raw_emails if isinstance(raw_emails, list) else [])
        if _EMAIL_RE.match(str(e).strip())
    ]

    services = _normalize_services(payload_dict.get("services"))
    products = _normalize_products(payload_dict.get("products") or payload_dict.get("menu_items"))
    attributes = _normalize_attributes(payload_dict.get("attributes"))
    media = _normalize_media(payload_dict.get("media") or payload_dict.get("photos"))
    opening_hours = _normalize_opening_hours(payload_dict.get("opening_hours") or base.get("opening_hours"))

    rating_dist_raw = payload_dict.get("rating_distribution") or {}
    rating_distribution: dict[str, int] = {}
    if isinstance(rating_dist_raw, dict):
        for star_key in ("5", "4", "3", "2", "1"):
            val = _clean_int(rating_dist_raw.get(star_key) or rating_dist_raw.get(int(star_key)))
            if val is not None:
                rating_distribution[star_key] = val

    qas = [q for q in (payload_dict.get("questions_answers") or []) if isinstance(q, dict)]
    highlights = [str(h).strip() for h in (payload_dict.get("highlights") or []) if str(h).strip()]
    announcements = [a for a in (payload_dict.get("announcements") or []) if isinstance(a, dict)]
    related = [r for r in (payload_dict.get("related_businesses") or []) if isinstance(r, dict)]

    # Determine honest section statuses
    section_statuses: dict[str, str] = {sec: "not_available" for sec in ALL_EXTRACTION_SECTIONS}
    b_name = _clean_str(payload_dict.get("business_name") or base.get("business_name"))
    desc = _clean_str(payload_dict.get("description") or base.get("description"))
    b_status = _clean_str(payload_dict.get("business_status") or base.get("business_status"))
    section_statuses["business_details"] = (
        "completed" if (b_name and (full_address or street_address) and (desc or b_status)) else "partial"
    )

    phone = _clean_str(payload_dict.get("phone") or base.get("phone"))
    intl_phone = _clean_str(
        payload_dict.get("international_phone") or base.get("international_phone")
    )
    website = _clean_str(payload_dict.get("website") or base.get("website"))
    appt_url = _clean_str(payload_dict.get("appointment_url"))
    book_url = _clean_str(payload_dict.get("booking_url"))
    contact_url = _clean_str(payload_dict.get("contact_url"))
    section_statuses["contact_information"] = (
        "completed" if (phone or intl_phone or website or appt_url or book_url or contact_url) else "not_available"
    )

    special_hours = [s for s in (payload_dict.get("special_hours") or []) if isinstance(s, dict)]
    holiday_hours = [h for h in (payload_dict.get("holiday_hours") or []) if isinstance(h, dict)]
    temporarily_closed = payload_dict.get("temporarily_closed")
    permanently_closed = payload_dict.get("permanently_closed")
    if opening_hours:
        section_statuses["operating_hours"] = "completed"
    elif temporarily_closed or permanently_closed:
        section_statuses["operating_hours"] = "partial"

    rating_val = _clean_float(payload_dict.get("rating") if "rating" in payload_dict else base.get("rating"))
    rev_count = _clean_int(
        payload_dict.get("review_count") if "review_count" in payload_dict else base.get("review_count")
    )
    if rating_val is not None or rev_count is not None:
        section_statuses["rating_summary"] = "completed" if rating_distribution else "partial"

    if services:
        section_statuses["services"] = "completed"
    if products:
        section_statuses["products"] = "completed"
    if attributes:
        section_statuses["attributes"] = "completed"
    if media:
        section_statuses["photos"] = "completed"
    if qas:
        section_statuses["questions_answers"] = "completed"

    # Reviews section stays pending/not_available until paginated review extraction completes
    section_statuses["reviews"] = "pending" if (rev_count or 0) > 0 else "not_available"

    # Explicit overrides from source payload if provided
    explicit_statuses = payload_dict.get("section_statuses")
    if isinstance(explicit_statuses, dict):
        for k, v in explicit_statuses.items():
            if k in section_statuses and isinstance(v, str):
                section_statuses[k] = v

    additional_phones = [
        str(p).strip() for p in (payload_dict.get("additional_phones") or []) if str(p).strip()
    ]
    additional_cats = [
        str(c).strip()
        for c in (
            payload_dict.get("additional_categories") or base.get("additional_categories") or []
        )
        if str(c).strip()
    ]

    unavailable_fields = [
        k
        for k, val in {
            "emails": verified_emails,
            "products": products,
            "questions_answers": qas,
            "popular_times": payload_dict.get("popular_times"),
            "live_busyness": payload_dict.get("live_busyness"),
            "plus_code": payload_dict.get("plus_code"),
        }.items()
        if not val
    ]

    return BusinessDetailExtraction(
        place_id=place_id,
        cid=_clean_str(payload_dict.get("cid") or base.get("cid")),
        ftid=_clean_str(payload_dict.get("ftid") or base.get("ftid")),
        business_name=b_name,
        primary_category=_clean_str(payload_dict.get("primary_category") or base.get("primary_category") or base.get("category")),
        additional_categories=additional_cats,
        description=desc,
        business_type=_clean_str(payload_dict.get("business_type")),
        business_status=b_status,
        establishment_info=_clean_str(payload_dict.get("establishment_info")),
        listing_url=_clean_str(payload_dict.get("listing_url") or base.get("listing_url")),
        address=full_address,
        street_address=street_address or full_address,
        street_number=street_number,
        street_name=street_name,
        city=_clean_str(payload_dict.get("city") or base.get("city")),
        county_district=_clean_str(payload_dict.get("county_district") or payload_dict.get("county")),
        state=_clean_str(payload_dict.get("state") or base.get("state")),
        postal_code=_clean_str(payload_dict.get("postal_code") or base.get("postal_code")),
        country=_clean_str(payload_dict.get("country") or base.get("country")),
        latitude=_clean_float(payload_dict.get("latitude") if "latitude" in payload_dict else base.get("latitude")),
        longitude=_clean_float(payload_dict.get("longitude") if "longitude" in payload_dict else base.get("longitude")),
        location_map_url=_clean_str(
            payload_dict.get("location_map_url") or payload_dict.get("listing_url") or base.get("listing_url")
        ),
        plus_code=_clean_str(payload_dict.get("plus_code")),
        branch_info=_clean_str(payload_dict.get("branch_info")),
        phone=phone,
        additional_phones=additional_phones,
        international_phone=intl_phone,
        website=website,
        appointment_url=appt_url,
        booking_url=book_url,
        contact_url=contact_url,
        emails=verified_emails,
        opening_hours=opening_hours,
        timezone=_clean_str(payload_dict.get("timezone")),
        is_open_now=payload_dict.get("is_open_now")
        if isinstance(payload_dict.get("is_open_now"), bool)
        else None,
        temporarily_closed=temporarily_closed if isinstance(temporarily_closed, bool) else None,
        permanently_closed=permanently_closed if isinstance(permanently_closed, bool) else None,
        special_hours=special_hours,
        holiday_hours=holiday_hours,
        price_info=_clean_str(payload_dict.get("price_info") or base.get("price_info")),
        rating=rating_val,
        review_count=rev_count,
        rating_distribution=rating_distribution,
        services=services,
        products=products,
        attributes=attributes,
        media=media,
        popular_times=payload_dict.get("popular_times")
        if isinstance(payload_dict.get("popular_times"), dict)
        else None,
        live_busyness=payload_dict.get("live_busyness")
        if isinstance(payload_dict.get("live_busyness"), dict)
        else None,
        questions_answers=qas,
        highlights=highlights,
        announcements=announcements,
        related_businesses=related,
        section_statuses=section_statuses,
        raw_payload=payload_dict,
        parser_version=GOOGLE_MAPS_DETAIL_PARSER_VERSION,
        unavailable_fields=unavailable_fields,
    )


def parse_reviews_page_payload(
    raw_payload: dict[str, Any] | str,
    *,
    place_id: str,
    page_number: int = 1,
) -> ReviewsPageResult:
    """Parse one paginated batch of Google Maps customer reviews cleanly."""
    if isinstance(raw_payload, str):
        if not raw_payload.strip():
            raise GoogleMapsParseError(
                "Empty reviews response body",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                retryable=True,
            )
        block_sig = detect_block_signal(raw_payload)
        if block_sig is not None:
            raise BlockedAccessError(
                f"Google Maps access restricted during reviews fetch ({block_sig!r})",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                details={"block_signal": block_sig, "place_id": place_id},
            )
        cleaned = strip_google_xssi_prefix(raw_payload)
        try:
            loaded = json.loads(cleaned)
        except ValueError as exc:
            raise GoogleMapsParseError(
                "Malformed non-JSON reviews payload",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                retryable=False,
            ) from exc
        if not isinstance(loaded, dict):
            raise GoogleMapsParseError(
                "Unsupported non-object reviews response format",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                retryable=False,
            )
        payload = loaded
    elif isinstance(raw_payload, dict):
        payload = dict(raw_payload)
    else:
        raise GoogleMapsParseError(
            "Unsupported reviews payload type",
            source_name=GOOGLE_MAPS_SOURCE_NAME,
            retryable=False,
        )

    raw_reviews = payload.get("reviews")
    if raw_reviews is None:
        raw_reviews = []
    if not isinstance(raw_reviews, list):
        raise GoogleMapsParseError(
            "Malformed reviews list in reviews response",
            source_name=GOOGLE_MAPS_SOURCE_NAME,
            retryable=False,
        )

    parsed_reviews: list[ExtractedReviewItem] = []
    for idx, entry in enumerate(raw_reviews):
        if not isinstance(entry, dict):
            continue
        review_id = _clean_str(entry.get("review_id") or entry.get("id"))
        if not review_id:
            raise GoogleMapsParseError(
                f"Missing review_id at index {idx}",
                source_name=GOOGLE_MAPS_SOURCE_NAME,
                retryable=False,
            )
        photos = [
            str(u).strip() for u in (entry.get("reviewer_photos") or entry.get("photos") or []) if str(u).strip()
        ]
        parsed_reviews.append(
            ExtractedReviewItem(
                review_id=review_id,
                reviewer_name=_clean_str(entry.get("reviewer_name") or entry.get("author_name")),
                reviewer_profile_url=_clean_str(
                    entry.get("reviewer_profile_url") or entry.get("author_url")
                ),
                reviewer_profile_id=_clean_str(entry.get("reviewer_profile_id")),
                review_text=_clean_str(entry.get("review_text") or entry.get("text")),
                star_rating=_clean_float(entry.get("star_rating") if "star_rating" in entry else entry.get("rating")),
                published_at=_parse_iso_datetime(entry.get("published_at")),
                relative_time=_clean_str(entry.get("relative_time")),
                review_language=_clean_str(entry.get("review_language") or entry.get("language")),
                reviewer_photos=photos,
                likes_count=_clean_int(entry.get("likes_count")),
                owner_response=_clean_str(entry.get("owner_response")),
                owner_response_date=_parse_iso_datetime(entry.get("owner_response_date")),
                review_url=_clean_str(entry.get("review_url")),
            )
        )

    return ReviewsPageResult(
        place_id=place_id,
        page_number=page_number,
        reviews=parsed_reviews,
        next_page_token=_clean_str(payload.get("next_page_token")),
        total_available_reviews=_clean_int(payload.get("total_available_reviews")),
        raw_payload=payload,
    )

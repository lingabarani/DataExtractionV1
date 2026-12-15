"""Google Maps tbm=map search RPC request builder and XSSI/array response parser.

Ported strictly from the verified subset of the prior ``gmaps-scraper`` project
(``search.py``) with anti-bot evasion removed so CAPTCHA/block signals halt cleanly.
"""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

from packages.agents.stage_1_discovery.base_connector import (
    DiscoverySearchQuery,
    validate_public_https_url,
)
from packages.core.exceptions import BlockedAccessError, ConnectorError

GOOGLE_MAPS_SEARCH_RPC_URL = "https://www.google.com/search"
GOOGLE_MAPS_RPC_PARSER_VERSION = "gmaps_search_rpc_v1"

BLOCK_SIGNALS: tuple[str, ...] = (
    "sorry/index",
    "/sorry/",
    "recaptcha",
    "unusual traffic",
    "detected unusual",
    "accounts.google.com",
)

_XSSI_PREFIXES: tuple[str, ...] = (")]}'\n", ")]}'")
_APP_STATE_RE = re.compile(r"window\.APP_INITIALIZATION_STATE\s*=\s*")


class GoogleMapsParseError(ConnectorError):
    """Raised when a Google Maps RPC response payload is malformed or unparseable."""


def detect_block_signal(raw_text: str, *, final_url: str | None = None) -> str | None:
    """Detect CAPTCHA / soft-block markers cleanly; never attempts bypass."""
    haystack_url = (final_url or "").lower()
    haystack_body = raw_text[:4096].lower()
    for signal in BLOCK_SIGNALS:
        if signal in haystack_url or signal in haystack_body:
            return signal
    return None


def strip_google_xssi_prefix(raw_text: str) -> str:
    """Strip Google's XSSI protection prefix (e.g. ``)]}'``) before JSON parsing."""
    text = raw_text.lstrip()
    for prefix in _XSSI_PREFIXES:
        if text.startswith(prefix):
            return text[len(prefix) :].lstrip()
    return text


def build_search_pb(
    lat: float,
    lng: float,
    span_meters: int = 1000,
    num_results: int = 20,
    offset: int = 0,
) -> str:
    """Construct Google Maps search ``pb`` parameter for a geographic tile query."""
    pb = (
        f"!4m8!1m3!1d{int(span_meters)}!2d{float(lng)}!3d{float(lat)}"
        f"!3m2!1i1024!2i768!4f13.1!7i{int(num_results)}"
    )
    if offset > 0:
        pb += f"!8i{int(offset)}"
    pb += "!10b1"
    return pb


def build_search_rpc_params(
    *,
    query_text: str,
    lat: float,
    lng: float,
    span_meters: int = 1000,
    num_results: int = 20,
    offset: int = 0,
    hl: str = "en",
    gl: str = "us",
) -> dict[str, str]:
    """Build sanitized URL query parameters for Google Maps ``tbm=map`` search."""
    return {
        "tbm": "map",
        "authuser": "0",
        "hl": hl.strip().lower() or "en",
        "gl": gl.strip().lower() or "us",
        "q": query_text.strip(),
        "pb": build_search_pb(
            lat=lat,
            lng=lng,
            span_meters=span_meters,
            num_results=num_results,
            offset=offset,
        ),
    }


def build_search_rpc_url(**kwargs: Any) -> str:
    """Build full validated HTTPS URL for a Google Maps ``tbm=map`` request."""
    base = validate_public_https_url(GOOGLE_MAPS_SEARCH_RPC_URL)
    params = build_search_rpc_params(**kwargs)
    return f"{base}?{urlencode(params)}"


def parse_rpc_offset_cursor(cursor_token: str | None) -> int:
    """Decode ``rpc_offset:<n>`` cursor token into a non-negative integer offset."""
    if not cursor_token:
        return 0
    if cursor_token.startswith("rpc_offset:"):
        try:
            return max(0, int(cursor_token.split(":", 1)[1]))
        except ValueError:
            return 0
    return 0


def _extract_app_initialization_data(html: str) -> Any | None:
    """Extract embedded RPC array from ``window.APP_INITIALIZATION_STATE`` HTML if present."""
    match = _APP_STATE_RE.search(html)
    if not match:
        return None
    try:
        state, _ = json.JSONDecoder().raw_decode(html, match.end())
    except ValueError:
        return None
    if (
        isinstance(state, list)
        and len(state) > 3
        and isinstance(state[3], list)
        and len(state[3]) > 1
        and isinstance(state[3][1], str)
    ):
        clean = strip_google_xssi_prefix(state[3][1])
        try:
            return json.loads(clean)
        except ValueError:
            return None
    return None


def _unwrap_google_redirect_url(raw_url: str | None) -> str | None:
    """Clean Google ``/url?q=...`` redirect wrappers into the actual target URL."""
    if not raw_url:
        return None
    cleaned = raw_url.strip()
    if cleaned.startswith("/url?") or cleaned.startswith("https://www.google.com/url?") or cleaned.startswith("http://www.google.com/url?"):
        qs = parse_qs(urlparse(cleaned).query)
        candidates = qs.get("q") or qs.get("url") or []
        target = candidates[0] if candidates else None
        if target and target.strip():
            return target.strip()
    return cleaned


def _parse_single_rpc_entry(
    entry: Any,
    *,
    index: int,
    query: DiscoverySearchQuery,
) -> dict[str, Any]:
    """Parse one verified nested entry from ``data[0][1][1:]`` without fabricating fields."""
    if not isinstance(entry, list) or len(entry) <= 14:
        raise GoogleMapsParseError(
            f"Malformed RPC place entry at index {index}: missing entry[14] container",
            source_name="google_maps_places",
            retryable=False,
        )
    p = entry[14]
    if not isinstance(p, list) or len(p) <= 11:
        raise GoogleMapsParseError(
            f"Malformed RPC place tuple at index {index}: entry[14] length <= 11",
            source_name="google_maps_places",
            retryable=False,
        )

    raw_name = p[11]
    name = str(raw_name).strip() if raw_name is not None else ""
    if not name:
        raise GoogleMapsParseError(
            f"Missing required business name at RPC index {index}",
            source_name="google_maps_places",
            retryable=False,
        )

    ftid = str(p[10]).strip() if len(p) > 10 and p[10] is not None else ""
    cid: str | None = None
    if ftid and ":" in ftid:
        hex_cid = ftid.split(":", 1)[1]
        try:
            cid = str(int(hex_cid, 16))
        except ValueError:
            cid = None

    raw_place_id = str(p[78]).strip() if len(p) > 78 and p[78] is not None else ""
    place_id = raw_place_id or ftid or (f"cid:{cid}" if cid else "")
    if not place_id:
        raise GoogleMapsParseError(
            f"Missing required identifier (place_id/ftid/cid) at RPC index {index}",
            source_name="google_maps_places",
            retryable=False,
        )

    raw_address = str(p[18]).strip() if len(p) > 18 and p[18] is not None else None
    street_address = str(p[39]).strip() if len(p) > 39 and p[39] is not None else None
    address: str | None
    if street_address:
        address = street_address
    elif raw_address and raw_address.startswith(f"{name}, "):
        address = raw_address[len(name) + 2 :].strip() or None
    else:
        address = raw_address

    lat: float | None = None
    lng: float | None = None
    if len(p) > 9 and isinstance(p[9], list) and len(p[9]) > 3:
        lat = float(p[9][2]) if p[9][2] is not None else None
        lng = float(p[9][3]) if p[9][3] is not None else None

    raw_website = (
        str(p[7][0]).strip()
        if len(p) > 7 and isinstance(p[7], list) and len(p[7]) > 0 and p[7][0] is not None
        else None
    )
    website = _unwrap_google_redirect_url(raw_website)

    phone: str | None = None
    phone_e164: str | None = None
    if (
        len(p) > 178
        and isinstance(p[178], list)
        and len(p[178]) > 0
        and isinstance(p[178][0], list)
    ):
        if len(p[178][0]) > 0 and p[178][0][0] is not None:
            phone = str(p[178][0][0]).strip() or None
        if len(p[178][0]) > 3 and p[178][0][3] is not None:
            phone_e164 = str(p[178][0][3]).strip() or None

    additional_categories: list[str] = []
    primary_category: str | None = None
    if len(p) > 13 and isinstance(p[13], list):
        additional_categories = [str(c).strip() for c in p[13] if c is not None and str(c).strip()]
        if additional_categories:
            primary_category = additional_categories[0]

    rating: float | None = None
    review_count: int | None = None
    if len(p) > 4 and isinstance(p[4], list):
        if len(p[4]) > 7 and p[4][7] is not None:
            rating = float(p[4][7])
        if len(p[4]) > 8 and p[4][8] is not None:
            review_count = int(p[4][8])

    listing_url = f"https://www.google.com/maps?cid={cid}" if cid else None
    meta: dict[str, Any] = {"parser_version": GOOGLE_MAPS_RPC_PARSER_VERSION}
    if query.area.tile_id:
        meta["tile_id"] = query.area.tile_id
    if raw_address:
        meta["raw_address"] = raw_address

    return {
        "place_id": place_id,
        "cid": cid,
        "ftid": ftid or None,
        "business_name": name,
        "category": primary_category,
        "primary_category": primary_category,
        "additional_categories": additional_categories,
        "address": address,
        "country": query.area.country_code,
        "state": query.area.state_code,
        "city": query.area.city,
        "postal_code": None,
        "latitude": lat,
        "longitude": lng,
        "phone": phone,
        "international_phone": phone_e164,
        "website": website,
        "listing_url": listing_url,
        "rating": rating,
        "review_count": review_count,
        "business_status": None,
        "description": None,
        "opening_hours": None,
        "price_info": None,
        "services": [],
        "attributes": {},
        "metadata": meta,
        "_raw_place": {"rpc_entry": entry},
    }


def parse_search_rpc_response(
    raw_text: str,
    query: DiscoverySearchQuery,
    *,
    offset: int = 0,
    page_size: int = 20,
    result_threshold: int = 20,
) -> tuple[list[dict[str, Any]], str | None, dict[str, Any]]:
    """Parse ``tbm=map`` XSSI/RPC response strictly; separates valid empty vs parse/block errors."""
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise GoogleMapsParseError(
            "Empty response body received from Google Maps search RPC",
            source_name="google_maps_places",
            retryable=True,
        )

    block_sig = detect_block_signal(raw_text)
    if block_sig is not None:
        raise BlockedAccessError(
            f"Google Maps access restricted (matched block signal {block_sig!r}); stopping cleanly.",
            source_name="google_maps_places",
            details={"block_signal": block_sig},
        )

    clean = strip_google_xssi_prefix(raw_text)
    data: Any = None
    try:
        data = json.loads(clean)
    except ValueError:
        data = _extract_app_initialization_data(raw_text)

    if not isinstance(data, list) or len(data) == 0 or not isinstance(data[0], list):
        raise GoogleMapsParseError(
            "Malformed Google Maps search RPC payload: expected root array container",
            source_name="google_maps_places",
            retryable=False,
        )

    results_container = data[0][1] if len(data[0]) > 1 else None
    if results_container is None:
        return [], None, {
            "parser_version": GOOGLE_MAPS_RPC_PARSER_VERSION,
            "zero_results": True,
            "raw_count": 0,
            "hit_result_threshold": False,
            "has_more": False,
            "pagination_status": "confirmed_end",
        }

    if not isinstance(results_container, list):
        raise GoogleMapsParseError(
            "Malformed Google Maps search RPC payload: data[0][1] is not a list",
            source_name="google_maps_places",
            retryable=False,
        )

    # Item 0 is query metadata; items 1..N are place entries (or trailing null-slot footers)
    raw_entries = results_container[1:] if len(results_container) > 1 else []
    parsed_items: list[dict[str, Any]] = []
    for idx, entry in enumerate(raw_entries):
        if isinstance(entry, list) and (len(entry) <= 14 or entry[14] is None):
            continue
        parsed_items.append(_parse_single_rpc_entry(entry, index=idx, query=query))

    threshold = max(1, min(page_size, result_threshold))
    has_more = len(parsed_items) >= page_size and len(parsed_items) > 0
    next_cursor = f"rpc_offset:{offset + len(parsed_items)}" if has_more else None
    if len(parsed_items) == 0:
        pagination_status = "confirmed_end"
    elif has_more:
        pagination_status = "has_more"
    else:
        pagination_status = "uncertain_boundary"
    resp_meta = {
        "parser_version": GOOGLE_MAPS_RPC_PARSER_VERSION,
        "zero_results": len(parsed_items) == 0,
        "raw_count": len(parsed_items),
        "hit_result_threshold": len(parsed_items) >= threshold,
        "has_more": has_more,
        "pagination_status": pagination_status,
    }
    return parsed_items, next_cursor, resp_meta

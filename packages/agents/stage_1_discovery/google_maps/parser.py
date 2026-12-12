"""Google Maps Search RPC response parser & identifier extraction with strict error separation."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, urlparse

from packages.agents.stage_1_discovery.google_maps.deep_parser import (
    GOOGLE_MAPS_DETAIL_PARSER_VERSION,
    GOOGLE_MAPS_REVIEWS_PARSER_VERSION,
    parse_business_detail_payload,
    parse_reviews_page_payload,
)
from packages.agents.stage_1_discovery.google_maps.search_rpc import (
    BLOCK_SIGNALS,
    GOOGLE_MAPS_RPC_PARSER_VERSION,
    GOOGLE_MAPS_SEARCH_RPC_URL,
    GoogleMapsParseError,
    build_search_pb,
    build_search_rpc_params,
    build_search_rpc_url,
    detect_block_signal,
    parse_rpc_offset_cursor,
    parse_search_rpc_response,
    strip_google_xssi_prefix,
)

_CID_RE = re.compile(r"(?:cid=|0x[0-9a-fA-F]+:)(0x[0-9a-fA-F]+|\d+)")
_FTID_RE = re.compile(r"(0x[0-9a-fA-F]+:0x[0-9a-fA-F]+)")


def extract_cid_and_ftid(
    place: dict[str, Any],
    listing_url: str | None,
) -> tuple[str | None, str | None]:
    """Extract CID / FTID identifiers from extracted fields or Google Maps URLs if present."""
    cid = str(place["cid"]).strip() if place.get("cid") else None
    ftid = str(place["ftid"]).strip() if place.get("ftid") else None

    if listing_url:
        parsed = urlparse(listing_url)
        qs = parse_qs(parsed.query)
        if not cid and qs.get("cid"):
            cid = qs["cid"][0].strip() or None
        if not ftid and qs.get("ftid"):
            ftid = qs["ftid"][0].strip() or None
        if not ftid:
            ft_match = _FTID_RE.search(listing_url)
            if ft_match:
                ftid = ft_match.group(1)
        if not cid:
            cid_match = _CID_RE.search(listing_url)
            if cid_match:
                cid = cid_match.group(1)

    return cid, ftid


__all__ = [
    "BLOCK_SIGNALS",
    "GOOGLE_MAPS_DETAIL_PARSER_VERSION",
    "GOOGLE_MAPS_REVIEWS_PARSER_VERSION",
    "GOOGLE_MAPS_RPC_PARSER_VERSION",
    "GOOGLE_MAPS_SEARCH_RPC_URL",
    "GoogleMapsParseError",
    "build_search_pb",
    "build_search_rpc_params",
    "build_search_rpc_url",
    "detect_block_signal",
    "extract_cid_and_ftid",
    "parse_business_detail_payload",
    "parse_reviews_page_payload",
    "parse_rpc_offset_cursor",
    "parse_search_rpc_response",
    "strip_google_xssi_prefix",
]

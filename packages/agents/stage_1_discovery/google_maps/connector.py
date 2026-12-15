"""Source A – Policy-compliant Google Maps Stage 1 connector (fixture & search_rpc)."""

from __future__ import annotations

import asyncio
import math
from datetime import datetime, timezone
from typing import Any

import httpx

from packages.agents.stage_1_discovery.base_connector import (
    AsyncRateLimiter,
    BaseDiscoveryConnector,
    CollectionMode,
    ConnectorMetadata,
    DiscoveryPageResult,
    DiscoverySearchQuery,
    RawListingRecord,
    SourceChannel,
    validate_public_https_url,
)
from packages.agents.stage_1_discovery.google_maps.deep_models import (
    BusinessDetailExtraction,
    ReviewsPageResult,
)
from packages.agents.stage_1_discovery.google_maps.deep_parser import (
    parse_business_detail_payload,
    parse_reviews_page_payload,
)
from packages.agents.stage_1_discovery.google_maps.fixtures import (
    GOOGLE_MAPS_DETAIL_FIXTURES,
    GOOGLE_MAPS_FIXTURE_RECORDS,
    GOOGLE_MAPS_REVIEW_PAGE_FIXTURES,
)
from packages.agents.stage_1_discovery.google_maps.parser import (
    GOOGLE_MAPS_SEARCH_RPC_URL,
    GoogleMapsParseError,
    build_search_rpc_params,
    detect_block_signal,
    extract_cid_and_ftid,
    parse_rpc_offset_cursor,
    parse_search_rpc_response,
)
from packages.agents.stage_1_discovery.google_maps.playwright_client import (
    GoogleMapsPlaywrightClient,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import (
    BlockedAccessError,
    ConnectorError,
    RateLimitError,
    SourcePolicyError,
)
from packages.core.logging import get_logger, redact_text

_logger = get_logger("packages.agents.stage_1_discovery.google_maps")

GOOGLE_MAPS_SOURCE_KEY = "google_maps_places"

GOOGLE_MAPS_METADATA = ConnectorMetadata(
    source_key=GOOGLE_MAPS_SOURCE_KEY,
    display_name="Google Maps Public Search (tbm=map RPC)",
    channel=SourceChannel.GOOGLE_MAPS.value,
    connector_class="packages.agents.stage_1_discovery.google_maps.connector.GoogleMapsConnector",
    country_scope=("US", "MX"),
    base_url=GOOGLE_MAPS_SEARCH_RPC_URL,
    auth_mode="none",
    rate_limit_rps=2.0,
    license_name="Google Maps Public Search (Policy-Gated)",
    attribution_text="Collected via Stage 1 search_rpc adapter (no Places API key/billing)",
    config_json={
        "supports_modes": ["fixture", "search_rpc"],
        "protocol": "tbm_map_rpc",
    },
)

_DEFAULT_HEADERS: dict[str, str] = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.google.com/maps/",
    "User-Agent": "DataExtractionB2B-Stage1/1.0 (+policy-compliant-client)",
}


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius_earth_km = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (
        math.sin(d_lat / 2) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2
    )
    return 2.0 * radius_earth_km * math.asin(min(1.0, math.sqrt(a)))


def _parse_offset_cursor(cursor_token: str | None) -> int:
    if not cursor_token:
        return 0
    if cursor_token.startswith("offset:"):
        try:
            return max(0, int(cursor_token.split(":", 1)[1]))
        except ValueError:
            return 0
    return 0


class GoogleMapsConnector(BaseDiscoveryConnector):
    """Independent Google Maps Stage 1 connector (``fixture`` and ``search_rpc``)."""

    def __init__(
        self,
        *,
        fixture_records: tuple[dict[str, Any], ...] = GOOGLE_MAPS_FIXTURE_RECORDS,
        detail_fixtures: dict[str, dict[str, Any]] = GOOGLE_MAPS_DETAIL_FIXTURES,
        review_fixtures: dict[str, list[dict[str, Any]]] = GOOGLE_MAPS_REVIEW_PAGE_FIXTURES,
        http_transport: httpx.AsyncBaseTransport | None = None,
        playwright_client: GoogleMapsPlaywrightClient | None = None,
    ) -> None:
        super().__init__(GOOGLE_MAPS_METADATA)
        self._fixture_records = fixture_records
        self._detail_fixtures = detail_fixtures
        self._review_fixtures = review_fixtures
        self._http_transport = http_transport
        self._playwright_client = playwright_client
        self._configured_rps: float = GOOGLE_MAPS_METADATA.rate_limit_rps
        self._playwright_sem: asyncio.Semaphore | None = None
        self._playwright_sem_limit: int | None = None

    async def validate_access(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> None:
        if query.mode == CollectionMode.FIXTURE:
            return

        if query.mode == CollectionMode.LIVE_API:
            raise SourcePolicyError(
                "Official Google Places API mode (LIVE_API) is removed; use "
                "CollectionMode.SEARCH_RPC or CollectionMode.FIXTURE.",
                source_name=self.metadata.source_key,
            )

        if query.mode != CollectionMode.SEARCH_RPC:
            raise SourcePolicyError(
                f"Unsupported Google Maps collection mode: {query.mode!r}",
                source_name=self.metadata.source_key,
            )

        if settings.google_maps_collection_mode != "search_rpc":
            raise SourcePolicyError(
                "Live search_rpc collection requires GOOGLE_MAPS_COLLECTION_MODE=search_rpc; "
                "anti-bot bypass or CAPTCHA evasion is prohibited.",
                source_name=self.metadata.source_key,
            )

    async def fetch_page(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> DiscoveryPageResult:
        await self.validate_access(query, settings=settings)

        target_rps = max(0.1, float(settings.google_maps_rate_limit_rps))
        if abs(target_rps - self._configured_rps) > 1e-6:
            self._rate_limiter = AsyncRateLimiter(target_rps)
            self._configured_rps = target_rps
        await self.throttle()

        if query.mode == CollectionMode.FIXTURE:
            return self._fetch_fixture_page(query)
        return await self._fetch_search_rpc_page(query, settings=settings)

    def _matches_query(self, raw: dict[str, Any], query: DiscoverySearchQuery) -> bool:
        area = query.area
        if area.country_code and str(raw.get("country", "")).upper() != area.country_code.upper():
            return False
        if area.state_code and str(raw.get("state", "")).upper() != area.state_code.upper():
            return False
        if area.city and str(raw.get("city", "")).lower() != area.city.lower():
            return False

        strict_cat = bool(query.extra_params.get("strict_category", True))
        if strict_cat and query.category:
            raw_cats = {
                str(raw.get("category", "")).lower(),
                str(raw.get("category_id", "")).lower(),
                str(raw.get("subcategory_id", "")).lower(),
                *(str(c).lower() for c in raw.get("additional_categories", []) or []),
            }
            if query.category.lower() not in raw_cats:
                return False

        if query.keyword:
            kw = query.keyword.lower()
            haystack = " ".join(
                str(raw.get(field, ""))
                for field in (
                    "business_name",
                    "category",
                    "subcategory_name",
                    "address",
                    "city",
                    "description",
                )
            ).lower()
            if kw not in haystack:
                tokens = [
                    t
                    for t in kw.split()
                    if len(t) > 2 and t not in {"in", "the", "near", "usa", "mexico", "en"}
                ]
                if not tokens or not any(tok in haystack for tok in tokens):
                    return False

        if area.latitude is not None and area.longitude is not None and area.radius_km is not None:
            r_lat = raw.get("latitude")
            r_lon = raw.get("longitude")
            if r_lat is None or r_lon is None:
                return False
            if _haversine_km(area.latitude, area.longitude, float(r_lat), float(r_lon)) > area.radius_km:
                return False
        if query.since_timestamp is not None and raw.get("updated_at"):
            rec_ts = datetime.fromisoformat(str(raw["updated_at"]))
            since = (
                query.since_timestamp
                if query.since_timestamp.tzinfo is not None
                else query.since_timestamp.replace(tzinfo=timezone.utc)
            )
            if rec_ts < since:
                return False
        return True

    def _fetch_fixture_page(self, query: DiscoverySearchQuery) -> DiscoveryPageResult:
        filtered = [r for r in self._fixture_records if self._matches_query(r, query)]

        deduped: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        intra_duplicates = 0
        for row in filtered:
            pid = str(row["place_id"])
            if pid in seen_ids:
                intra_duplicates += 1
                continue
            seen_ids.add(pid)
            deduped.append(row)

        offset = _parse_offset_cursor(query.cursor_token)
        page_size = max(1, query.page_size)
        page_slice = deduped[offset : offset + page_size]
        next_offset = offset + len(page_slice)
        has_more = next_offset < len(deduped)
        next_cursor = f"offset:{next_offset}" if has_more else None
        page_number = (offset // page_size) + 1

        records = [self._to_listing_record(item) for item in page_slice]
        return DiscoveryPageResult(
            records=records,
            raw_response_payload={
                "provider": "google_maps_fixture",
                "total_matched": len(deduped),
                "intra_source_duplicates_removed": intra_duplicates,
                "offset": offset,
                "places": page_slice,
            },
            page_number=page_number,
            next_cursor=next_cursor,
            has_more=has_more,
            metadata={
                "mode": CollectionMode.FIXTURE.value,
                "tile_id": query.area.tile_id,
                "zero_results": len(records) == 0,
                "hit_result_threshold": len(records) >= page_size and len(records) > 0,
            },
        )

    async def _fetch_search_rpc_page(
        self,
        query: DiscoverySearchQuery,
        *,
        settings: PlatformSettings,
    ) -> DiscoveryPageResult:
        url = validate_public_https_url(GOOGLE_MAPS_SEARCH_RPC_URL)
        text_parts = [
            p
            for p in (
                query.keyword.strip(),
                query.category,
                query.area.city,
                query.area.state_code,
                query.area.country_code,
            )
            if p
        ]
        search_text = str(query.extra_params.get("formatted_text_query") or "").strip()
        if not search_text:
            search_text = " ".join(text_parts) or f"businesses in {query.area.country_code}"

        cc = (query.area.country_code or settings.google_maps_search_gl).strip().lower()
        default_hl = "es" if cc == "mx" else settings.google_maps_search_hl
        hl = str(query.extra_params.get("language_code") or default_hl).strip().lower()
        if hl not in {"en", "es"}:
            hl = "en"
        gl = cc if len(cc) == 2 else settings.google_maps_search_gl

        offset = parse_rpc_offset_cursor(query.cursor_token)
        lat = float(query.area.latitude) if query.area.latitude is not None else 39.8283
        lng = float(query.area.longitude) if query.area.longitude is not None else -98.5795
        radius_km = float(query.area.radius_km) if query.area.radius_km is not None else 5.0
        span_meters = max(500, min(50000, int(radius_km * 1000.0)))
        page_size = min(20, max(1, query.page_size))

        params = build_search_rpc_params(
            query_text=search_text,
            lat=lat,
            lng=lng,
            span_meters=span_meters,
            num_results=page_size,
            offset=offset,
            hl=hl,
            gl=gl,
        )

        timeout_s = max(1.0, float(settings.google_maps_request_timeout_seconds))
        headers = {
            **_DEFAULT_HEADERS,
            "Accept-Language": "es-MX,es;q=0.9,en;q=0.8" if hl == "es" else "en-US,en;q=0.9",
        }

        try:
            async with httpx.AsyncClient(
                timeout=timeout_s,
                transport=self._http_transport,
                follow_redirects=False,
            ) as client:
                resp = await client.get(url, params=params, headers=headers)
        except httpx.TimeoutException as exc:
            raise ConnectorError(
                f"Google Maps search_rpc timeout: {exc}",
                source_name=self.metadata.source_key,
                retryable=True,
            ) from exc
        except httpx.RequestError as exc:
            raise ConnectorError(
                f"Google Maps search_rpc network error: {redact_text(str(exc))}",
                source_name=self.metadata.source_key,
                retryable=True,
            ) from exc

        if resp.status_code in (301, 302, 303, 307, 308):
            loc = resp.headers.get("location", "")
            sig = detect_block_signal(resp.text, final_url=loc)
            raise BlockedAccessError(
                f"Google Maps search_rpc redirected (HTTP {resp.status_code}) to access-restricted destination",
                source_name=self.metadata.source_key,
                status_code=resp.status_code,
                details={"location_signal": sig or "redirect"},
            )
        if resp.status_code == 429:
            raise RateLimitError(
                "Google Maps search_rpc rate limit exceeded (HTTP 429)",
                source_name=self.metadata.source_key,
                status_code=429,
            )
        if resp.status_code in (401, 403):
            raise BlockedAccessError(
                f"Google Maps search_rpc denied access (HTTP {resp.status_code})",
                source_name=self.metadata.source_key,
                status_code=resp.status_code,
            )
        if resp.status_code >= 400:
            raise ConnectorError(
                f"Google Maps search_rpc error HTTP {resp.status_code}: {redact_text(resp.text[:300])}",
                source_name=self.metadata.source_key,
                status_code=resp.status_code,
                retryable=resp.status_code >= 500 or resp.status_code == 400,
            )

        parsed_items, next_cursor, resp_meta = parse_search_rpc_response(
            resp.text,
            query=query,
            offset=offset,
            page_size=page_size,
            result_threshold=settings.google_maps_result_threshold,
        )
        records: list[RawListingRecord] = []
        for item in parsed_items:
            raw_place = item.pop("_raw_place", item)
            records.append(self._to_listing_record(item, raw_override=raw_place))

        _logger.info(
            "Fetched Google Maps search_rpc page",
            extra={
                "metadata": {
                    "count": len(records),
                    "has_more": bool(next_cursor),
                    "zero_results": resp_meta["zero_results"],
                    "parser_version": resp_meta["parser_version"],
                }
            },
        )
        return DiscoveryPageResult(
            records=records,
            raw_response_payload={
                "provider": "google_maps_search_rpc",
                "request_url": str(resp.url),
                "status_code": resp.status_code,
                "parser_version": resp_meta["parser_version"],
                "raw_rpc_text": resp.text,
            },
            page_number=int(query.extra_params.get("page_number", (offset // page_size) + 1)),
            next_cursor=next_cursor,
            has_more=bool(next_cursor),
            metadata={
                "mode": CollectionMode.SEARCH_RPC.value,
                "tile_id": query.area.tile_id,
                **resp_meta,
            },
        )

    def _to_listing_record(
        self,
        item: dict[str, Any],
        *,
        raw_override: dict[str, Any] | None = None,
    ) -> RawListingRecord:
        cid, ftid = extract_cid_and_ftid(item, item.get("listing_url"))
        extracted = {
            "business_name": item.get("business_name"),
            "category": item.get("primary_category") or item.get("category"),
            "primary_category": item.get("primary_category") or item.get("category"),
            "additional_categories": list(item.get("additional_categories") or []),
            "address": item.get("address"),
            "country": item.get("country"),
            "state": item.get("state"),
            "city": item.get("city"),
            "postal_code": item.get("postal_code"),
            "latitude": item.get("latitude"),
            "longitude": item.get("longitude"),
            "phone": item.get("phone"),
            "international_phone": item.get("international_phone"),
            "website": item.get("website"),
            "listing_url": item.get("listing_url"),
            "source_id": item.get("place_id"),
            "place_id": item.get("place_id"),
            "cid": cid,
            "ftid": ftid,
            "rating": item.get("rating"),
            "review_count": item.get("review_count"),
            "business_status": item.get("business_status"),
            "description": item.get("description"),
            "opening_hours": item.get("opening_hours"),
            "price_info": item.get("price_info"),
            "services": list(item.get("services") or []),
            "attributes": dict(item.get("attributes") or {}),
            "metadata": dict(item.get("metadata") or {}),
        }
        return RawListingRecord(
            external_record_id=str(item["place_id"]),
            source_key=self.metadata.source_key,
            source_channel=SourceChannel.GOOGLE_MAPS.value,
            country_code=item.get("country"),
            state_code=item.get("state"),
            raw_payload=dict(raw_override or item),
            extracted_fields=extracted,
        )

    async def fetch_raw_business_details(
        self,
        place_id: str,
        *,
        base_extracted: dict[str, Any] | None = None,
        listing_url: str | None = None,
        mode: CollectionMode = CollectionMode.FIXTURE,
        settings: PlatformSettings | None = None,
    ) -> tuple[dict[str, Any] | str, str, int]:
        """Fetch raw unparsed business detail response (HTTPX primary) BEFORE parsing."""
        if mode == CollectionMode.FIXTURE:
            fixture_payload = self._detail_fixtures.get(place_id)
            raw_payload: dict[str, Any] = (
                dict(fixture_payload)
                if fixture_payload is not None
                else dict(base_extracted or {"place_id": place_id})
            )
            return raw_payload, "fixture", 200

        if mode != CollectionMode.SEARCH_RPC:
            raise SourcePolicyError(
                f"Unsupported collection mode for business details: {mode!r}",
                source_name=self.metadata.source_key,
            )

        target_url = listing_url or f"https://www.google.com/maps/place/?q=place_id:{place_id}"
        validate_public_https_url(target_url)
        target_rps = max(
            0.1,
            float(settings.google_maps_rate_limit_rps)
            if settings
            else GOOGLE_MAPS_METADATA.rate_limit_rps,
        )
        if abs(target_rps - self._configured_rps) > 1e-6:
            self._rate_limiter = AsyncRateLimiter(target_rps)
            self._configured_rps = target_rps
        await self._rate_limiter.acquire()

        timeout_seconds = settings.google_maps_request_timeout_seconds if settings else 15.0
        headers = dict(_DEFAULT_HEADERS)
        if settings:
            headers["Accept-Language"] = f"{settings.google_maps_search_hl};q=0.9,en;q=0.8"

        try:
            async with httpx.AsyncClient(
                timeout=timeout_seconds,
                headers=headers,
                follow_redirects=False,
                transport=self._http_transport,
            ) as client:
                resp = await client.get(target_url)
        except httpx.TimeoutException as exc:
            raise ConnectorError(
                f"Google Maps detail timeout for {place_id}",
                source_name=self.metadata.source_key,
                retryable=True,
            ) from exc
        except httpx.HTTPError as exc:
            raise ConnectorError(
                f"Google Maps detail transport error: {redact_text(str(exc))}",
                source_name=self.metadata.source_key,
                retryable=True,
            ) from exc

        return resp.text, "httpx", resp.status_code

    async def fetch_playwright_fallback_details(
        self,
        place_id: str,
        *,
        base_extracted: dict[str, Any] | None = None,
        listing_url: str | None = None,
        settings: PlatformSettings | None = None,
    ) -> tuple[BusinessDetailExtraction, dict[str, Any], str]:
        """Use policy-compliant Playwright Chromium fallback for rendered public profiles."""
        max_pw = max(1, int(settings.google_maps_max_playwright_sessions)) if settings else 1
        if self._playwright_sem is None or self._playwright_sem_limit != max_pw:
            self._playwright_sem = asyncio.Semaphore(max_pw)
            self._playwright_sem_limit = max_pw
        client = self._playwright_client or GoogleMapsPlaywrightClient(
            rate_limit_rps=min(
                0.5,
                float(settings.google_maps_rate_limit_rps) if settings else 0.5,
            )
        )
        hl = settings.google_maps_search_hl if settings else "en"
        async with self._playwright_sem:
            rendered = await client.fetch_rendered_place(
                place_id=place_id,
                listing_url=listing_url,
                business_name=(base_extracted or {}).get("business_name"),
                address=(base_extracted or {}).get("address"),
                hl=hl,
            )
        raw_record = {
            "final_url": rendered.final_url,
            "raw_html": rendered.raw_html,
            "rendered_payload": rendered.structured_payload,
        }
        parsed = parse_business_detail_payload(
            rendered.structured_payload,
            place_id=place_id,
            base_extracted=base_extracted,
        )
        return parsed, raw_record, "playwright"

    async def fetch_business_details(
        self,
        place_id: str,
        *,
        base_extracted: dict[str, Any] | None = None,
        listing_url: str | None = None,
        mode: CollectionMode = CollectionMode.FIXTURE,
        settings: PlatformSettings | None = None,
        enable_playwright_fallback: bool = False,
    ) -> tuple[BusinessDetailExtraction, dict[str, Any] | str]:
        """Fetch and parse maximum available detail fields (with optional Playwright fallback)."""
        raw_payload, source_tag, status_code = await self.fetch_raw_business_details(
            place_id,
            base_extracted=base_extracted,
            listing_url=listing_url,
            mode=mode,
            settings=settings,
        )
        if source_tag != "fixture":
            if status_code == 429:
                raise RateLimitError(
                    "Google Maps detail request rate-limited (HTTP 429)",
                    source_name=self.metadata.source_key,
                    retry_after_seconds=60.0,
                )
            if status_code in (401, 403):
                raise BlockedAccessError(
                    f"Google Maps detail blocked (HTTP {status_code})",
                    source_name=self.metadata.source_key,
                    details={"status_code": status_code, "place_id": place_id},
                )
            if status_code >= 400:
                raise ConnectorError(
                    f"Google Maps detail error HTTP {status_code}",
                    source_name=self.metadata.source_key,
                    status_code=status_code,
                    retryable=status_code >= 500,
                )
            if isinstance(raw_payload, str):
                block_sig = detect_block_signal(raw_payload)
                if block_sig is not None:
                    raise BlockedAccessError(
                        f"Google Maps detail blocked ({block_sig!r})",
                        source_name=self.metadata.source_key,
                        details={"block_signal": block_sig, "place_id": place_id},
                    )
        try:
            parsed = parse_business_detail_payload(
                raw_payload, place_id=place_id, base_extracted=base_extracted
            )
            return parsed, raw_payload
        except GoogleMapsParseError:
            if (
                mode == CollectionMode.SEARCH_RPC
                and (enable_playwright_fallback or self._playwright_client is not None)
            ):
                parsed_pw, raw_pw, _tag = await self.fetch_playwright_fallback_details(
                    place_id,
                    base_extracted=base_extracted,
                    listing_url=listing_url,
                    settings=settings,
                )
                return parsed_pw, raw_pw
            raise

    async def fetch_raw_reviews_page(
        self,
        place_id: str,
        *,
        cursor_token: str | None = None,
        page_number: int = 1,
        reviews_url: str | None = None,
        mode: CollectionMode = CollectionMode.FIXTURE,
        settings: PlatformSettings | None = None,
    ) -> tuple[dict[str, Any] | str, str, int]:
        """Fetch raw unparsed customer reviews response BEFORE parsing."""
        if mode == CollectionMode.FIXTURE:
            pages = self._review_fixtures.get(place_id, [])
            selected_page: dict[str, Any] = {"reviews": [], "next_page_token": None}
            if cursor_token is not None:
                for idx, candidate in enumerate(pages):
                    if candidate.get("next_page_token") == cursor_token and idx + 1 < len(pages):
                        selected_page = pages[idx + 1]
                        break
            elif 0 <= page_number - 1 < len(pages):
                selected_page = pages[page_number - 1]
            return selected_page, "fixture", 200

        if mode != CollectionMode.SEARCH_RPC:
            raise SourcePolicyError(
                f"Unsupported collection mode for reviews: {mode!r}",
                source_name=self.metadata.source_key,
            )

        target_url = reviews_url or (
            f"https://www.google.com/maps/preview/review/listentitiesreviews?place_id={place_id}"
            + (f"&cursor={cursor_token}" if cursor_token else "")
        )
        validate_public_https_url(target_url)
        await self._rate_limiter.acquire()

        timeout_seconds = settings.google_maps_request_timeout_seconds if settings else 15.0
        headers = dict(_DEFAULT_HEADERS)
        try:
            async with httpx.AsyncClient(
                timeout=timeout_seconds,
                headers=headers,
                follow_redirects=False,
                transport=self._http_transport,
            ) as client:
                resp = await client.get(target_url)
        except httpx.TimeoutException as exc:
            raise ConnectorError(
                f"Google Maps reviews timeout for {place_id}",
                source_name=self.metadata.source_key,
                retryable=True,
            ) from exc
        except httpx.HTTPError as exc:
            raise ConnectorError(
                f"Google Maps reviews transport error: {redact_text(str(exc))}",
                source_name=self.metadata.source_key,
                retryable=True,
            ) from exc

        return resp.text, "httpx", resp.status_code

    async def fetch_reviews_page(
        self,
        place_id: str,
        *,
        cursor_token: str | None = None,
        page_number: int = 1,
        reviews_url: str | None = None,
        mode: CollectionMode = CollectionMode.FIXTURE,
        settings: PlatformSettings | None = None,
    ) -> tuple[ReviewsPageResult, dict[str, Any] | str]:
        """Fetch and parse one paginated batch of customer reviews."""
        raw_payload, source_tag, status_code = await self.fetch_raw_reviews_page(
            place_id,
            cursor_token=cursor_token,
            page_number=page_number,
            reviews_url=reviews_url,
            mode=mode,
            settings=settings,
        )
        if source_tag != "fixture":
            if status_code == 429:
                raise RateLimitError(
                    "Google Maps reviews rate-limited (HTTP 429)",
                    source_name=self.metadata.source_key,
                    retry_after_seconds=60.0,
                )
            if status_code in (401, 403):
                raise BlockedAccessError(
                    f"Google Maps reviews blocked (HTTP {status_code})",
                    source_name=self.metadata.source_key,
                    details={"status_code": status_code, "place_id": place_id},
                )
            if status_code >= 400:
                raise ConnectorError(
                    f"Google Maps reviews error HTTP {status_code}",
                    source_name=self.metadata.source_key,
                    status_code=status_code,
                    retryable=status_code >= 500,
                )

        parsed = parse_reviews_page_payload(
            raw_payload, place_id=place_id, page_number=page_number
        )
        return parsed, raw_payload


__all__ = [
    "GOOGLE_MAPS_METADATA",
    "GOOGLE_MAPS_SOURCE_KEY",
    "GoogleMapsConnector",
    "GoogleMapsParseError",
]

"""
OpenDirectories business REST API connector.
Source: configured via OPENDIRECTORIES_BASE_URL environment variable.
Coverage: 12M+ verified business records across 10 countries and 19 directories.
US Directories: us-healthcare, us-nonprofits, us-carriers, us-schools.
Provides: Legal Business Name, Phone, Website, Physical Address, City, State, Postcode,
          Google Rating, Google Review Count, Quality Score, Profile Completeness.
Requires an approved source policy and an externally configured credential.
"""

import os
import time
import requests
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
from ..models.company import USCanonicalCompany, USAddress, USPhoneItem
from ..models.source_record import SourceProvenanceRecord, RawSourcePayload

# Configured externally via OPENDIRECTORIES_BASE_URL (no hardcoded third-party tenant URL)
DEFAULT_BASE_URL_ENV = "OPENDIRECTORIES_BASE_URL"

PUBLIC_FIELDS = (
    "id,name,slug,description,phone,website,"
    "street_address,suburb,state,postcode,country,"
    "google_rating,google_review_count,is_active,quality_score,profile_completeness"
)

DIRECTORY_INDUSTRY_MAP = {
    "us-healthcare": ("Healthcare & Hospitals", "621111"),
    "us-nonprofits": ("Nonprofit Organizations", "813990"),
    "us-carriers": ("Logistics & Transport", "484121"),
    "us-schools": ("Educational Institutions", "611110"),
}


class OpenDirectoriesClient:
    """
    Fetches business & healthcare data from OpenDirectories 12M+ Supabase REST API.
    """

    SOURCE_KEY = "OPENDIRECTORIES"
    SOURCE_NAME = "OpenDirectories 12M+ Business Registry"

    def __init__(self, rate_limit_rps: float = 3.0):
        if rate_limit_rps <= 0:
            raise ValueError("rate_limit_rps must be positive")
        self.delay = 1.0 / rate_limit_rps
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Accept": "application/json",
                "Prefer": "count=exact",
            }
        )

    def _get(self, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute GET query against configured OpenDirectories REST API."""
        base_url = (os.getenv(DEFAULT_BASE_URL_ENV) or "").strip()
        if not base_url:
            raise RuntimeError("OPENDIRECTORIES_BASE_URL is not configured")
        key = os.getenv("OPENDIRECTORIES_API_KEY")
        if not key:
            raise RuntimeError("OpenDirectories credential is not configured")
        from packages.infrastructure.ssrf import is_safe_url
        safe, reason = is_safe_url(base_url, check_dns=True)
        if not safe:
            raise RuntimeError(f"SSRF blocked OpenDirectories base URL: {reason}")
        time.sleep(self.delay)
        response = self.session.get(
            base_url,
            params=params,
            headers={"apikey": key, "Authorization": f"Bearer {key}"},
            timeout=15,
            allow_redirects=False,
        )
        response.raise_for_status()
        items = response.json()
        if not isinstance(items, list):
            raise ValueError("OpenDirectories returned an unexpected response shape")
        return items

    def fetch_businesses(
        self,
        directory: str = "us-healthcare",
        state: Optional[str] = None,
        suburb: Optional[str] = None,
        query: Optional[str] = None,
        max_records: int = 200,
    ) -> List[RawSourcePayload]:
        """
        Fetches businesses from configured OpenDirectories REST endpoint with
        directory filtering and offset pagination.
        """
        items: List[Dict[str, Any]] = []
        offset = 0
        page_size = min(100, max(1, max_records))
        while len(items) < max_records:
            params: Dict[str, str] = {
                "select": PUBLIC_FIELDS,
                "limit": str(min(page_size, max_records - len(items))),
                "offset": str(offset),
                "order": "quality_score.desc.nullslast",
                "country": "eq.US",
            }
            if directory:
                params["directory"] = f"eq.{directory.strip()}"
            if state:
                params["state"] = f"eq.{state.upper()}"
            if suburb:
                params["suburb"] = f"ilike.%{suburb}%"
            if query:
                params["name"] = f"ilike.%{query}%"

            page = self._get(params)
            if not page:
                break
            items.extend(page)
            if len(page) < page_size:
                break
            offset += len(page)

        now = datetime.now(timezone.utc).isoformat()

        payloads = []
        for item in items[:max_records]:
            bid = str(item.get("id", "")).strip()
            payloads.append(
                RawSourcePayload(
                    source=self.SOURCE_KEY,
                    source_record_id=f"OD_{bid}",
                    source_url=item.get("website") or f"https://opendirectories.org/business/{bid}",
                    raw_data=item,
                    retrieved_at=now,
                )
            )

        return payloads

    def normalize(self, payload: RawSourcePayload) -> Optional[USCanonicalCompany]:
        """Normalize an OpenDirectories raw payload into USCanonicalCompany."""
        raw = payload.raw_data
        now = datetime.now(timezone.utc).isoformat()

        legal_name = (raw.get("name") or "").strip()
        if not legal_name:
            return None

        bid = str(raw.get("id", "")).strip()
        phone_raw = raw.get("phone", "") or ""
        website_raw = raw.get("website", "") or ""
        city = raw.get("suburb", "") or ""
        state_code = raw.get("state", "") or ""
        zip_code = str(raw.get("postcode", ""))[:5]
        street = raw.get("street_address", "") or ""

        address = USAddress(
            street=street or None,
            city=city or None,
            state=_state_code_to_name(state_code),
            state_code=state_code or None,
            zip_code=zip_code or "",
            country="United States",
        )

        website = _clean_url(website_raw)
        domain = _extract_domain(website)

        # Phones
        phones = []
        clean_ph = _clean_phone(phone_raw)
        if clean_ph:
            phones.append(USPhoneItem(value=clean_ph, source=self.SOURCE_KEY, type="OFFICE"))

        from ..pipeline.deduplication import generate_us_company_id

        company_id = generate_us_company_id(
            ein=None,
            legal_name=legal_name,
            state=state_code,
        )

        prov = SourceProvenanceRecord(
            source=self.SOURCE_KEY,
            source_record_id=f"OD_{bid}",
            source_url=payload.source_url,
            retrieved_at=now,
        )

        # Quality score & ratings
        q_score = int(raw.get("quality_score") or 65)

        company = USCanonicalCompany(
            company_id=company_id,
            legal_name=legal_name.upper(),
            trade_name=legal_name,
            normalized_name=_normalize_name(legal_name),
            entity_type="ORGANIZATION",
            industry="Healthcare & Commercial Services",
            naics_code="621111",
            website=website or None,
            domain=domain or None,
            phone=clean_ph,
            phones=phones,
            address=address,
            data_quality_score=q_score,
            source_records=[prov],
            source_count=1,
            last_verified_at=now,
        )

        return company

    def normalize_batch(self, payloads: List[RawSourcePayload]) -> List[USCanonicalCompany]:
        companies = []
        for p in payloads:
            try:
                c = self.normalize(p)
                if c and c.legal_name:
                    companies.append(c)
            except Exception:
                continue
        return companies


def _clean_phone(raw: str) -> Optional[str]:
    if not raw:
        return None
    digits = "".join(c for c in str(raw) if c.isdigit())
    if len(digits) == 10:
        return f"+1{digits}"
    if len(digits) == 11 and digits.startswith("1"):
        return f"+{digits}"
    return f"+1{digits}" if digits else None


def _clean_url(raw: str) -> str:
    if not raw:
        return ""
    raw = raw.strip()
    if raw and not raw.startswith("http"):
        raw = "https://" + raw
    return raw


def _extract_domain(url: str) -> str:
    if not url:
        return ""
    try:
        from urllib.parse import urlparse

        parsed = urlparse(url)
        domain = parsed.netloc or parsed.path
        return domain.replace("www.", "").lower().strip("/")
    except Exception:
        return ""


def _normalize_name(name: str) -> str:
    if not name:
        return ""
    suffixes = [" LLC", " INC", " CORP", " CO", " GROUP", " HOLDINGS"]
    n = name.upper().strip()
    for s in suffixes:
        if n.endswith(s):
            n = n[: -len(s)].strip()
    return n


def _state_code_to_name(code: str) -> str:
    STATE_MAP = {
        "AL": "Alabama",
        "AK": "Alaska",
        "AZ": "Arizona",
        "AR": "Arkansas",
        "CA": "California",
        "CO": "Colorado",
        "CT": "Connecticut",
        "DE": "Delaware",
        "FL": "Florida",
        "GA": "Georgia",
        "HI": "Hawaii",
        "ID": "Idaho",
        "IL": "Illinois",
        "IN": "Indiana",
        "IA": "Iowa",
        "KS": "Kansas",
        "KY": "Kentucky",
        "LA": "Louisiana",
        "ME": "Maine",
        "MD": "Maryland",
        "MA": "Massachusetts",
        "MI": "Michigan",
        "MN": "Minnesota",
        "MS": "Mississippi",
        "MO": "Missouri",
        "MT": "Montana",
        "NE": "Nebraska",
        "NV": "Nevada",
        "NH": "New Hampshire",
        "NJ": "New Jersey",
        "NM": "New Mexico",
        "NY": "New York",
        "NC": "North Carolina",
        "ND": "North Dakota",
        "OH": "Ohio",
        "OK": "Oklahoma",
        "OR": "Oregon",
        "PA": "Pennsylvania",
        "RI": "Rhode Island",
        "SC": "South Carolina",
        "SD": "South Dakota",
        "TN": "Tennessee",
        "TX": "Texas",
        "UT": "Utah",
        "VT": "Vermont",
        "VA": "Virginia",
        "WA": "Washington",
        "WV": "West Virginia",
        "WI": "Wisconsin",
        "WY": "Wyoming",
        "DC": "District of Columbia",
    }
    return STATE_MAP.get(code.upper(), code)


opendirectories_client = OpenDirectoriesClient()

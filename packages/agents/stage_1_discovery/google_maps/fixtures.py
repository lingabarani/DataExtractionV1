"""Controlled multi-page fixture dataset for authorized offline Google Maps Stage 1 tests."""

from __future__ import annotations

from typing import Any

GOOGLE_MAPS_FIXTURE_RECORDS: tuple[dict[str, Any], ...] = (
    {
        "place_id": "gmaps_us_tx_001",
        "business_name": "Lone Star Precision Manufacturing LLC",
        "category": "manufacturing",
        "address": "1420 Industrial Blvd, Austin, TX 78745, USA",
        "country": "US",
        "state": "TX",
        "city": "Austin",
        "postal_code": "78745",
        "latitude": 30.2241,
        "longitude": -97.7689,
        "phone": "+1-512-555-0141",
        "website": "https://lonestarprecision.example.com",
        "listing_url": "https://maps.google.com/?cid=100001",
        "rating": 4.7,
        "review_count": 64,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-01T10:00:00+00:00",
    },
    {
        "place_id": "gmaps_us_tx_002",
        "business_name": "Brazos Cloud Logistics Inc",
        "category": "logistics",
        "address": "890 Cargo Way, Houston, TX 77032, USA",
        "country": "US",
        "state": "TX",
        "city": "Houston",
        "postal_code": "77032",
        "latitude": 29.9844,
        "longitude": -95.3414,
        "phone": "+1-713-555-0192",
        "website": "https://brazoslogistics.example.com",
        "listing_url": "https://maps.google.com/?cid=100002",
        "rating": 4.5,
        "review_count": 38,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-03T12:30:00+00:00",
    },
    # Intentional intra-page duplicate of gmaps_us_tx_001 to verify source-specific dedupe
    {
        "place_id": "gmaps_us_tx_001",
        "business_name": "Lone Star Precision Manufacturing LLC",
        "category": "manufacturing",
        "address": "1420 Industrial Blvd, Austin, TX 78745, USA",
        "country": "US",
        "state": "TX",
        "city": "Austin",
        "postal_code": "78745",
        "latitude": 30.2241,
        "longitude": -97.7689,
        "phone": "+1-512-555-0141",
        "website": "https://lonestarprecision.example.com",
        "listing_url": "https://maps.google.com/?cid=100001",
        "rating": 4.7,
        "review_count": 64,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-01T10:00:00+00:00",
    },
    {
        "place_id": "gmaps_us_ca_003",
        "business_name": "Pacific Bay Enterprise Software",
        "category": "software",
        "address": "520 Market St, San Francisco, CA 94104, USA",
        "country": "US",
        "state": "CA",
        "city": "San Francisco",
        "postal_code": "94104",
        "latitude": 37.7897,
        "longitude": -122.4009,
        "phone": "+1-415-555-0118",
        "website": "https://pacificbaysoft.example.com",
        "listing_url": "https://maps.google.com/?cid=100003",
        "rating": 4.8,
        "review_count": 112,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-05T08:15:00+00:00",
    },
    {
        "place_id": "gmaps_us_ny_004",
        "business_name": "Hudson FinTech Advisory Partners",
        "category": "consulting",
        "address": "200 Liberty St, New York, NY 10281, USA",
        "country": "US",
        "state": "NY",
        "city": "New York",
        "postal_code": "10281",
        "latitude": 40.7124,
        "longitude": -74.0149,
        "phone": "+1-212-555-0166",
        "website": "https://hudsonfintech.example.com",
        "listing_url": "https://maps.google.com/?cid=100004",
        "rating": 4.6,
        "review_count": 51,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-06T16:45:00+00:00",
    },
    {
        "place_id": "gmaps_mx_cmx_005",
        "business_name": "Grupo Industrial Reforma SA de CV",
        "category": "manufacturing",
        "address": "Av. Paseo de la Reforma 296, Cuauhtemoc, 06600 Ciudad de Mexico, CDMX, Mexico",
        "country": "MX",
        "state": "CMX",
        "city": "Ciudad de Mexico",
        "postal_code": "06600",
        "latitude": 19.4243,
        "longitude": -99.1642,
        "phone": "+52-55-5550-0105",
        "website": "https://industrialreforma.example.mx",
        "listing_url": "https://maps.google.com/?cid=200005",
        "rating": 4.4,
        "review_count": 87,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-04T11:20:00+00:00",
    },
    {
        "place_id": "gmaps_mx_nle_006",
        "business_name": "Regio Automatizacion y Logistica SA de CV",
        "category": "logistics",
        "address": "Av. Constitucion 1020, Centro, 64000 Monterrey, NL, Mexico",
        "country": "MX",
        "state": "NLE",
        "city": "Monterrey",
        "postal_code": "64000",
        "latitude": 25.6694,
        "longitude": -100.3099,
        "phone": "+52-81-5550-0106",
        "website": "https://regioauto.example.mx",
        "listing_url": "https://maps.google.com/?cid=200006",
        "rating": 4.9,
        "review_count": 43,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-07T09:00:00+00:00",
    },
    {
        "place_id": "gmaps_mx_jal_007",
        "business_name": "Tapatio Software Empresarial SC",
        "category": "software",
        "address": "Av. Americas 1500, Providencia, 44630 Guadalajara, JAL, Mexico",
        "country": "MX",
        "state": "JAL",
        "city": "Guadalajara",
        "postal_code": "44630",
        "latitude": 20.6956,
        "longitude": -103.3792,
        "phone": "+52-33-5550-0107",
        "website": "https://tapatiosoft.example.mx",
        "listing_url": "https://maps.google.com/?cid=200007",
        "rating": 4.8,
        "review_count": 29,
        "business_status": "OPERATIONAL",
        "updated_at": "2026-12-08T14:10:00+00:00",
    },
)


def build_rpc_place_entry(
    *,
    name: str,
    ftid: str,
    place_id: str,
    street_address: str | None = None,
    raw_address: str | None = None,
    latitude: float | None = None,
    longitude: float | None = None,
    website: str | None = None,
    phone: str | None = None,
    phone_e164: str | None = None,
    categories: list[str] | None = None,
    rating: float | None = None,
    review_count: int | None = None,
) -> list[Any]:
    """Construct one verified ``entry[14]`` tuple matching the documented ``tbm=map`` RPC schema."""
    p: list[Any] = [None] * 180
    rating_arr: list[Any] = [None] * 9
    rating_arr[7] = rating
    rating_arr[8] = review_count
    p[4] = rating_arr
    p[7] = [website] if website is not None else None
    p[9] = [None, None, latitude, longitude] if (latitude is not None or longitude is not None) else None
    p[10] = ftid
    p[11] = name
    p[13] = list(categories or [])
    p[18] = raw_address
    p[39] = street_address
    p[78] = place_id
    if phone is not None or phone_e164 is not None:
        p[178] = [[phone, None, None, phone_e164]]

    entry: list[Any] = [None] * 15
    entry[14] = p
    return entry


def build_rpc_response_text(entries: list[list[Any]]) -> str:
    """Serialize saved RPC entries into an XSSI-prefixed ``tbm=map`` response body."""
    import json

    metadata_header = ["query-meta"]
    container = [metadata_header, *entries]
    payload = [[None, container]]
    return ")]}'\n" + json.dumps(payload)


GOOGLE_MAPS_RPC_SAMPLE_TEXT: str = build_rpc_response_text(
    [
        build_rpc_place_entry(
            name="Alabama Regional Medical Center",
            ftid="0x8889123456789abc:0x1b2c3d4e5f607182",
            place_id="ChIJAlaHosp001",
            street_address="1500 University Blvd, Birmingham, AL 35233",
            raw_address="Alabama Regional Medical Center, 1500 University Blvd, Birmingham, AL 35233",
            latitude=33.5042,
            longitude=-86.8031,
            website="https://alabamaregional.example.org",
            phone="(205) 555-0100",
            phone_e164="+12055550100",
            categories=["General Hospital", "Emergency Medical Clinic"],
            rating=4.6,
            review_count=318,
        )
    ]
)


GOOGLE_MAPS_DETAIL_FIXTURES: dict[str, dict[str, Any]] = {
    "ChIJAlaHosp001": {
        "place_id": "ChIJAlaHosp001",
        "cid": "1958009848636600706",
        "ftid": "0x8889123456789abc:0x1b2c3d4e5f607182",
        "business_name": "Alabama Regional Medical Center",
        "primary_category": "General Hospital",
        "additional_categories": ["Emergency Medical Clinic", "Diagnostic Imaging Center"],
        "description": "24-hour regional acute care hospital serving Birmingham and Central Alabama.",
        "business_type": "Hospital & Healthcare System",
        "business_status": "OPERATIONAL",
        "establishment_info": "Established 1978",
        "listing_url": "https://www.google.com/maps?cid=1958009848636600706",
        "address": "1500 University Blvd, Birmingham, AL 35233, USA",
        "street_address": "1500 University Blvd",
        "street_number": "1500",
        "street_name": "University Blvd",
        "city": "Birmingham",
        "county_district": "Jefferson County",
        "state": "AL",
        "postal_code": "35233",
        "country": "US",
        "latitude": 33.5042,
        "longitude": -86.8031,
        "location_map_url": "https://www.google.com/maps/search/?api=1&query=33.5042,-86.8031",
        "plus_code": "G53W+MP Birmingham, Alabama",
        "branch_info": "Main University Campus",
        "phone": "(205) 555-0100",
        "additional_phones": ["(205) 555-0199"],
        "international_phone": "+1 205-555-0100",
        "website": "https://alabamaregional.example.org",
        "appointment_url": "https://alabamaregional.example.org/appointments",
        "booking_url": "https://alabamaregional.example.org/patient-portal",
        "contact_url": "https://alabamaregional.example.org/contact",
        "emails": [],
        "timezone": "America/Chicago",
        "is_open_now": True,
        "temporarily_closed": False,
        "permanently_closed": False,
        "opening_hours": {
            "days": {
                "Monday": [{"opens": "00:00", "closes": "23:59"}],
                "Tuesday": [{"opens": "00:00", "closes": "23:59"}],
                "Wednesday": [{"opens": "00:00", "closes": "23:59"}],
                "Thursday": [{"opens": "00:00", "closes": "23:59"}],
                "Friday": [{"opens": "00:00", "closes": "23:59"}],
                "Saturday": [{"opens": "00:00", "closes": "23:59"}],
                "Sunday": [{"opens": "00:00", "closes": "23:59"}],
            }
        },
        "special_hours": [{"date": "2026-12-25", "hours": "Emergency Dept Open 24h"}],
        "holiday_hours": [{"holiday": "Thanksgiving", "status": "Open 24h Emergency"}],
        "price_info": None,
        "rating": 4.6,
        "review_count": 4,
        "rating_distribution": {"5": 2, "4": 1, "3": 1, "2": 0, "1": 0},
        "services": [
            {
                "service_name": "24/7 Level I Emergency Care",
                "service_description": "Full emergency trauma and cardiac response team.",
                "service_category": "Emergency Medicine",
                "booking_info": "Walk-in 24/7",
            },
            {
                "service_name": "Outpatient MRI & CT Diagnostics",
                "service_description": "High-resolution diagnostic radiology.",
                "service_category": "Radiology",
                "service_url": "https://alabamaregional.example.org/imaging",
            },
        ],
        "products": [
            {
                "product_name": "Executive Health Screening Package",
                "product_description": "Comprehensive annual metabolic and cardiac screening.",
                "product_category": "Preventive Care",
                "price_text": "$495",
                "currency": "USD",
                "is_menu_item": False,
            }
        ],
        "attributes": {
            "Accessibility": {
                "Wheelchair accessible entrance": True,
                "Wheelchair accessible parking lot": True,
                "Wheelchair accessible restroom": True,
            },
            "Payments": {"Insurance accepted": "Medicare, BlueCross BlueShield, Aetna"},
            "Facilities": {"Emergency room": True, "Pharmacy on-site": True},
        },
        "media": [
            {
                "photo_id": "ala_photo_ext_01",
                "photo_url": "https://cdn.alabamaregional.example.org/photos/exterior-main.jpg",
                "photo_category": "exterior",
                "description": "Main hospital emergency entrance",
            },
            {
                "photo_id": "ala_photo_int_01",
                "photo_url": "https://cdn.alabamaregional.example.org/photos/lobby.jpg",
                "photo_category": "interior",
                "description": "Patient welcome pavilion",
            },
            {
                "photo_id": "ala_photo_svc_01",
                "photo_url": "https://cdn.alabamaregional.example.org/photos/mri-suite.jpg",
                "photo_category": "service",
                "description": "3T MRI diagnostic suite",
            },
        ],
        "popular_times": {"peak_day": "Monday", "peak_hours": [9, 10, 11]},
        "live_busyness": {"status": "Less busy than usual", "occupancy_percent": 42},
        "questions_answers": [
            {
                "question": "Is valet parking available at the University Blvd entrance?",
                "answer": "Yes, valet parking is available 6:00 AM to 8:00 PM weekdays.",
                "answered_by": "Owner",
            }
        ],
        "highlights": ["24-hour emergency services", "Accredited stroke center"],
        "announcements": [{"title": "New Outpatient Wing Opened", "date": "2026-10-01"}],
        "related_businesses": [],
    },
    "gmaps_us_tx_001": {
        "place_id": "gmaps_us_tx_001",
        "cid": "100001",
        "business_name": "Lone Star Precision Manufacturing LLC",
        "primary_category": "Machine Shop",
        "additional_categories": ["CNC Machining Service", "Metal Fabricator"],
        "description": "ISO 9001 certified CNC precision machining and aerospace industrial components.",
        "business_type": "Industrial Manufacturer",
        "business_status": "OPERATIONAL",
        "listing_url": "https://maps.google.com/?cid=100001",
        "address": "1420 Industrial Blvd, Austin, TX 78745, USA",
        "street_address": "1420 Industrial Blvd",
        "street_number": "1420",
        "street_name": "Industrial Blvd",
        "city": "Austin",
        "county_district": "Travis County",
        "state": "TX",
        "postal_code": "78745",
        "country": "US",
        "latitude": 30.2241,
        "longitude": -97.7689,
        "plus_code": "66F4+JC Austin, Texas",
        "phone": "+1-512-555-0141",
        "additional_phones": ["+1-512-555-0149"],
        "international_phone": "+1 512-555-0141",
        "website": "https://lonestarprecision.example.com",
        "contact_url": "https://lonestarprecision.example.com/rfq",
        "timezone": "America/Chicago",
        "is_open_now": True,
        "opening_hours": {
            "days": {
                "Monday": [{"opens": "07:00", "closes": "12:00"}, {"opens": "13:00", "closes": "18:00"}],
                "Tuesday": [{"opens": "07:00", "closes": "18:00"}],
                "Wednesday": [{"opens": "07:00", "closes": "18:00"}],
                "Thursday": [{"opens": "07:00", "closes": "18:00"}],
                "Friday": [{"opens": "07:00", "closes": "16:30"}],
            }
        },
        "rating": 4.7,
        "review_count": 3,
        "rating_distribution": {"5": 2, "4": 1, "3": 0, "2": 0, "1": 0},
        "services": [
            {
                "service_name": "5-Axis CNC Milling",
                "service_description": "Tight-tolerance aluminum and titanium production runs.",
                "service_category": "Machining",
                "booking_info": "Request RFQ online",
            },
            {
                "service_name": "CMM Quality Inspection",
                "service_description": "AS9100 inspection reports.",
                "service_category": "Quality Assurance",
            },
        ],
        "attributes": {
            "Planning": {"Appointment required": True},
            "Service options": {"On-site services": True, "Online estimates": True},
            "Parking": {"Free on-site parking": True},
        },
        "media": [
            {
                "photo_id": "tx001_ext_1",
                "photo_url": "https://lonestarprecision.example.com/media/facility.jpg",
                "photo_category": "exterior",
                "description": "Austin fabrication plant",
            },
            {
                "photo_id": "tx001_team_1",
                "photo_url": "https://lonestarprecision.example.com/media/engineering-team.jpg",
                "photo_category": "team",
                "description": "Machinist engineering team",
            },
        ],
        "highlights": ["ISO 9001:2015 Certified", "Woman-owned small business"],
    },
    "gmaps_us_tx_002": {
        "place_id": "gmaps_us_tx_002",
        "cid": "100002",
        "business_name": "Brazos Cloud Logistics Inc",
        "primary_category": "Logistics Service",
        "description": "Cold-chain and freight forwarding near IAH cargo corridor.",
        "business_status": "OPERATIONAL",
        "address": "890 Cargo Way, Houston, TX 77032, USA",
        "street_address": "890 Cargo Way",
        "city": "Houston",
        "state": "TX",
        "postal_code": "77032",
        "country": "US",
        "latitude": 29.9844,
        "longitude": -95.3414,
        "phone": "+1-713-555-0192",
        "website": "https://brazoslogistics.example.com",
        "rating": 4.5,
        "review_count": 0,
        "services": [{"service_name": "Air Freight Forwarding", "service_category": "Freight"}],
        "attributes": {"Accessibility": {"Wheelchair accessible entrance": True}},
        "media": [],
    },
}


GOOGLE_MAPS_REVIEW_PAGE_FIXTURES: dict[str, list[dict[str, Any]]] = {
    "ChIJAlaHosp001": [
        {
            "total_available_reviews": 4,
            "next_page_token": "rev_cursor_ala_p2",
            "reviews": [
                {
                    "review_id": "rev_ala_001",
                    "reviewer_name": "Maria Hernandez",
                    "reviewer_profile_url": "https://www.google.com/maps/contrib/1001",
                    "reviewer_profile_id": "1001",
                    "review_text": "Fast triage in the emergency department and very clear discharge notes.",
                    "star_rating": 5.0,
                    "published_at": "2026-11-18T14:22:00+00:00",
                    "relative_time": "3 weeks ago",
                    "review_language": "en",
                    "reviewer_photos": [],
                    "likes_count": 7,
                    "owner_response": "Thank you for sharing your experience, Maria.",
                    "owner_response_date": "2026-11-19T09:10:00+00:00",
                    "review_url": "https://www.google.com/maps/reviews/data=!rev_ala_001",
                },
                {
                    "review_id": "rev_ala_002",
                    "reviewer_name": "David Brooks",
                    "reviewer_profile_id": "1002",
                    "review_text": "Modern imaging wing and helpful radiology staff.",
                    "star_rating": 5.0,
                    "published_at": "2026-11-04T11:05:00+00:00",
                    "relative_time": "1 month ago",
                    "review_language": "en",
                    "likes_count": 3,
                },
            ],
        },
        {
            "total_available_reviews": 4,
            "next_page_token": None,
            "reviews": [
                {
                    "review_id": "rev_ala_003",
                    "reviewer_name": "Carla Jenkins",
                    "reviewer_profile_id": "1003",
                    "review_text": "Helpful nurses, though parking validation took a few minutes.",
                    "star_rating": 4.0,
                    "published_at": "2026-10-12T16:40:00+00:00",
                    "relative_time": "2 months ago",
                    "review_language": "en",
                    "likes_count": 2,
                },
                {
                    "review_id": "rev_ala_004",
                    "reviewer_name": "Kevin Patel",
                    "reviewer_profile_id": "1004",
                    "review_text": "Busy Monday morning clinic but thorough physicians.",
                    "star_rating": 3.0,
                    "published_at": "2026-09-29T08:15:00+00:00",
                    "relative_time": "2 months ago",
                    "review_language": "en",
                    "likes_count": 1,
                },
            ],
        },
    ],
    "gmaps_us_tx_001": [
        {
            "total_available_reviews": 3,
            "next_page_token": "rev_cursor_tx001_p2",
            "reviews": [
                {
                    "review_id": "rev_tx001_01",
                    "reviewer_name": "R. Alvarez",
                    "review_text": "Delivered 500 titanium brackets under 0.001 in tolerance ahead of schedule.",
                    "star_rating": 5.0,
                    "published_at": "2026-11-10T15:00:00+00:00",
                    "relative_time": "1 month ago",
                    "review_language": "en",
                    "likes_count": 4,
                    "owner_response": "Appreciate our ongoing aerospace partnership!",
                    "owner_response_date": "2026-11-11T10:00:00+00:00",
                },
                {
                    "review_id": "rev_tx001_02",
                    "reviewer_name": "H. Chen",
                    "review_text": "Great communication on CMM inspection certificates.",
                    "star_rating": 5.0,
                    "published_at": "2026-10-05T12:00:00+00:00",
                    "relative_time": "2 months ago",
                    "review_language": "en",
                    "likes_count": 1,
                },
            ],
        },
        {
            "total_available_reviews": 3,
            "next_page_token": None,
            "reviews": [
                {
                    "review_id": "rev_tx001_03",
                    "reviewer_name": "J. Morales",
                    "review_text": "Solid machine shop with reliable lead times.",
                    "star_rating": 4.0,
                    "published_at": "2026-08-22T09:30:00+00:00",
                    "relative_time": "4 months ago",
                    "review_language": "en",
                    "likes_count": 0,
                }
            ],
        },
    ],
}


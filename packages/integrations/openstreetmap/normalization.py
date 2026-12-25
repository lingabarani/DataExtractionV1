"""Normalize OSM region codes and source observations without persistence."""
from typing import Any, Dict, List, Optional, Tuple

def resolve_osm_region(
    region_code: str, *, us_states: List[Tuple[str, str]], mexico_entities: List[Tuple[str, str]],
) -> Optional[Tuple[str, str, str, str]]:
    """
    Resolves a US state or Mexico entity code/name into:
    (state_name, region_short_code, country_name, country_code).
    Returns None when the region is unsupported.
    """
    raw = (region_code or "").strip()
    if not raw:
        return None
    upper = raw.upper()

    us_by_code = {code.upper(): (name, code.upper(), "United States", "US") for name, code in us_states}
    us_by_name = {name.upper(): (name, code.upper(), "United States", "US") for name, code in us_states}
    mx_by_code = {code.upper(): (name, code.upper(), "Mexico", "MX") for name, code in mexico_entities}
    mx_by_name = {name.upper(): (name, code.upper(), "Mexico", "MX") for name, code in mexico_entities}
    mx_aliases = {
        "CIUDAD DE MÉXICO": "CMX",
        "MEXICO CITY": "CMX",
        "CDMX": "CMX",
        "ESTADO DE MÉXICO": "MEX",
        "MICHOACÁN": "MIC",
        "NUEVO LEÓN": "NLE",
        "QUERÉTARO": "QUE",
        "SAN LUIS POTOSÍ": "SLP",
        "YUCATÁN": "YUC",
        "MÉXICO": "MEX",
    }

    if upper.startswith("US-") and len(upper) > 3:
        key = upper.split("-", 1)[1]
        return us_by_code.get(key) or us_by_name.get(key)

    if upper.startswith("MX-") and len(upper) > 3:
        key = upper.split("-", 1)[1]
        key = mx_aliases.get(key, key)
        return mx_by_code.get(key) or mx_by_name.get(key)

    if upper in us_by_code or upper in us_by_name:
        return us_by_code.get(upper) or us_by_name.get(upper)

    mapped_mx = mx_aliases.get(upper, upper)
    if mapped_mx in mx_by_code or mapped_mx in mx_by_name:
        return mx_by_code.get(mapped_mx) or mx_by_name.get(mapped_mx)

    return None


def _build_osm_canonical_rows(
    collected_records: List[Dict[str, Any]],
    state_name: str,
    st_code: str,
    country_name: str,
    country_code: str,
    extract_domain_fn: Any,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Tuple[str, str]]]:
    """Maps raw OSM POI dicts into staging_companies, locations, and org-location pairs."""
    company_records: List[Dict[str, Any]] = []
    location_records: List[Dict[str, Any]] = []
    org_loc_pairs: List[Tuple[str, str]] = []

    for rec in collected_records:
        osm_type = str(rec.get("osm_type") or "node")
        osm_id = rec.get("osm_id")
        if osm_id is None:
            continue

        raw_tags = rec.get("raw_tags") or {}
        name = rec.get("name") or rec.get("brand") or rec.get("operator") or raw_tags.get("name")
        if not name or not str(name).strip():
            continue

        comp_id = f"osm_{osm_type}_{osm_id}"
        website = rec.get("website") or raw_tags.get("website") or raw_tags.get("contact:website")
        domain = extract_domain_fn(website) if website else None
        email = rec.get("email") or raw_tags.get("email") or raw_tags.get("contact:email")
        phone = rec.get("phone") or rec.get("mobile") or raw_tags.get("phone") or raw_tags.get("contact:phone")

        housenumber = rec.get("addr:housenumber") or ""
        street = rec.get("addr:street") or ""
        street_address = f"{housenumber} {street}".strip() or None
        city = rec.get("addr:city") or rec.get("addr:place") or None
        zip_code = rec.get("addr:postcode") or None
        lat = rec.get("latitude")
        lon = rec.get("longitude")
        industry = rec.get("osm_value") or rec.get("category") or rec.get("category_group")

        # Use company_email (not email) so bulk_upsert_staging_records does not invent staging_people rows
        company_records.append({
            "id": comp_id,
            "company_id": comp_id,
            "name": str(name).strip(),
            "legal_name": rec.get("operator") or str(name).strip(),
            "website": website,
            "domain": domain,
            "company_email": email,
            "phone": phone,
            "city": city,
            "state": state_name,
            "state_code": st_code,
            "zip_code": str(zip_code)[:20] if zip_code else None,
            "country": country_name,
            "country_code": country_code,
            "industry": str(industry)[:255] if industry else None,
            "company_quality_score": 78,
            "osm_type": osm_type,
            "osm_id": osm_id,
            "osm_key": rec.get("osm_key"),
            "osm_value": rec.get("osm_value"),
            "latitude": lat,
            "longitude": lon,
            "street_address": street_address,
            "source_url": rec.get("source_url") or f"https://www.openstreetmap.org/{osm_type}/{osm_id}",
            "collected_at": rec.get("collected_at"),
            "raw_tags": raw_tags,
        })

        if lat is not None and lon is not None:
            loc_key = f"osm:{osm_type}:{osm_id}"
            location_records.append({
                "location_key": loc_key,
                "osm_place_id": osm_id,
                "name": str(name).strip(),
                "route": street_address,
                "city": city,
                "state": state_name,
                "state_code": st_code,
                "postal_code": str(zip_code)[:20] if zip_code else None,
                "country": country_name,
                "country_code": country_code,
                "latitude": lat,
                "longitude": lon,
                "geocoding_precision": "ROOFTOP",
            })
            org_loc_pairs.append((comp_id, loc_key))

    return company_records, location_records, org_loc_pairs

"""Unit tests for the unified canonical Google Maps Stage 1 modules."""

from __future__ import annotations

import pytest

from packages.infrastructure.source_registry import SourceNotEnabledError
from packages.infrastructure.ssrf import is_safe_url
from packages.scrapers.google_maps.gmaps_scraper import GMapsScraper
from packages.scrapers.google_maps.src.gmaps_scraper.search import detect_block_signal
from packages.scrapers.google_maps.src.gmaps_scraper.state_boundaries import (
    haversine_km,
    list_states_for_country,
    point_in_state_boundary,
    resolve_state_boundary,
)
from packages.scrapers.google_maps.src.gmaps_scraper.taxonomy_csv import (
    build_localized_search_query,
    parse_taxonomy_csv_bytes,
)


def test_state_boundaries_cover_us_50_and_mx_32():
    us = list_states_for_country("US")
    mx = list_states_for_country("MX")
    assert len(us) == 50
    assert len(mx) == 32

    tx = resolve_state_boundary("US", "TX")
    # Austin, TX lies inside TX polygon; London does not
    assert point_in_state_boundary(tx, 30.2672, -97.7431) is True
    assert point_in_state_boundary(tx, 51.5074, -0.1278) is False
    assert 200 < haversine_km(30.2672, -97.7431, 32.7767, -96.7970) < 350


def test_taxonomy_csv_validation_and_localization():
    csv_text = (
        "category_id,category_name,subcategory_id,subcategory_name,level_3_id,level_3_name,"
        "primary_search_query,country_applicability,search_language,parent_category_id,is_active,search_query_es\n"
        "HEALTH,Healthcare,HEALTH_GEN,General Healthcare,,,clinic,US;MX,en,HEALTH,true,clinica\n"
    )
    rows, warnings = parse_taxonomy_csv_bytes("tax.csv", csv_text.encode("utf-8"))
    assert len(rows) == 1
    assert rows[0]["is_general_search"] is True
    assert rows[0]["is_active"] is True
    assert isinstance(warnings, tuple)

    q_us, hl_us, gl_us = build_localized_search_query(
        primary_query="clinic",
        country_code="US",
        state_name="Texas",
    )
    assert q_us == "clinic in Texas, United States" and (hl_us, gl_us) == ("en", "us")

    q_mx, hl_mx, gl_mx = build_localized_search_query(
        primary_query="clinic",
        country_code="MX",
        state_name="Jalisco",
        search_query_es="clinica",
    )
    assert q_mx == "clinica en Jalisco, Mexico" and (hl_mx, gl_mx) == ("es", "mx")


def test_taxonomy_csv_rejects_missing_columns():
    with pytest.raises(ValueError, match="missing required columns"):
        parse_taxonomy_csv_bytes("bad.csv", b"category_id,name\n1,foo\n")


def test_block_signal_and_source_registry_guard():
    assert detect_block_signal("ok") is None
    assert detect_block_signal("recaptcha challenge") == "recaptcha"
    assert is_safe_url("http://127.0.0.1:8000", check_dns=False)[0] is False
    with pytest.raises(SourceNotEnabledError):
        GMapsScraper().scrape(region="US-CA", vertical="healthcare", limit=1, dry_run=False)


def test_registry_merged_normalizer_handles_string_address():
    import importlib.util

    spec = importlib.util.spec_from_file_location("_pn_audit", "packages/pipeline/normalizer.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    out = mod.normalize_company(
        {"id": "gmaps_1", "name": "Acme Clinic LLC", "address": "123 Main St, Austin, TX"},
        source="REGISTRY_MERGED",
    )
    assert out["street"] == "123 Main St, Austin, TX"
    assert out["normalized_name"] == "ACME CLINIC"

"""
Unit tests for GMapsScraper BaseScraper wrapper
"""

import pytest
from unittest.mock import patch, MagicMock
from packages.scrapers.google_maps.gmaps_scraper import GMapsScraper, run


def test_gmaps_scraper_init():
    scraper = GMapsScraper(rate_limit_per_second=5.0)
    assert scraper.name == "GMAPS_GEOSPATIAL"
    assert scraper.rate_limit == 5.0
    assert scraper.circuit_state == "CLOSED"


def test_gmaps_scraper_dry_run():
    scraper = GMapsScraper()
    res = scraper.scrape(region="US-CA", vertical="healthcare", limit=10, dry_run=True)
    assert res["status"] == "SUCCESS"
    assert res["mode"] == "dry_run"
    assert res["region"] == "US-CA"
    assert res["vertical"] == "healthcare"
    assert "metrics" in res
    assert res["metrics"]["requests_success"] >= 1


def test_gmaps_scraper_convenience_run():
    res = run(region="US-TX", vertical="restaurant", limit=5, dry_run=True)
    assert res["status"] == "SUCCESS"
    assert res["mode"] == "dry_run"
    assert res["region"] == "US-TX"
    assert res["source_id"] == "GOOGLE_MAPS_PLACES"
    assert res["approval_status"] == "default_deny"


def test_gmaps_scraper_live_run_fails_closed_when_source_disabled():
    from packages.infrastructure.source_registry import SourceNotEnabledError

    scraper = GMapsScraper()
    with pytest.raises(SourceNotEnabledError):
        scraper.scrape(region="US-CA", vertical="healthcare", limit=1, dry_run=False)


def test_canonical_search_detects_block_signals():
    from packages.scrapers.google_maps.src.gmaps_scraper.search import detect_block_signal

    assert detect_block_signal("normal json response") is None
    assert detect_block_signal("<html>Our systems have detected unusual traffic</html>") == "unusual traffic"
    assert detect_block_signal("", final_url="https://www.google.com/sorry/index") == "sorry/index"


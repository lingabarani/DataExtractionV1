"""Stage 3 normalization retains source values and avoids identity decisions."""

from dataextraction_entity_resolution.normalization import (
    host_from_website_candidate,
    normalize_company_name,
    normalize_domain,
    normalize_identifier,
)


def test_company_name_normalizes_unicode_and_spacing_without_removing_legal_terms():
    raw = "  Ａcme,  GmbH & Co.  "
    assert normalize_company_name(raw) == "acme gmbh co"
    assert raw == "  Ａcme,  GmbH & Co.  "
    assert normalize_company_name("  !!!  ") is None


def test_domain_accepts_dns_hosts_and_rejects_urls_and_ambiguous_values():
    assert normalize_domain("  EXAMPLE.COM. ") == "example.com"
    assert normalize_domain("BÜCHER.example") == "xn--bcher-kva.example"
    for value in (
        "",
        "localhost",
        "https://example.com",
        "example.com/path",
        "a..example",
        "example.com..",
        "-a.example",
        "example.com:443",
        "127.0.0.1",
    ):
        assert normalize_domain(value) is None


def test_identifier_preserves_case_and_internal_punctuation():
    assert normalize_identifier("  ＡＢ-001  ") == "AB-001"
    assert normalize_identifier("ab-001") == "ab-001"
    assert normalize_identifier("   ") is None
    assert normalize_identifier("abc\x00") is None


def test_website_candidate_yields_host_only_without_official_status():
    assert host_from_website_candidate("https://BÜCHER.example/about?q=1") == "xn--bcher-kva.example"
    for value in (
        "example.com",
        "ftp://example.com",
        "https://user@example.com",
        "https://example.com:bad",
        "https://127.0.0.1",
        "https://example.com\\@evil.example",
        "https://example.com\n.evil.example",
    ):
        assert host_from_website_candidate(value) is None

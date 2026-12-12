"""Email syntax + DNS MX verification (zero SMTP probing) and E.164 phone validation."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import dns.exception
import dns.resolver
import phonenumbers
from email_validator import EmailNotValidError, validate_email

from packages.agents.stage_3_identity.normalizers import normalize_domain

MXResolverFn = Callable[[str], list[str]]

_FREE_WEBMAIL_DOMAINS: frozenset[str] = frozenset(
    {
        "gmail.com",
        "yahoo.com",
        "yahoo.com.mx",
        "hotmail.com",
        "outlook.com",
        "live.com",
        "icloud.com",
        "me.com",
        "aol.com",
        "proton.me",
        "protonmail.com",
        "gmx.com",
    }
)

_DISPOSABLE_DOMAINS: frozenset[str] = frozenset(
    {
        "mailinator.com",
        "guerrillamail.com",
        "tempmail.com",
        "temp-mail.org",
        "yopmail.com",
        "10minutemail.com",
        "trashmail.com",
    }
)


@dataclass(frozen=True)
class EmailValidationResult:
    """Outcome of RFC syntax checks and DNS MX lookup without SMTP probing."""

    raw_email: str
    normalized_email: str | None
    local_part: str | None
    domain: str | None
    syntax_valid: bool
    mx_valid: bool | None
    mx_hosts: tuple[str, ...]
    mx_status: str
    is_disposable: bool
    is_free_webmail: bool
    domain_matches_org: bool
    validation_status: str
    error_reason: str | None = None


@dataclass(frozen=True)
class PhoneValidationResult:
    """Outcome of phonenumbers E.164 normalization and validity checks."""

    raw_phone: str
    normalized_e164: str | None
    country_code: str | None
    number_type: str | None
    is_possible: bool
    is_valid: bool
    country_matches_org: bool
    validation_status: str
    error_reason: str | None = None


def default_mx_resolver(domain: str, timeout_seconds: float = 2.0) -> list[str]:
    """Query DNS MX records via dnspython. Never initiates SMTP network connections."""
    resolver = dns.resolver.Resolver()
    resolver.lifetime = timeout_seconds
    resolver.timeout = timeout_seconds
    answers = resolver.resolve(domain, "MX")
    hosts: list[str] = []
    for rdata in answers:
        exchange = str(getattr(rdata, "exchange", rdata)).rstrip(".").lower()
        if exchange:
            hosts.append(exchange)
    return sorted(set(hosts))


def validate_business_email(
    email: str,
    *,
    org_domain: str | None = None,
    check_mx: bool = True,
    mx_resolver: MXResolverFn | None = None,
) -> EmailValidationResult:
    """Validate email syntax and DNS MX presence cleanly without any SMTP probing."""
    cleaned = (email or "").strip()
    if not cleaned:
        return EmailValidationResult(
            raw_email=email,
            normalized_email=None,
            local_part=None,
            domain=None,
            syntax_valid=False,
            mx_valid=None,
            mx_hosts=(),
            mx_status="skipped",
            is_disposable=False,
            is_free_webmail=False,
            domain_matches_org=False,
            validation_status="invalid",
            error_reason="empty_email",
        )

    try:
        parsed = validate_email(cleaned, check_deliverability=False)
    except EmailNotValidError as exc:
        return EmailValidationResult(
            raw_email=cleaned,
            normalized_email=None,
            local_part=None,
            domain=None,
            syntax_valid=False,
            mx_valid=None,
            mx_hosts=(),
            mx_status="skipped",
            is_disposable=False,
            is_free_webmail=False,
            domain_matches_org=False,
            validation_status="invalid",
            error_reason=f"syntax_error:{type(exc).__name__}",
        )

    normalized_email = parsed.normalized.lower()
    local_part = parsed.local_part.lower()
    domain = (normalize_domain(parsed.domain) or parsed.domain).lower()
    norm_org_domain = normalize_domain(org_domain) if org_domain else None
    domain_matches = bool(norm_org_domain and (domain == norm_org_domain or domain.endswith(f".{norm_org_domain}")))
    is_disposable = domain in _DISPOSABLE_DOMAINS
    is_free_webmail = domain in _FREE_WEBMAIL_DOMAINS

    if is_disposable:
        return EmailValidationResult(
            raw_email=cleaned,
            normalized_email=normalized_email,
            local_part=local_part,
            domain=domain,
            syntax_valid=True,
            mx_valid=False,
            mx_hosts=(),
            mx_status="disposable_domain",
            is_disposable=True,
            is_free_webmail=is_free_webmail,
            domain_matches_org=domain_matches,
            validation_status="invalid",
            error_reason="disposable_domain",
        )

    mx_valid: bool | None = None
    mx_hosts: tuple[str, ...] = ()
    mx_status = "skipped"

    if check_mx:
        resolver_fn = mx_resolver or default_mx_resolver
        try:
            resolved = resolver_fn(domain)
            mx_hosts = tuple(resolved)
            if resolved:
                mx_valid = True
                mx_status = "verified"
            else:
                mx_valid = False
                mx_status = "no_mx"
        except (dns.resolver.NXDOMAIN, dns.resolver.NoAnswer, dns.resolver.NoNameservers):
            mx_valid = False
            mx_status = "no_mx"
        except dns.exception.Timeout:
            mx_valid = None
            mx_status = "dns_timeout"
        except Exception:
            mx_valid = None
            mx_status = "dns_unavailable"

    if mx_valid is True:
        status = "verified"
    elif mx_valid is False:
        status = "invalid"
    else:
        status = "syntax_valid_no_mx"

    return EmailValidationResult(
        raw_email=cleaned,
        normalized_email=normalized_email,
        local_part=local_part,
        domain=domain,
        syntax_valid=True,
        mx_valid=mx_valid,
        mx_hosts=mx_hosts,
        mx_status=mx_status,
        is_disposable=False,
        is_free_webmail=is_free_webmail,
        domain_matches_org=domain_matches,
        validation_status=status,
        error_reason=None if status != "invalid" else mx_status,
    )


def validate_business_phone(
    phone: str,
    *,
    default_country: str | None = None,
) -> PhoneValidationResult:
    """Normalize and validate business phone numbers using libphonenumber."""
    cleaned = (phone or "").strip()
    if not cleaned:
        return PhoneValidationResult(
            raw_phone=phone,
            normalized_e164=None,
            country_code=None,
            number_type=None,
            is_possible=False,
            is_valid=False,
            country_matches_org=False,
            validation_status="invalid",
            error_reason="empty_phone",
        )

    region = (default_country or "US").strip().upper()
    if len(region) != 2:
        region = "US"

    try:
        parsed = phonenumbers.parse(cleaned, None if cleaned.startswith("+") else region)
    except phonenumbers.NumberParseException:
        return PhoneValidationResult(
            raw_phone=cleaned,
            normalized_e164=None,
            country_code=None,
            number_type=None,
            is_possible=False,
            is_valid=False,
            country_matches_org=False,
            validation_status="invalid",
            error_reason="parse_error",
        )

    is_possible = phonenumbers.is_possible_number(parsed)
    is_valid = phonenumbers.is_valid_number(parsed)
    e164 = (
        phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)
        if is_possible
        else None
    )
    detected_region = phonenumbers.region_code_for_number(parsed) or None
    num_type = phonenumbers.number_type(parsed)
    type_name = str(num_type).split(".")[-1].lower()
    country_matches = bool(
        detected_region and default_country and detected_region.upper() == default_country.strip().upper()
    )

    if is_valid and e164:
        status = "verified"
    elif is_possible and e164:
        status = "possible"
    else:
        status = "invalid"

    return PhoneValidationResult(
        raw_phone=cleaned,
        normalized_e164=e164,
        country_code=detected_region,
        number_type=type_name,
        is_possible=is_possible,
        is_valid=is_valid,
        country_matches_org=country_matches,
        validation_status=status,
        error_reason=None if status != "invalid" else "invalid_number",
    )

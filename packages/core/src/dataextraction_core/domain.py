"""Shared host-only URL and DNS normalization without ownership assertions."""

from __future__ import annotations

import ipaddress
import re
from urllib.parse import urlsplit


_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")


def normalize_domain(value: str) -> str | None:
    """Return a canonical DNS name, or None for an unsafe/ambiguous input."""
    if not isinstance(value, str):
        raise TypeError("Domain must be a string")
    candidate = value.strip()
    if candidate.endswith("."):
        candidate = candidate[:-1]
    if not candidate or any(char in candidate for char in "/\\:@?#"):
        return None
    try:
        canonical = candidate.encode("idna").decode("ascii").lower()
    except UnicodeError:
        return None
    if len(canonical) > 253:
        return None
    labels = canonical.split(".")
    if len(labels) < 2 or any(not _LABEL.fullmatch(label) for label in labels):
        return None
    try:
        ipaddress.ip_address(canonical)
    except ValueError:
        return canonical
    return None


def host_from_website_candidate(value: str) -> str | None:
    """Parse a website candidate as a DNS host, without marking it official."""
    if not isinstance(value, str):
        raise TypeError("Website candidate must be a string")
    if not value or any(char.isspace() or ord(char) < 32 for char in value) or "\\" in value:
        return None
    try:
        parsed = urlsplit(value)
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
            return None
        if parsed.username is not None or parsed.password is not None:
            return None
        _ = parsed.port
        host = parsed.hostname
    except ValueError:
        return None
    return normalize_domain(host) if host is not None else None

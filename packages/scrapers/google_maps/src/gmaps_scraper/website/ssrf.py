"""Re-export shim — canonical SSRF utilities live in `packages.infrastructure.ssrf`."""

from packages.infrastructure.ssrf import (  # noqa: F401
    ALLOWED_PORTS,
    BLOCKED_HOSTNAMES,
    BLOCKED_PORTS,
    _is_public_ip,
    _validate_url_syntax_and_port,
    get_allowed_ports,
    is_safe_url,
    normalize_url,
    resolve_and_validate_url,
)

__all__ = [
    "ALLOWED_PORTS",
    "BLOCKED_HOSTNAMES",
    "BLOCKED_PORTS",
    "get_allowed_ports",
    "is_safe_url",
    "normalize_url",
    "resolve_and_validate_url",
]

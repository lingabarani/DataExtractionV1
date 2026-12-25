"""Translate registry source inputs to the existing, authoritative scraper CLIs."""
from dataclasses import dataclass
from datetime import date
from typing import Any, Mapping

from packages.core.exceptions import ConfigurationError


@dataclass(frozen=True)
class RegistryInvocation:
    script: str
    arguments: tuple[str, ...]


SCRIPTS = {
    "cms_npi": "fetch_cms_npi.py",
    "sec_edgar": "fetch_sec_edgar.py",
    "fdic": "fetch_fdic.py",
    "usaspending": "fetch_usaspending.py",
    "propublica": "fetch_propublica.py",
    "sam_gov": "fetch_sam_gov.py",
}


def build_registry_invocation(
    source: str,
    args: Mapping[str, Any],
    config: Mapping[str, Any],
    *,
    today: date | None = None,
) -> RegistryInvocation:
    """Construct arguments without executing a process or reading global state."""
    if source not in SCRIPTS:
        raise ConfigurationError("Unsupported official registry source")
    mode = str(args.get("mode", "incremental"))
    if source == "cms_npi":
        cli = ["--limit", str(args.get("limit", config["cms_default_limit"])), "--mode", mode]
    elif source == "sec_edgar":
        raw_mode = str(args.get("mode", config["sec_default_mode"])).lower()
        cli = ["--form-types", ",".join(args.get("form_types", config["sec_form_types"])),
               "--mode", "full" if raw_mode == "full" else "tickers"]
    elif source == "fdic":
        cli = ["--source", str(args.get("source", config["fdic_default_source"])), "--mode", mode]
    elif source == "usaspending":
        if today is None and "fiscal_year" not in args:
            raise ConfigurationError("USAspending requires a fiscal year or activity date")
        cli = ["--fiscal-year", str(args.get("fiscal_year", today.year if today else None)), "--mode", mode]
    else:
        cli = ["--mode", mode]
        if source == "propublica" and args.get("state"):
            cli += ["--state", str(args["state"])]
    if source != "cms_npi" and args.get("limit") is not None:
        cli += ["--limit", str(args["limit"])]
    return RegistryInvocation(SCRIPTS[source], tuple(cli))

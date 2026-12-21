"""
DataExtraction — Splink Identity Linker Shim (packages.domain.splink_engine)

Consolidated: the single canonical implementation (3-rule blocking +
async/sync LLM quarantine adjudication) lives in
`packages.pipeline.splink_identity_linker`.
"""

from packages.pipeline.splink_identity_linker import (  # noqa: F401
    SplinkEngine,
    SplinkIdentityLinker,
    splink_engine,
    splink_linker,
)

__all__ = [
    "SplinkIdentityLinker",
    "SplinkEngine",
    "splink_linker",
    "splink_engine",
]

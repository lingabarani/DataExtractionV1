"""USA source inventory. Inventory entries do not authorize collection.

Dataset endpoints, rights, and activation belong in reviewed source policies.
The inventory is suitable for showing unconfigured sources in an admin view.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SourceInventoryEntry:
    source_id: str
    name: str
    country: str = "US"
    enabled: bool = False
    approval_reference: str | None = None


USA_OPEN_SOURCES: tuple[SourceInventoryEntry, ...] = (
    SourceInventoryEntry("SRC-US-001", "Data.gov"),
    SourceInventoryEntry("SRC-US-002", "SEC EDGAR"),
    SourceInventoryEntry("SRC-US-003", "SAM.gov"),
    SourceInventoryEntry("SRC-US-004", "USAspending.gov"),
    SourceInventoryEntry("SRC-US-005", "US Census Bureau"),
    SourceInventoryEntry("SRC-US-006", "IRS Exempt Organizations"),
    SourceInventoryEntry("SRC-US-007", "ProPublica Nonprofit Explorer"),
    SourceInventoryEntry("SRC-US-008", "CMS NPPES"),
    SourceInventoryEntry("SRC-US-009", "EPA ECHO"),
    SourceInventoryEntry("SRC-US-010", "FDIC BankFind"),
    SourceInventoryEntry("SRC-US-011", "Bureau of Labor Statistics"),
    SourceInventoryEntry("SRC-US-012", "GLEIF"),
    SourceInventoryEntry("SRC-US-013", "SBA Open Data"),
    SourceInventoryEntry("SRC-US-014", "USPTO"),
    SourceInventoryEntry("SRC-US-015", "openFDA"),
    SourceInventoryEntry("SRC-US-016", "FMCSA"),
    SourceInventoryEntry("SRC-US-017", "Federal Election Commission"),
    SourceInventoryEntry("SRC-US-018", "FCC Open Data"),
    SourceInventoryEntry("SRC-US-019", "USDA FSIS"),
    SourceInventoryEntry("SRC-US-020", "OSHA"),
)

_BY_ID = {entry.source_id: entry for entry in USA_OPEN_SOURCES}


def get_usa_source(source_id: str) -> SourceInventoryEntry | None:
    """Look up inventory metadata without granting collection permission."""
    return _BY_ID.get(source_id)

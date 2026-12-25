"""Backward-compatible OpenStreetMap checkpoint repository entry point."""
from packages.database.repositories.osm_checkpoints import EnterpriseCheckpointManager

__all__ = ["EnterpriseCheckpointManager"]

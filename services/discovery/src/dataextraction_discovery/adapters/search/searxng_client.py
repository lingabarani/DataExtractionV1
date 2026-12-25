"""Compatibility import for existing discovery service callers."""
from packages.integrations.searxng import SearXNGClient, SearXNGError, SearXNGSearchHit
__all__ = ["SearXNGClient", "SearXNGError", "SearXNGSearchHit"]

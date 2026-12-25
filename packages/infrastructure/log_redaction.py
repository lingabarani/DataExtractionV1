"""Compatibility export; redaction is owned by the shared core."""
from packages.core.logging.redaction import (
    REDACTED, RedactingFilter, install_redaction, mask, redact_mapping, redact_pii, redact_text,
)

__all__ = ["REDACTED", "RedactingFilter", "install_redaction", "mask", "redact_mapping", "redact_pii", "redact_text"]

"""Shared operational errors with stable, non-sensitive public messages."""
from __future__ import annotations


class DataExtractionError(RuntimeError):
    code = "INTERNAL_ERROR"
    retryable = False
    public_message = "The operation could not be completed."

    def public_detail(self) -> dict[str, str | bool]:
        return {"code": self.code, "message": self.public_message, "retryable": self.retryable}


class ConfigurationError(DataExtractionError):
    code = "CONFIGURATION_ERROR"
    public_message = "The application configuration is invalid."


class DatabaseUnavailableError(DataExtractionError):
    code = "DATABASE_UNAVAILABLE"
    retryable = True
    public_message = "The database is temporarily unavailable."


class SearchUnavailableError(DataExtractionError):
    code = "SEARCH_UNAVAILABLE"
    retryable = True
    public_message = "Search is temporarily unavailable."


class RecoveryStateError(DataExtractionError):
    code = "RECOVERY_STATE_ERROR"
    public_message = "The recovery outcome could not be confirmed."

"""Shared exception hierarchy for the DataExtraction B2B Platform."""

from __future__ import annotations

from typing import Any


class DataExtractionError(Exception):
    """Base exception for all platform errors."""

    code: str = "DATAEXTRACTION_ERROR"
    retryable: bool = False

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        retryable: bool | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if retryable is not None:
            self.retryable = retryable
        self.details: dict[str, Any] = details or {}

    def to_dict(self) -> dict[str, Any]:
        """Return a safe, structured representation suitable for APIs and logs."""
        return {
            "error": self.code,
            "message": self.message,
            "retryable": self.retryable,
            "details": self.details,
        }


class ConfigurationError(DataExtractionError):
    """Raised when required configuration is missing or fails security validation."""

    code = "CONFIGURATION_ERROR"
    retryable = False


class ValidationError(DataExtractionError):
    """Raised when schema, domain, or data-quality validation fails."""

    code = "VALIDATION_ERROR"
    retryable = False


class ConnectorError(DataExtractionError):
    """Raised when an external data source connector encounters a failure."""

    code = "CONNECTOR_ERROR"
    retryable = True

    def __init__(
        self,
        message: str,
        *,
        source_name: str | None = None,
        status_code: int | None = None,
        retryable: bool = True,
        details: dict[str, Any] | None = None,
    ) -> None:
        merged_details = dict(details or {})
        if source_name is not None:
            merged_details["source_name"] = source_name
        if status_code is not None:
            merged_details["status_code"] = status_code
        super().__init__(message, retryable=retryable, details=merged_details)
        self.source_name = source_name
        self.status_code = status_code


class RateLimitError(ConnectorError):
    """Raised when an upstream source returns rate-limiting (e.g., HTTP 429)."""

    code = "RATE_LIMIT_ERROR"

    def __init__(
        self,
        message: str,
        *,
        source_name: str | None = None,
        status_code: int | None = 429,
        retry_after_seconds: float | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        merged_details = dict(details or {})
        if retry_after_seconds is not None:
            merged_details["retry_after_seconds"] = retry_after_seconds
        super().__init__(
            message,
            source_name=source_name,
            status_code=status_code,
            retryable=True,
            details=merged_details,
        )
        self.retry_after_seconds = retry_after_seconds


class SourcePolicyError(ConnectorError):
    """Raised when a source lacks an approved policy or violates policy constraints."""

    code = "SOURCE_POLICY_ERROR"

    def __init__(
        self,
        message: str,
        *,
        source_name: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            source_name=source_name,
            retryable=False,
            details=details,
        )


class BlockedAccessError(ConnectorError):
    """Raised when an upstream target presents an auth wall, paywall, or anti-bot gate."""

    code = "BLOCKED_ACCESS_ERROR"

    def __init__(
        self,
        message: str,
        *,
        source_name: str | None = None,
        status_code: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            source_name=source_name,
            status_code=status_code,
            retryable=False,
            details=details,
        )


class SSRFSecurityError(DataExtractionError):
    """Raised when an outbound URL resolves to a blocked or non-public network target."""

    code = "SSRF_SECURITY_ERROR"
    retryable = False


class SuppressionError(DataExtractionError):
    """Raised when processing violates privacy suppression rules."""

    code = "SUPPRESSION_ERROR"
    retryable = False


class DatabaseError(DataExtractionError):
    """Raised on database connectivity, migration, or persistence errors."""

    code = "DATABASE_ERROR"
    retryable = True


class StorageError(DataExtractionError):
    """Raised on object storage, Parquet, DuckDB, or DuckLake failures."""

    code = "STORAGE_ERROR"
    retryable = True


class PublicationError(DataExtractionError):
    """Raised on Stage 6 manifest, outbox, ledger, or reconciliation failures."""

    code = "PUBLICATION_ERROR"
    retryable = True


class WorkflowError(DataExtractionError):
    """Raised on Temporal orchestration or activity execution errors."""

    code = "WORKFLOW_ERROR"
    retryable = True


class LLMIntegrationError(DataExtractionError):
    """Raised when local LLM inference or structured output parsing fails."""

    code = "LLM_INTEGRATION_ERROR"
    retryable = True

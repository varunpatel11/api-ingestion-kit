"""Typed error taxonomy and Temporal retry classification for source-kit."""

from __future__ import annotations

from source_kit.redact import redact


class SourceKitError(Exception):
    """Base error for source-kit and api-connectors."""

    def __init__(self, message: str) -> None:
        super().__init__(redact(message))


class DeterministicError(SourceKitError):
    """Non-retryable deterministic error."""


class ConfigError(DeterministicError):
    """Invalid connector spec, source config, or policy configuration."""


class SourceContractError(DeterministicError):
    """Payload violates required fields or schema contract."""


class AuthenticationError(DeterministicError):
    """Invalid, missing, or revoked credentials (stops run)."""


class AuthorizationError(DeterministicError):
    """Missing scope or permission on vendor side (stops run)."""


class QuotaExhaustedError(DeterministicError):
    """Vendor or configured run quota exhausted (stops run)."""


class RateLimitError(SourceKitError):
    """Vendor 429 rate limit with optional Retry-After."""

    def __init__(self, message: str, *, retry_after_s: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_s = retry_after_s


class APIError(SourceKitError):
    """Transient 5xx or transport failure."""


class NotFoundError(DeterministicError):
    """404 resource not found."""


class RequestRejected(DeterministicError):
    """Non-retryable 4xx request rejection."""


class PaginationError(DeterministicError):
    """Pagination safety guard triggered (repeated cursor, stall, short read, foreign host)."""


class ExportFailedError(DeterministicError):
    """Async vendor export terminated in failed state."""


class ExportPendingError(SourceKitError):
    """Async export still running past poll timeout; resumable on retry."""


class DownloadError(SourceKitError):
    """Presigned report download failed."""


class LandingAccessDenied(DeterministicError):
    """S3 403 landing permission failure (stops run)."""


class StateConflictError(DeterministicError):
    """S3 412 conditional-write conflict or non-monotonic watermark update."""


class NamespaceMissingError(DeterministicError):
    """Temporal namespace does not exist."""


class RunIncomplete(DeterministicError):
    """One or more planned units failed to land."""


NON_RETRYABLE_ERROR_TYPES: tuple[str, ...] = (
    "DeterministicError",
    "ConfigError",
    "SourceContractError",
    "AuthenticationError",
    "AuthorizationError",
    "QuotaExhaustedError",
    "NotFoundError",
    "RequestRejected",
    "PaginationError",
    "ExportFailedError",
    "LandingAccessDenied",
    "StateConflictError",
    "NamespaceMissingError",
    "RunIncomplete",
)

STOP_RUN_ERROR_TYPES: tuple[str, ...] = (
    "AuthenticationError",
    "AuthorizationError",
    "QuotaExhaustedError",
    "LandingAccessDenied",
)


def error_detail(exc: BaseException, *, max_len: int = 300) -> str:
    """Return a redacted, bounded diagnostic string for manifests and Temporal failures."""
    text = f"{type(exc).__name__}: {redact(str(exc))}"
    return text[:max_len]

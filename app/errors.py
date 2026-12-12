"""Typed error hierarchy shared by all modules.

The service distinguishes *retryable*, *terminal authorization* and
*uncertain* outcomes because the requirements forbid blindly retrying remote
writes whose result is unknown (see requirement 6.3 and 12.1).
"""

from __future__ import annotations

import json
from typing import Any


class AppError(Exception):
    """Base class for all application errors."""

    code = "APP_ERROR"
    http_status = 500

    def __init__(self, message: str = "", *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message or self.code)
        self.message = message or self.code
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def describe_error(error: BaseException, *, max_details: int = 1200) -> str:
    """Return a user/log friendly message including structured error details."""
    if isinstance(error, AppError):
        message = error.message
        if error.details:
            try:
                rendered = json.dumps(
                    error.details, ensure_ascii=False, sort_keys=True, default=str
                )
            except (TypeError, ValueError):
                rendered = str(error.details)
            if rendered and rendered != "{}":
                message = f"{message} | details: {rendered[:max_details]}"
        return message
    return f"{type(error).__name__}: {error}"


class ConfigError(AppError):
    code = "CONFIG_ERROR"
    http_status = 500


class ValidationError(AppError):
    code = "VALIDATION_ERROR"
    http_status = 400


class NotFoundError(AppError):
    code = "NOT_FOUND"
    http_status = 404


class ConflictError(AppError):
    code = "CONFLICT"
    http_status = 409


class LockBusyError(AppError):
    code = "LOCK_BUSY"
    http_status = 409


class OperationCancelled(AppError):
    code = "CANCELLED"
    http_status = 409


class IntegrityError(AppError):
    """A checksum, AEAD tag or database integrity check failed."""

    code = "INTEGRITY_ERROR"
    http_status = 409


class SchemaVersionError(AppError):
    code = "SCHEMA_VERSION_ERROR"
    http_status = 409


class UpstreamError(AppError):
    """An error returned by the 115 Open API or the object storage service."""

    code = "UPSTREAM_ERROR"
    http_status = 502

    def __init__(
        self,
        message: str = "",
        *,
        upstream_code: int | str | None = None,
        http_status: int | None = None,
        retryable: bool = False,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, details=details)
        self.upstream_code = upstream_code
        self.retryable = retryable
        if http_status is not None:
            self.http_status = http_status

    def to_dict(self) -> dict[str, Any]:
        data = super().to_dict()
        data["upstream_code"] = self.upstream_code
        data["retryable"] = self.retryable
        return data


class AuthRequiredError(UpstreamError):
    """Terminal authorization failure; wait for the user to re-authorize."""

    code = "WAIT_AUTH"
    http_status = 401


class TransientUpstreamError(UpstreamError):
    code = "TRANSIENT_UPSTREAM"
    http_status = 503
    retryable = True


class RateLimitedError(TransientUpstreamError):
    code = "RATE_LIMITED"
    http_status = 429

    def __init__(
        self,
        message: str = "rate limited",
        *,
        retry_after: float | None = None,
        upstream_code: int | str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message, upstream_code=upstream_code, details=details
        )
        self.retry_after = retry_after


class QuotaExceededError(UpstreamError):
    code = "QUOTA_EXCEEDED"
    http_status = 507


class ObjectLimitError(UpstreamError):
    code = "OBJECT_LIMIT_EXCEEDED"
    http_status = 413


class RemoteWriteUncertainError(AppError):
    """A remote write may or may not have executed.

    Callers must reconcile before retrying or deleting anything.
    """

    code = "REMOTE_WRITE_UNCERTAIN"
    http_status = 409


class RemoteTargetLostError(AppError):
    code = "REMOTE_TARGET_LOST"
    http_status = 409


class DeletionUncertainError(AppError):
    code = "DELETION_UNCERTAIN"
    http_status = 409


class ZfsError(AppError):
    code = "ZFS_ERROR"
    http_status = 500


class ZfsEnvironmentError(ZfsError):
    code = "ZFS_ENVIRONMENT"
    http_status = 503


class ZfsHoldError(ZfsError):
    code = "ZFS_HOLD"
    http_status = 500


class BlockedError(AppError):
    """Operation paused pending human action."""

    code = "BLOCKED"
    http_status = 409


class WaitAuthError(BlockedError):
    code = "WAIT_AUTH"
    http_status = 401

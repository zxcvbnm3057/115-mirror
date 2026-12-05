"""115/OSS-specific error types."""

from __future__ import annotations

from app.errors import UpstreamError


class RemoteNotFoundError(UpstreamError):
    """The remote file/folder does not exist or was removed."""

    code = "REMOTE_NOT_FOUND"
    http_status = 404


class RemotePermissionError(UpstreamError):
    code = "REMOTE_PERMISSION"
    http_status = 403


class RemoteSpaceError(UpstreamError):
    code = "REMOTE_SPACE"
    http_status = 507


class OssError(UpstreamError):
    code = "OSS_ERROR"
    http_status = 502


class OssTransientError(OssError):
    code = "OSS_TRANSIENT"
    http_status = 503
    retryable = True


class OssPermanentError(OssError):
    code = "OSS_PERMANENT"
    http_status = 502


class UploadVerificationError(UpstreamError):
    """The uploaded object could not be verified in the 115 drive."""

    code = "UPLOAD_VERIFY_FAILED"
    http_status = 502

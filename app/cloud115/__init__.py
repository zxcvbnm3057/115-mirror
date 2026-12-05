"""115 Open API integration.

Public surface:

* :class:`~app.cloud115.token.TokenManager` -- OAuth code exchange, rotating
  refresh tokens and serialized refresh with terminal-error handling
* :class:`~app.cloud115.api.Open115Client` -- documented Open API endpoints
* :class:`~app.cloud115.oss.OssClient` -- object storage PutObject/Multipart
* :class:`~app.cloud115.upload.UploadManager` -- resumable uploads with
  second-factor (sign) challenges and post-upload verification
* :class:`~app.cloud115.download.DownloadManager` -- resumable downloads and
  ranged reads
* :class:`~app.cloud115.storage.Cloud115ObjectStorage` -- object-storage
  adapter used by the remote snapshot module
"""

from app.cloud115.api import (
    DriveEntry,
    FilePage,
    Open115Client,
    UploadInit,
    UploadResume,
    UploadToken,
    UserInfo,
)
from app.cloud115.download import DownloadManager, DownloadResult, DownloadState
from app.cloud115.oss import OssClient, OssCredentials
from app.cloud115.storage import Cloud115ObjectStorage
from app.cloud115.token import TokenManager, TokenSet, TokenStore
from app.cloud115.upload import (
    InMemoryUploadLedger,
    NullUploadLedger,
    ResumeState,
    UploadManager,
    UploadRequest,
    UploadResult,
)

__all__ = [
    "Cloud115ObjectStorage",
    "DownloadManager",
    "DownloadResult",
    "DownloadState",
    "DriveEntry",
    "FilePage",
    "InMemoryUploadLedger",
    "NullUploadLedger",
    "Open115Client",
    "OssClient",
    "OssCredentials",
    "ResumeState",
    "TokenManager",
    "TokenSet",
    "TokenStore",
    "UploadInit",
    "UploadManager",
    "UploadRequest",
    "UploadResult",
    "UploadResume",
    "UploadToken",
    "UserInfo",
]

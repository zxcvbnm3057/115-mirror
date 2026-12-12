"""Object-storage adapter for the remote snapshot module.

This is the narrow surface the rest of the application needs: folders, file
info, uploads, downloads and deletes.  All identity checks (size/SHA1) live here
or in the upload/download managers, never in UI code.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from app.cloud115.api import DriveEntry, Open115Client
from app.cloud115.download import DownloadManager, DownloadResult
from app.cloud115.upload import (
    UploadLedger,
    UploadManager,
    UploadRequest,
    UploadResult,
)
from app.config import Cloud115Settings
from app.core.contracts import RemoteFileInfo
from app.errors import ConflictError, ValidationError
from app.utils.streams import BytesPayloadSource, FilePayloadSource, PayloadSource


@dataclass(frozen=True, slots=True)
class UploadSourceResult:
    info: RemoteFileInfo
    upload: UploadResult


class Cloud115ObjectStorage:
    def __init__(
        self,
        client: Open115Client,
        uploader: UploadManager,
        downloader: DownloadManager,
        *,
        settings: Cloud115Settings | None = None,
    ) -> None:
        self.client = client
        self.uploader = uploader
        self.downloader = downloader
        self.settings = settings or client.settings

    def upload_latency_seconds(self) -> float:
        """Recent 115 API latency, used for adaptive block/pack sizing."""
        return self.uploader.latency_seconds()

    # ------------------------------------------------------------- folders
    def ensure_folder(self, parent_id: str, name: str) -> RemoteFileInfo:
        return self.client.ensure_folder(parent_id, name).to_remote_file()

    def list_folder(self, parent_id: str) -> list[RemoteFileInfo]:
        return [
            entry.to_remote_file()
            for entry in self.client.iter_folder(parent_id)
        ]

    def find_child(
        self, parent_id: str, name: str, *, folder: bool | None = None
    ) -> RemoteFileInfo | None:
        matches = [
            entry
            for entry in self.client.iter_folder(parent_id)
            if entry.name == name and (folder is None or entry.is_folder == folder)
        ]
        if len(matches) > 1:
            raise ConflictError(
                f"multiple 115 entries named {name!r} in folder {parent_id}"
            )
        return matches[0].to_remote_file() if matches else None

    def get_info(self, file_id: str) -> RemoteFileInfo:
        return self.client.folder_info(file_id).to_remote_file()

    def get_folder(self, file_id: str) -> RemoteFileInfo:
        info = self.get_info(file_id)
        if not info.is_folder:
            raise ValidationError(f"115 id {file_id} is not a folder")
        return info

    # ------------------------------------------------------------- objects
    def upload_source(
        self,
        parent_id: str,
        name: str,
        source: PayloadSource,
        *,
        sha1: str,
        prefix_sha1: str = "",
        content_type: str = "application/octet-stream",
        ledger: UploadLedger | None = None,
        operation_id: str = "",
        progress: object | None = None,
    ) -> UploadSourceResult:
        request = UploadRequest(
            file_name=name,
            parent_id=parent_id,
            source=source,
            sha1=sha1,
            prefix_sha1=prefix_sha1,
            content_type=content_type,
            operation_id=operation_id,
        )
        callback = progress if callable(progress) else None
        result = self.uploader.upload(
            request, ledger=ledger, progress_callback=callback
        )
        return UploadSourceResult(
            info=RemoteFileInfo(
                file_id=result.file_id,
                parent_id=result.parent_id,
                name=result.file_name,
                is_folder=False,
                size=result.size,
                sha1=result.sha1,
                pick_code=result.pick_code,
            ),
            upload=result,
        )

    def upload_bytes(
        self,
        parent_id: str,
        name: str,
        data: bytes,
        *,
        expected_sha1: str | None = None,
        prefix_sha1: str = "",
        ledger: UploadLedger | None = None,
        operation_id: str = "",
    ) -> RemoteFileInfo:
        digest = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
        if expected_sha1 and digest != expected_sha1.upper():
            raise ValidationError("in-memory object SHA1 does not match expected_sha1")
        if not data:
            raise ValidationError("zero-byte objects are not uploaded to 115")
        source = BytesPayloadSource(data)
        if not prefix_sha1:
            prefix_sha1 = hashlib.sha1(
                data[: 128 * 1024], usedforsecurity=False
            ).hexdigest().upper()
        return self.upload_source(
            parent_id,
            name,
            source,
            sha1=digest,
            prefix_sha1=prefix_sha1,
            ledger=ledger,
            operation_id=operation_id,
        ).info

    def upload_file(
        self,
        parent_id: str,
        name: str,
        path: str | Path,
        *,
        sha1: str,
        prefix_sha1: str = "",
        content_type: str = "application/octet-stream",
        ledger: UploadLedger | None = None,
        operation_id: str = "",
        progress: object | None = None,
    ) -> RemoteFileInfo:
        with FilePayloadSource(path) as source:
            return self.upload_source(
                parent_id,
                name,
                source,
                sha1=sha1,
                prefix_sha1=prefix_sha1,
                content_type=content_type,
                ledger=ledger,
                operation_id=operation_id,
                progress=progress,
            ).info

    def download_bytes(
        self,
        file_id: str,
        *,
        expected_size: int | None = None,
        expected_sha1: str | None = None,
        pick_code: str | None = None,
    ) -> bytes:
        return self.downloader.download_bytes(
            file_id,
            pick_code=pick_code,
            expected_size=expected_size,
            expected_sha1=expected_sha1,
        )

    def download_file(
        self,
        file_id: str,
        target: str | Path,
        *,
        expected_size: int | None = None,
        expected_sha1: str | None = None,
        pick_code: str | None = None,
        overwrite: bool = False,
    ) -> DownloadResult:
        return self.downloader.download_file(
            file_id,
            target,
            pick_code=pick_code,
            expected_size=expected_size,
            expected_sha1=expected_sha1,
            overwrite=overwrite,
        )

    # ------------------------------------------------------------- deletes
    def delete_files(
        self, parent_id: str, file_ids: Sequence[str]
    ) -> Sequence[str]:
        return self.client.delete_files(parent_id, file_ids)

    # ------------------------------------------------------------- helpers
    @staticmethod
    def _drive_info(entry: DriveEntry) -> RemoteFileInfo:
        return entry.to_remote_file()

"""Small structural contracts shared between core modules.

Keeping these protocols free of implementation imports avoids circular
dependencies between the 115, database and remote-snapshot modules.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class RemoteFileInfo:
    """Identity of a file or folder in the 115 drive."""

    file_id: str
    parent_id: str
    name: str
    is_folder: bool
    size: int = 0
    sha1: str = ""
    pick_code: str = ""
    updated_at: int | None = None

    def matches(self, *, size: int | None = None, sha1: str | None = None) -> bool:
        if size is not None and self.size != size:
            return False
        return not (sha1 is not None and self.sha1.upper() != sha1.upper())


class ObjectStorage(Protocol):
    """Remote object operations required by the snapshot module."""

    def ensure_folder(self, parent_id: str, name: str) -> RemoteFileInfo: ...

    def list_folder(self, parent_id: str) -> Sequence[RemoteFileInfo]: ...

    def get_info(self, file_id: str) -> RemoteFileInfo: ...

    def upload_bytes(
        self,
        parent_id: str,
        name: str,
        data: bytes,
        *,
        expected_sha1: str,
        verify: bool = True,
    ) -> RemoteFileInfo: ...

    def download_bytes(
        self,
        file_id: str,
        *,
        expected_size: int | None = None,
        expected_sha1: str | None = None,
    ) -> bytes: ...

    def delete_files(self, parent_id: str, file_ids: Sequence[str]) -> Sequence[str]: ...

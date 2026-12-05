"""Shared in-memory object storage implementing the ObjectStorage protocol."""
from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass

from app.cloud115.errors import RemoteNotFoundError
from app.core.contracts import RemoteFileInfo
from app.errors import ConflictError, IntegrityError, RemoteWriteUncertainError


@dataclass
class _Node:
    file_id: str
    parent_id: str
    name: str
    is_folder: bool
    size: int = 0
    sha1: str = ""
    pick_code: str = ""
    data: bytes = b""


class InMemoryObjectStorage:
    def __init__(self) -> None:
        self.nodes: dict[str, _Node] = {
            "0": _Node("0", "", "", True)
        }
        self._next = 1
        self.delete_calls: list[tuple[str, list[str]]] = []
        self.keep_deleted = False
        self.fail_delete = False

    def _new_id(self) -> str:
        value = str(self._next)
        self._next += 1
        return value

    def add_folder(self, name: str, parent_id: str = "0") -> str:
        self._require_folder(parent_id)
        file_id = self._new_id()
        self.nodes[file_id] = _Node(file_id, parent_id, name, True)
        return file_id

    def _require_folder(self, parent_id: str) -> _Node:
        node = self.nodes.get(str(parent_id))
        if node is None or not node.is_folder:
            raise RemoteNotFoundError(f"115 folder not found: {parent_id}")
        return node

    def ensure_folder(self, parent_id: str, name: str) -> RemoteFileInfo:
        self._require_folder(parent_id)
        for node in self.nodes.values():
            if node.parent_id == str(parent_id) and node.name == name:
                if not node.is_folder:
                    raise ConflictError(f"a file named {name!r} exists")
                return self._info(node)
        file_id = self.add_folder(name, parent_id)
        return self._info(self.nodes[file_id])

    def list_folder(self, parent_id: str) -> list[RemoteFileInfo]:
        self._require_folder(parent_id)
        children = [
            self._info(node)
            for node in self.nodes.values()
            if node.parent_id == str(parent_id)
        ]
        return sorted(children, key=lambda item: (item.name, item.file_id))

    def _info(self, node: _Node) -> RemoteFileInfo:
        return RemoteFileInfo(
            file_id=node.file_id,
            parent_id=node.parent_id,
            name=node.name,
            is_folder=node.is_folder,
            size=node.size,
            sha1=node.sha1,
            pick_code=node.pick_code,
            updated_at=0,
        )

    def get_info(self, file_id: str) -> RemoteFileInfo:
        node = self.nodes.get(str(file_id))
        if node is None:
            raise RemoteNotFoundError(f"115 file not found: {file_id}")
        return self._info(node)

    def upload_bytes(
        self,
        parent_id: str,
        name: str,
        data: bytes,
        *,
        expected_sha1: str,
        verify: bool = True,
    ) -> RemoteFileInfo:
        self._require_folder(parent_id)
        digest = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
        if expected_sha1 and digest != expected_sha1.upper():
            raise IntegrityError("expected SHA1 does not match uploaded bytes")
        for node in self.nodes.values():
            if node.parent_id == str(parent_id) and node.name == name:
                raise ConflictError(f"duplicate remote name {name!r}")
        file_id = self._new_id()
        node = _Node(
            file_id=file_id,
            parent_id=str(parent_id),
            name=name,
            is_folder=False,
            size=len(data),
            sha1=digest,
            pick_code="pc" + file_id,
            data=data,
        )
        self.nodes[file_id] = node
        return self._info(node)

    def upload_file(
        self,
        parent_id: str,
        name: str,
        path,
        *,
        sha1: str,
        prefix_sha1: str = "",
        content_type: str = "application/octet-stream",
        ledger=None,
        operation_id: str = "",
        progress=None,
    ) -> RemoteFileInfo:
        with open(path, "rb") as handle:
            data = handle.read()
        return self.upload_bytes(
            parent_id, name, data, expected_sha1=sha1
        )

    def upload_source(
        self,
        parent_id: str,
        name: str,
        source,
        *,
        sha1: str,
        prefix_sha1: str = "",
        content_type: str = "application/octet-stream",
        ledger=None,
        operation_id: str = "",
        progress=None,
    ):
        from app.cloud115.storage import UploadSourceResult

        data = b"".join(source.iter_range(0, source.size))
        info = self.upload_bytes(
            parent_id, name, data, expected_sha1=sha1
        )
        from app.cloud115.upload import UploadResult

        return UploadSourceResult(
            info=info,
            upload=UploadResult(
                file_id=info.file_id,
                pick_code=info.pick_code,
                parent_id=info.parent_id,
                file_name=info.name,
                size=info.size,
                sha1=info.sha1,
                method="test",
            ),
        )

    def download_file(
        self,
        file_id: str,
        target,
        *,
        expected_size=None,
        expected_sha1=None,
        pick_code=None,
        overwrite=False,
    ):
        from pathlib import Path

        from app.cloud115.download import DownloadResult

        data = self.download_bytes(
            file_id, expected_size=expected_size, expected_sha1=expected_sha1
        )
        path = Path(target)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and not overwrite:
            raise ConflictError(f"target exists: {path}")
        path.write_bytes(data)
        return DownloadResult(
            path=path,
            file_id=file_id,
            size=len(data),
            sha1=(expected_sha1 or "").upper(),
            downloaded_bytes=len(data),
        )

    def download_bytes(
        self,
        file_id: str,
        *,
        expected_size: int | None = None,
        expected_sha1: str | None = None,
    ) -> bytes:
        node = self.nodes.get(str(file_id))
        if node is None or node.is_folder:
            raise RemoteNotFoundError(f"115 file not found: {file_id}")
        if expected_size is not None and node.size != expected_size:
            raise IntegrityError("remote size mismatch")
        if expected_sha1 and node.sha1.upper() != expected_sha1.upper():
            raise IntegrityError("remote SHA1 mismatch")
        return node.data

    def delete_files(self, parent_id: str, file_ids: Sequence[str]) -> Sequence[str]:
        self._require_folder(parent_id)
        self.delete_calls.append((str(parent_id), list(file_ids)))
        if self.fail_delete:
            raise RemoteWriteUncertainError("delete request outcome unknown")
        for file_id in file_ids:
            node = self.nodes.get(str(file_id))
            if node is None:
                continue
            if node.parent_id != str(parent_id):
                raise ConflictError("file is not in the declared parent")
            if not self.keep_deleted:
                del self.nodes[str(file_id)]
        return list(file_ids)

    # helpers for tests
    def all_files(self) -> list[RemoteFileInfo]:
        return [self._info(node) for node in self.nodes.values() if not node.is_folder]

    def count_files(self) -> int:
        return len(self.all_files())


class FakeContentReader:
    def __init__(self, mapping=None):
        self.mapping = mapping or {}
        self.calls = []

    def iter_plaintext(self, index, snapshot_id, relative_path):
        self.calls.append((snapshot_id, relative_path))
        data = self.mapping.get((snapshot_id, relative_path), b"plaintext:" + relative_path)
        yield data


def seed_repo(tmp_path, storage, registry, *, repo_id="repo1", task_id="task1"):
    """Create a repository with two logical snapshots and content metadata."""
    import blake3

    from app.database.index import (
        ContentSegment,
        EntryVersion,
        FileContent,
        IndexStore,
        ObjectRecord,
        SnapshotRecord,
    )
    from app.database.ledger import LedgerStore
    from app.database.manager import Database
    from app.snapshot.layout import RemoteLayout, object_name

    root_id = storage.add_folder("web-repo")
    db_path = tmp_path / "repos" / repo_id / "index.sqlite"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = Database(db_path)
    db.ensure_schema()
    index = IndexStore(db, repo_id)
    index.initialize(source_dataset_guid="zfs-guid-web")
    ledger_db = Database(db_path.with_name("index.ledger.sqlite"))
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, repo_id)
    layout = RemoteLayout.ensure(
        storage=storage, ledger=ledger, repo_id=repo_id, root_id=root_id
    )

    def add_content(content_id, object_id, data: bytes):
        digest = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
        folder = layout.object_folder(storage, object_id)
        uploaded = storage.upload_bytes(
            folder, object_name(object_id), data, expected_sha1=digest
        )
        index.upsert_file_contents([
            FileContent(
                content_id=content_id,
                plaintext_size=len(data),
                plaintext_sha1=digest,
                plaintext_blake3=blake3.blake3(data).hexdigest(),
                encrypted_size=len(data),
                crypto_format_version=1,
                encrypted_header=b"hdr",
            )
        ])
        index.upsert_objects([
            ObjectRecord(
                object_id=object_id,
                object_kind="DATA",
                layout_version=1,
                remote_parent_id=uploaded.parent_id,
                remote_file_id=uploaded.file_id,
                remote_name=uploaded.name,
                pick_code=uploaded.pick_code,
                ciphertext_size=len(data),
                ciphertext_sha1=digest,
                verified_at_ns=1,
            )
        ])
        index.insert_content_segments([
            ContentSegment(
                content_id=content_id, segment_no=0, object_id=object_id,
                file_cipher_offset=0, object_offset=0, segment_length=len(data),
            )
        ])

    add_content("c1", "obj1", b"hello")
    add_content("c2", "obj2", b"hello world")

    versions = []
    def version(vid, path, *, cid=None, etype="FILE", mode=0o644, target=None):
        pid = index.get_or_create_path(path)
        item = EntryVersion(
            entry_version_id=vid, path_id=pid, entry_type=etype, content_id=cid,
            link_target=target, mode=mode, uid=1000, gid=1000,
            acl_type="NONE", mtime_ns=1000, ctime_ns=1000, inode=10, nlink=1,
        )
        versions.append(item)
        return item

    version("v1", b"/a.txt", cid="c1")
    version("vdir", b"/dir", etype="DIRECTORY", mode=0o755)
    version("vlink", b"/link", etype="SYMLINK", mode=0o777, target=b"a.txt")
    index.insert_entry_versions(versions)
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id="s1", commit_order=1, source_snapshot_guid="zg1",
            source_created_at_ns=1_000_000_000, parent_snapshot_id=None,
            snapshot_type="BASE",
        ),
        [(b"/a.txt", "UPSERT", "v1"), (b"/dir", "UPSERT", "vdir"), (b"/link", "UPSERT", "vlink")],
    )
    versions2 = []
    def version2(vid, path, *, cid=None, etype="FILE", mode=0o644):
        pid = index.get_or_create_path(path)
        item = EntryVersion(
            entry_version_id=vid, path_id=pid, entry_type=etype, content_id=cid,
            mode=mode, uid=1000, gid=1000, acl_type="NONE",
            mtime_ns=2000, ctime_ns=2000, inode=11, nlink=1,
        )
        versions2.append(item)
        return item
    version2("v2", b"/a.txt", cid="c2")
    version2("vb", b"/dir/b.txt", cid="c2")
    index.insert_entry_versions(versions2)
    index.insert_snapshot(
        SnapshotRecord(
            snapshot_id="s2", commit_order=2, source_snapshot_guid="zg2",
            source_created_at_ns=2_000_000_000, parent_snapshot_id="s1",
            snapshot_type="INCREMENTAL",
        ),
        [(b"/a.txt", "UPSERT", "v2"), (b"/dir/b.txt", "UPSERT", "vb")],
    )
    record = registry.create(
        name="Web Repo", dataset="tank/web", source_subdir="",
        source_dataset_guid="zfs-guid-web", remote_root_id=root_id,
        remote_root_name="web-repo", db_path=str(db_path),
        max_remote_snapshots=None, repo_id=repo_id, task_id=task_id,
    )
    return record, db, index, ledger, layout

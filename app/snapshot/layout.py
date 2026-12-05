"""Remote repository directory layout for 115.

The caller-supplied root folder is the repository root (for example
``/backup/<repo_id>``).  Inside it the documented layout is created:

    objects/<shard>/<object_id>.bin
    manifests/<shard>/<manifest_id>.bin
    catalogs/<generation>.bin
    database-backups/<generation>-<backup_id>.bin

Directory IDs are persisted in the repository ledger so later operations use
the same folders even after a restart.  The root and each recorded folder are
identity-checked before use; a moved/deleted/replaced target pauses the
repository instead of being recreated silently.
"""

from __future__ import annotations

import hashlib
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.contracts import ObjectStorage
from app.errors import ConflictError, RemoteTargetLostError, ValidationError

LAYOUT_CONFIG_KEY = "remote_layout"
OBJECTS_DIR = "objects"
MANIFESTS_DIR = "manifests"
CATALOGS_DIR = "catalogs"
DATABASE_BACKUPS_DIR = "database-backups"
CATALOG_SUFFIX = ".bin"


def object_shard(object_id: str) -> str:
    return hashlib.sha1(object_id.encode("utf-8")).hexdigest()[:2]


def object_name(object_id: str) -> str:
    return f"{object_id}.bin"


def manifest_name(manifest_id: str) -> str:
    return f"{manifest_id}.bin"


def catalog_name(generation: int) -> str:
    return f"{int(generation)}{CATALOG_SUFFIX}"


def database_backup_name(generation: int, backup_id: str) -> str:
    return f"{int(generation)}-{backup_id}.bin"


def parse_catalog_generation(name: str) -> int | None:
    if not name.endswith(CATALOG_SUFFIX):
        return None
    value = name[: -len(CATALOG_SUFFIX)]
    return int(value) if value.isdigit() else None


@dataclass
class RemoteLayout:
    repo_id: str
    root_id: str
    objects_id: str
    manifests_id: str
    catalogs_id: str
    database_backups_id: str
    root_name: str = ""
    shard_ids: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> RemoteLayout:
        return cls(
            repo_id=str(payload["repo_id"]),
            root_id=str(payload["root_id"]),
            objects_id=str(payload["objects_id"]),
            manifests_id=str(payload["manifests_id"]),
            catalogs_id=str(payload["catalogs_id"]),
            database_backups_id=str(payload["database_backups_id"]),
            root_name=str(payload.get("root_name", "")),
            shard_ids={
                str(key): str(value)
                for key, value in (payload.get("shard_ids") or {}).items()
            },
        )

    @classmethod
    def load(cls, ledger: Any) -> RemoteLayout | None:
        payload = ledger.get_config(LAYOUT_CONFIG_KEY)
        if not isinstance(payload, dict):
            return None
        try:
            return cls.from_dict(payload)
        except (KeyError, TypeError, ValueError):
            return None

    def save(self, ledger: Any) -> None:
        ledger.set_config(LAYOUT_CONFIG_KEY, self.to_dict())

    @classmethod
    def ensure(
        cls,
        *,
        storage: ObjectStorage,
        ledger: Any,
        repo_id: str,
        root_id: str,
    ) -> RemoteLayout:
        existing = cls.load(ledger)
        if existing is not None:
            if existing.repo_id != repo_id or existing.root_id != root_id:
                raise ValidationError(
                    "stored remote layout belongs to a different repository/root"
                )
            existing.verify(storage)
            return existing
        root = storage.get_info(root_id)
        if not root.is_folder:
            raise ValidationError("115 repository root must be a folder")
        layout = cls(
            repo_id=repo_id,
            root_id=root_id,
            root_name=root.name,
            objects_id=storage.ensure_folder(root_id, OBJECTS_DIR).file_id,
            manifests_id=storage.ensure_folder(root_id, MANIFESTS_DIR).file_id,
            catalogs_id=storage.ensure_folder(root_id, CATALOGS_DIR).file_id,
            database_backups_id=storage.ensure_folder(
                root_id, DATABASE_BACKUPS_DIR
            ).file_id,
        )
        layout.verify(storage)
        layout.save(ledger)
        return layout

    def verify(self, storage: ObjectStorage) -> None:
        root = storage.get_info(self.root_id)
        if not root.is_folder:
            raise RemoteTargetLostError("115 repository root is no longer a folder")
        for label, file_id in (
            ("objects", self.objects_id),
            ("manifests", self.manifests_id),
            ("catalogs", self.catalogs_id),
            ("database-backups", self.database_backups_id),
        ):
            try:
                info = storage.get_info(file_id)
            except Exception as exc:  # noqa: BLE001 - normalized to target lost
                raise RemoteTargetLostError(
                    f"115 repository subfolder {label} is unavailable"
                ) from exc
            if not info.is_folder or info.parent_id != self.root_id:
                raise RemoteTargetLostError(
                    f"115 repository subfolder {label} identity changed"
                )

    def object_folder(self, storage: ObjectStorage, object_id: str) -> str:
        shard = object_shard(object_id)
        return self._ensure_shard(storage, self.objects_id, shard)

    def manifest_folder(self, storage: ObjectStorage, manifest_id: str) -> str:
        shard = object_shard(manifest_id)
        return self._ensure_shard(storage, self.manifests_id, shard)

    def _ensure_shard(
        self, storage: ObjectStorage, parent_id: str, shard: str
    ) -> str:
        cached = self.shard_ids.get(f"{parent_id}:{shard}")
        if cached:
            try:
                info = storage.get_info(cached)
            except Exception:  # noqa: BLE001 - resolved by folder name below
                info = None
            if info is not None and info.is_folder and info.name == shard:
                return cached
        folder = storage.ensure_folder(parent_id, shard)
        if not folder.is_folder or folder.name != shard:
            raise ConflictError("115 shard folder identity does not match")
        self.shard_ids[f"{parent_id}:{shard}"] = folder.file_id
        return folder.file_id

    def verify_shard(
        self, storage: ObjectStorage, parent_id: str, shard: str
    ) -> str | None:
        cached = self.shard_ids.get(f"{parent_id}:{shard}")
        if not cached:
            return None
        try:
            info = storage.get_info(cached)
        except Exception:  # noqa: BLE001
            return None
        return cached if info.is_folder and info.name == shard else None

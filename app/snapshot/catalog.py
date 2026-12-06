"""Versioned remote catalog (`目录索引`) and manifest formats.

A catalog is the atomic commit record of one generation.  It references the
SQLite backup and one manifest per recovery point. Catalogs are sealed with
AES-256-GCM under the dataset key.

Manifests are streamed as gzip-compressed JSON-lines with a header and a
SHA-256 footer so they can be produced and read with bounded memory.  The
manifest format is deliberately simple; a chunked AEAD layer can wrap the file
payload later without changing the catalog schema.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.errors import IntegrityError, ValidationError

CATALOG_FORMAT_VERSION = 2
MANIFEST_FORMAT_VERSION = 1
CATALOG_MAGIC = b"NBCAT\x02"
RETIREMENT_MAGIC = b"NBRET\x01"
MANIFEST_HEADER = "nasb-manifest"


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _unb64(text: str) -> bytes:
    try:
        return base64.b64decode(text.encode("ascii"), validate=True)
    except Exception as exc:  # noqa: BLE001 - normalized below
        raise IntegrityError("invalid base64 in manifest") from exc


@dataclass(frozen=True, slots=True)
class ObjectRef:
    object_id: str
    remote_file_id: str
    remote_parent_id: str
    remote_name: str
    size: int
    sha1: str
    pick_code: str = ""
    kind: str = "DATA"
    sha256: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> ObjectRef:
        return cls(
            object_id=str(payload["object_id"]),
            remote_file_id=str(payload["remote_file_id"]),
            remote_parent_id=str(payload["remote_parent_id"]),
            remote_name=str(payload["remote_name"]),
            size=int(payload["size"]),
            sha1=str(payload["sha1"]).upper(),
            pick_code=str(payload.get("pick_code", "")),
            kind=str(payload.get("kind", "DATA")),
            sha256=str(payload.get("sha256", "")).lower(),
        )

    def validate(self) -> None:
        if not self.object_id or not self.remote_file_id or not self.remote_parent_id or not self.remote_name:
            raise ValidationError("object reference is incomplete")
        if self.size <= 0 or len(self.sha1) != 40 or any(c not in "0123456789ABCDEF" for c in self.sha1.upper()):
            raise ValidationError("object reference size/SHA1 is invalid")
        if self.kind != "DATA" and (
            len(self.sha256) != 64 or any(c not in "0123456789abcdef" for c in self.sha256)
        ):
            raise ValidationError("metadata reference is missing a strong digest")


@dataclass(frozen=True, slots=True)
class CatalogSnapshot:
    snapshot_id: str
    commit_order: int
    snapshot_type: str
    source_snapshot_guid: str
    source_created_at_ns: int
    parent_snapshot_id: str | None
    manifest: ObjectRef

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "commit_order": self.commit_order,
            "snapshot_type": self.snapshot_type,
            "source_snapshot_guid": self.source_snapshot_guid,
            "source_created_at_ns": self.source_created_at_ns,
            "parent_snapshot_id": self.parent_snapshot_id,
            "manifest": self.manifest.to_dict(),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CatalogSnapshot:
        return cls(
            snapshot_id=str(payload["snapshot_id"]),
            commit_order=int(payload["commit_order"]),
            snapshot_type=str(payload["snapshot_type"]),
            source_snapshot_guid=str(payload["source_snapshot_guid"]),
            source_created_at_ns=int(payload["source_created_at_ns"]),
            parent_snapshot_id=(
                str(payload["parent_snapshot_id"])
                if payload.get("parent_snapshot_id")
                else None
            ),
            manifest=ObjectRef.from_dict(payload["manifest"]),
        )

    def validate(self) -> None:
        if self.snapshot_type not in {"BASE", "INCREMENTAL"}:
            raise ValidationError("invalid snapshot type in catalog")
        if self.commit_order < 1:
            raise ValidationError("invalid catalog commit order")
        self.manifest.validate()
        if self.manifest.kind != "MANIFEST" or not self.snapshot_id or not self.source_snapshot_guid:
            raise ValidationError("invalid snapshot or manifest identity")
        if (self.parent_snapshot_id is None) != (self.snapshot_type == "BASE"):
            raise ValidationError("snapshot type does not match its parent")


@dataclass(frozen=True, slots=True)
class Catalog:
    repo_id: str
    generation: int
    commit_id: str
    created_at_ns: int
    source_dataset_guid: str
    baseline_snapshot_guid: str
    snapshots: tuple[CatalogSnapshot, ...]
    sqlite_backup: ObjectRef
    layout_ids: tuple[str, ...]
    prev_catalog: ObjectRef | None = None
    retired_objects: tuple[ObjectRef, ...] = ()
    format_version: int = CATALOG_FORMAT_VERSION

    @property
    def snapshot_ids(self) -> tuple[str, ...]:
        return tuple(item.snapshot_id for item in self.snapshots)

    @property
    def latest_snapshot(self) -> CatalogSnapshot | None:
        return self.snapshots[-1] if self.snapshots else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "format_version": self.format_version,
            "repo_id": self.repo_id,
            "generation": self.generation,
            "commit_id": self.commit_id,
            "created_at_ns": self.created_at_ns,
            "source_dataset_guid": self.source_dataset_guid,
            "baseline_snapshot_guid": self.baseline_snapshot_guid,
            "snapshots": [item.to_dict() for item in self.snapshots],
            "sqlite_backup": self.sqlite_backup.to_dict(),
            "layout_ids": list(self.layout_ids),
            "prev_catalog": self.prev_catalog.to_dict() if self.prev_catalog else None,
            "retired_objects": [item.to_dict() for item in self.retired_objects],
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> Catalog:
        return cls(
            repo_id=str(payload["repo_id"]),
            generation=int(payload["generation"]),
            commit_id=str(payload["commit_id"]),
            created_at_ns=int(payload["created_at_ns"]),
            source_dataset_guid=str(payload.get("source_dataset_guid", "")),
            baseline_snapshot_guid=str(payload.get("baseline_snapshot_guid", "")),
            snapshots=tuple(
                CatalogSnapshot.from_dict(item) for item in payload["snapshots"]
            ),
            sqlite_backup=ObjectRef.from_dict(payload["sqlite_backup"]),
            layout_ids=tuple(str(item) for item in payload["layout_ids"]),
            prev_catalog=(
                ObjectRef.from_dict(payload["prev_catalog"])
                if payload.get("prev_catalog")
                else None
            ),
            retired_objects=tuple(ObjectRef.from_dict(item) for item in payload["retired_objects"]),
            format_version=int(payload.get("format_version", 0)),
        )

    def validate(self) -> None:
        if self.format_version != CATALOG_FORMAT_VERSION:
            raise ValidationError(
                f"unsupported catalog format version {self.format_version}"
            )
        if not self.repo_id or self.generation < 1 or not self.commit_id:
            raise ValidationError("catalog identity is incomplete")
        if not self.snapshots:
            raise ValidationError("catalog does not contain a recovery point")
        if len(self.layout_ids) != 5 or not all(self.layout_ids) or len(set(self.layout_ids)) != 5:
            raise ValidationError("catalog repository layout identity is incomplete")
        if (self.prev_catalog is None) != (self.generation == 1):
            raise ValidationError("catalog predecessor is inconsistent with its generation")
        if self.prev_catalog is not None:
            self.prev_catalog.validate()
            if self.prev_catalog.kind != "CATALOG":
                raise ValidationError("invalid catalog predecessor kind")
        previous: CatalogSnapshot | None = None
        snapshot_ids: set[str] = set()
        manifest_ids: set[str] = set()
        for item in self.snapshots:
            item.validate()
            if previous is not None and item.commit_order <= previous.commit_order:
                raise ValidationError("catalog snapshots are not ordered")
            if item.snapshot_id in snapshot_ids or item.manifest.remote_file_id in manifest_ids:
                raise ValidationError("catalog contains duplicate recovery identities")
            if item.parent_snapshot_id is not None and item.parent_snapshot_id not in snapshot_ids:
                raise ValidationError("catalog references an unknown snapshot parent")
            snapshot_ids.add(item.snapshot_id)
            manifest_ids.add(item.manifest.remote_file_id)
            previous = item
        self.sqlite_backup.validate()
        if self.sqlite_backup.kind != "DATABASE_BACKUP":
            raise ValidationError("invalid catalog SQLite copy kind")
        if self.snapshots[0].snapshot_type != "BASE":
            raise ValidationError("catalog chain must start with a BASE snapshot")
        if self.baseline_snapshot_guid not in {s.source_snapshot_guid for s in self.snapshots}:
            raise ValidationError("catalog baseline is not retained")
        retired_ids: set[str] = set()
        for item in self.retired_objects:
            item.validate()
            if (item.kind not in {"DATA", "MANIFEST"} or item.remote_file_id in manifest_ids
                    or item.remote_file_id in retired_ids):
                raise ValidationError("catalog has an invalid or ambiguous retired object")
            retired_ids.add(item.remote_file_id)


class CatalogCodec:
    """Seal/unseal catalog JSON.

    Header layout: ``NBCAT\\x02`` | nonce (12 bytes) | AEAD payload.
    """

    def __init__(self, key: bytes | None) -> None:
        if key is not None and len(key) != 32:
            raise ValidationError("repository key must be 32 bytes")
        self.key = key

    def encode(self, catalog: Catalog) -> bytes:
        catalog.validate()
        raw = json.dumps(
            catalog.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        if self.key is None:
            raise ValidationError("catalog encryption requires a repository key")
        nonce = os.urandom(12)
        return CATALOG_MAGIC + nonce + AESGCM(self.key).encrypt(nonce, raw, CATALOG_MAGIC)

    def decode(self, blob: bytes) -> Catalog:
        if len(blob) < len(CATALOG_MAGIC) + 12 + 16:
            raise IntegrityError("catalog object is truncated")
        if not blob.startswith(CATALOG_MAGIC):
            raise IntegrityError("catalog magic/version is not recognized")
        offset = len(CATALOG_MAGIC)
        if self.key is None:
            raise IntegrityError("catalog is encrypted but no repository key is configured")
        try:
            raw = AESGCM(self.key).decrypt(blob[offset:offset + 12], blob[offset + 12:], CATALOG_MAGIC)
        except Exception as exc:  # noqa: BLE001 - AEAD failure is integrity
            raise IntegrityError("catalog authentication failed") from exc
        try:
            payload_obj = json.loads(raw)
            if not isinstance(payload_obj, dict):
                raise ValueError("catalog JSON root is not an object")
            catalog = Catalog.from_dict(payload_obj)
            catalog.validate()
        except (KeyError, TypeError, ValueError, AttributeError, ValidationError) as exc:
            raise IntegrityError("catalog JSON or schema is malformed") from exc
        return catalog

    def encode_retirement(self, ref: ObjectRef, catalog_blob: bytes) -> bytes:
        """Seal a distinct authorization; copying a catalog cannot forge it."""
        if self.key is None:
            raise ValidationError("catalog retirement requires a repository key")
        raw = json.dumps({"ref": ref.to_dict(), "catalog": _b64(catalog_blob)},
                         separators=(",", ":")).encode()
        nonce = os.urandom(12)
        return RETIREMENT_MAGIC + nonce + AESGCM(self.key).encrypt(nonce, raw, RETIREMENT_MAGIC)

    def decode_retirement(self, blob: bytes) -> tuple[ObjectRef, bytes]:
        if self.key is None or not blob.startswith(RETIREMENT_MAGIC):
            raise IntegrityError("catalog retirement authentication failed")
        offset = len(RETIREMENT_MAGIC)
        try:
            raw = AESGCM(self.key).decrypt(blob[offset:offset + 12], blob[offset + 12:], RETIREMENT_MAGIC)
            payload = json.loads(raw)
            ref = ObjectRef.from_dict(payload["ref"])
            ref.validate()
            return ref, _unb64(payload["catalog"])
        except Exception as exc:  # noqa: BLE001 - normalize AEAD and parsing failures
            raise IntegrityError("catalog retirement authentication failed") from exc


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    op: str
    path: bytes
    entry: dict[str, Any] | None = None

    def to_json(self) -> str:
        return json.dumps(
            {
                "op": self.op,
                "path": _b64(self.path),
                "entry": self.entry,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, line: str) -> ManifestEntry:
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            raise IntegrityError("manifest line is not valid JSON") from exc
        op = str(payload.get("op", ""))
        if op not in {"UPSERT", "DELETE"}:
            raise IntegrityError(f"invalid manifest op {op!r}")
        entry = payload.get("entry")
        if op == "UPSERT" and not isinstance(entry, dict):
            raise IntegrityError("manifest UPSERT is missing entry data")
        if op == "DELETE" and entry is not None:
            raise IntegrityError("manifest DELETE must not carry entry data")
        return cls(op=op, path=_unb64(str(payload["path"])), entry=entry)


@dataclass(frozen=True, slots=True)
class ManifestInfo:
    path: Path
    size: int
    sha256: str
    entry_count: int


class ManifestWriter:
    """Stream a snapshot delta/full view to a gzip JSONL file."""

    def __init__(
        self,
        path: str | Path,
        *,
        repo_id: str,
        snapshot_id: str,
        snapshot_type: str,
        parent_snapshot_id: str | None,
        source_snapshot_guid: str,
        source_created_at_ns: int,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._raw = self.path.open("wb")
        self._gzip = gzip.GzipFile(
            filename="", mode="wb", fileobj=self._raw, mtime=0
        )
        self._hash = hashlib.sha256()
        self._count = 0
        self._closed = False
        header = {
            "format": MANIFEST_HEADER,
            "version": MANIFEST_FORMAT_VERSION,
            "repo_id": repo_id,
            "snapshot_id": snapshot_id,
            "snapshot_type": snapshot_type,
            "parent_snapshot_id": parent_snapshot_id,
            "source_snapshot_guid": source_snapshot_guid,
            "source_created_at_ns": int(source_created_at_ns),
        }
        self._write_line(json.dumps(header, sort_keys=True, separators=(",", ":")))

    def _write_line(self, line: str) -> None:
        data = (line + "\n").encode("utf-8")
        self._hash.update(data)
        self._gzip.write(data)

    def write(self, entry: ManifestEntry) -> None:
        if self._closed:
            raise RuntimeError("manifest writer is closed")
        self._write_line(entry.to_json())
        self._count += 1

    def write_many(self, entries: Iterable[ManifestEntry]) -> None:
        for entry in entries:
            self.write(entry)

    def close(self) -> ManifestInfo:
        if not self._closed:
            footer = json.dumps(
                {
                    "end": True,
                    "count": self._count,
                    "sha256": self._hash.hexdigest(),
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            self._gzip.write((footer + "\n").encode("utf-8"))
            self._gzip.close()
            self._raw.flush()
            os.fsync(self._raw.fileno())
            self._raw.close()
            self._closed = True
        return ManifestInfo(
            path=self.path,
            size=self.path.stat().st_size,
            sha256=self._hash.hexdigest(),
            entry_count=self._count,
        )

    def __enter__(self) -> ManifestWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class ManifestHeader:
    repo_id: str
    snapshot_id: str
    snapshot_type: str
    parent_snapshot_id: str | None
    source_snapshot_guid: str
    source_created_at_ns: int


class ManifestReader:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._raw = self.path.open("rb")
        self._gzip = gzip.GzipFile(fileobj=self._raw, mode="rb")
        self._hash = hashlib.sha256()
        self._count = 0
        self.header: ManifestHeader | None = None
        self._footer: dict[str, Any] | None = None

    def _readline(self) -> str:
        line = self._gzip.readline()
        if not line:
            return ""
        return line.decode("utf-8")

    def read_header(self) -> ManifestHeader:
        line = self._readline()
        if not line:
            raise IntegrityError("manifest is empty")
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            raise IntegrityError("manifest header is malformed") from exc
        if payload.get("format") != MANIFEST_HEADER:
            raise IntegrityError("manifest header format is not recognized")
        if int(payload.get("version", 0)) != MANIFEST_FORMAT_VERSION:
            raise IntegrityError("manifest version is not supported")
        self._hash.update(line.encode("utf-8"))
        self.header = ManifestHeader(
            repo_id=str(payload["repo_id"]),
            snapshot_id=str(payload["snapshot_id"]),
            snapshot_type=str(payload["snapshot_type"]),
            parent_snapshot_id=payload.get("parent_snapshot_id"),
            source_snapshot_guid=str(payload.get("source_snapshot_guid", "")),
            source_created_at_ns=int(payload.get("source_created_at_ns", 0)),
        )
        return self.header

    def __iter__(self) -> Iterator[ManifestEntry]:
        if self.header is None:
            self.read_header()
        while True:
            line = self._readline()
            if not line:
                raise IntegrityError("manifest is truncated (missing footer)")
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                entry = ManifestEntry.from_json(line)
                self._hash.update(line.encode("utf-8"))
                self._count += 1
                yield entry
                continue
            if isinstance(payload, dict) and payload.get("end") is True:
                self._footer = payload
                break
            entry = ManifestEntry.from_json(line)
            self._hash.update(line.encode("utf-8"))
            self._count += 1
            yield entry
        self._verify_footer()

    def _verify_footer(self) -> None:
        assert self._footer is not None
        if int(self._footer.get("count", -1)) != self._count:
            raise IntegrityError("manifest entry count does not match the footer")
        if str(self._footer.get("sha256", "")) != self._hash.hexdigest():
            raise IntegrityError("manifest digest does not match the footer")
        if self._readline():
            raise IntegrityError("manifest has trailing data")

    def close(self) -> None:
        self._gzip.close()
        self._raw.close()

    def __enter__(self) -> ManifestReader:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def entry_to_dict(version: Any) -> dict[str, Any]:
    """Serialize an ``IndexStore.EntryVersion`` without importing it."""
    return {
        "entry_version_id": version.entry_version_id,
        "entry_type": version.entry_type,
        "content_id": version.content_id,
        "link_target": _b64(version.link_target) if version.link_target is not None else None,
        "mode": int(version.mode),
        "uid": int(version.uid),
        "gid": int(version.gid),
        "acl_type": version.acl_type,
        "acl_blob": _b64(version.acl_blob) if version.acl_blob is not None else None,
        "birthtime_ns": version.birthtime_ns,
        "mtime_ns": version.mtime_ns,
        "ctime_ns": version.ctime_ns,
        "inode": version.inode,
        "nlink": version.nlink,
    }

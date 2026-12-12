"""Remote snapshot publication, retention/merge and garbage collection.

The remote catalog is the commit record.  A publication uploads

1. manifests for new recovery points,
2. an encrypted SQLite consistency copy,
3. the catalog that references them,

and only then switches the local index.  Merging evicts recovery points from
the chain head, rewrites the new head as a full (BASE) manifest, and publishes
a new catalog generation from a candidate index; the live index is switched
only after the catalog is verified.  Deletion always uses the documented
asynchronous 115 delete API and a second, independent confirmation step.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from app.cloud115.errors import RemoteNotFoundError
from app.config import RetentionSettings
from app.core.contracts import ObjectStorage, RemoteFileInfo
from app.database.index import EntryVersion, IndexStore, ObjectRecord, SnapshotRecord
from app.database.ledger import (
    CatalogCommit,
    GcCandidate,
    LedgerStore,
)
from app.database.manager import Database
from app.database.schema import (
    GcState,
    PublishState,
    SnapshotType,
    SwitchState,
)
from app.errors import (
    BlockedError,
    ConflictError,
    IntegrityError,
    NotFoundError,
    RateLimitedError,
    RemoteWriteUncertainError,
    ValidationError,
)
from app.snapshot.catalog import (
    Catalog,
    CatalogCodec,
    CatalogSnapshot,
    ManifestEntry,
    ManifestInfo,
    ManifestReader,
    ManifestWriter,
    ObjectRef,
    entry_to_dict,
)
from app.snapshot.layout import (
    RemoteLayout,
    catalog_name,
    database_backup_name,
    manifest_name,
    object_name,
    object_shard,
    parse_catalog_generation,
    retirement_name,
)
from app.snapshot.stream import (
    EncryptedPayloadSource,
    decrypt_file,
)
from app.utils.atomic import FileLock
from app.utils.streams import FilePayloadSource
from app.utils.time import utc_now_ns

logger = logging.getLogger(__name__)

CATALOG_OBJECT_PREFIX = "catalog:"
DB_BACKUP_OBJECT_PREFIX = "dbbackup:"
MANIFEST_SUFFIX = ".bin"
CATALOG_HEAD_CONFIG = "authenticated_catalog_head"


def repository_lock_path(ledger: LedgerStore) -> Path:
    return ledger.db.path.with_name(f"{ledger.db.path.name}.remote.lock")


class DeletionVerdict:
    EXISTS = "EXISTS"
    ABSENT = "ABSENT"
    UNKNOWN = "UNKNOWN"


class StrictDeletionVerifier:
    """Confirm deletion only with two independent pieces of evidence.

    A by-ID lookup that reports "not found" plus the ID being absent from a
    completely paginated parent listing is required.  A single list miss, a
    permission error or a transient query failure is ``UNKNOWN``.
    """

    def confirm(
        self,
        storage: ObjectStorage,
        *,
        parent_id: str,
        file_id: str,
    ) -> str:
        by_id_exists: bool | None
        try:
            storage.get_info(file_id)
            by_id_exists = True
        except (NotFoundError, RemoteNotFoundError):
            by_id_exists = False
        except Exception:  # noqa: BLE001 - any other lookup failure is unknown
            return DeletionVerdict.UNKNOWN
        if by_id_exists:
            return DeletionVerdict.EXISTS
        try:
            entries = storage.list_folder(parent_id)
        except Exception:  # noqa: BLE001
            return DeletionVerdict.UNKNOWN
        if any(entry.file_id == file_id for entry in entries):
            return DeletionVerdict.EXISTS
        return DeletionVerdict.ABSENT


@dataclass(frozen=True, slots=True)
class LoadedCatalog:
    catalog: Catalog
    info: RemoteFileInfo
    sha1: str
    size: int
    digest: str

    @property
    def generation(self) -> int:
        return self.catalog.generation


@dataclass(frozen=True, slots=True)
class RetentionPlan:
    input_generation: int
    max_snapshots: int | None
    retained_ids: tuple[str, ...]
    evicted_ids: tuple[str, ...]

    @property
    def needs_compaction(self) -> bool:
        return bool(self.evicted_ids)


@dataclass(frozen=True, slots=True)
class CompactionResult:
    performed: bool
    generation: int
    previous_generation: int
    retained_ids: tuple[str, ...]
    evicted_ids: tuple[str, ...]
    catalog_sha1: str = ""
    gc_enqueued: int = 0


@dataclass(frozen=True, slots=True)
class GcReport:
    examined: int
    deleted: int
    waiting: int
    blocked: int
    skipped: int
    errors: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return self.blocked == 0 and not self.errors


@dataclass(frozen=True, slots=True)
class RemoteStatus:
    generation: int
    commit_id: str
    created_at_ns: int
    recovery_points: int
    max_remote_snapshots: int | None
    sqlite_backup_size: int
    catalog_sha1: str
    catalog_file_id: str
    snapshots: tuple[CatalogSnapshot, ...]


class RemoteSnapshotService:
    def __init__(
        self,
        *,
        repo_id: str,
        storage: ObjectStorage,
        ledger: LedgerStore,
        index: IndexStore,
        layout: RemoteLayout,
        work_dir: str | Path,
        retention: RetentionSettings | None = None,
        codec: CatalogCodec | None = None,
        deletion_verifier: StrictDeletionVerifier | None = None,
        lock_path: str | Path | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
        fault_hook: Callable[[str], None] | None = None,
    ) -> None:
        self.repo_id = repo_id
        self.storage = storage
        self.ledger = ledger
        self.index = index
        self.layout = layout
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.retention = retention or RetentionSettings()
        self.codec = codec or CatalogCodec(None)
        self.verifier = deletion_verifier or StrictDeletionVerifier()
        self.lock_path = (
            Path(lock_path) if lock_path else
            repository_lock_path(ledger)
        )
        self._clock = clock or (lambda: utc_now_ns() / 1_000_000_000)
        self._sleep = sleep or (lambda _seconds: None)
        self._fault_hook = fault_hook

    # ------------------------------------------------------------- clock/util
    def _now_ns(self) -> int:
        return int(self._clock() * 1_000_000_000)

    def _lock(self, timeout: float = 30.0) -> FileLock:
        return FileLock(self.lock_path, timeout=timeout)

    def _fault(self, point: str) -> None:
        if self._fault_hook is not None:
            self._fault_hook(point)

    def _max_snapshots(self) -> int | None:
        value = self.ledger.max_remote_snapshots()
        if value is None:
            value = self.retention.max_remote_snapshots
        return value

    # ---------------------------------------------------------- remote state
    def _require_key(self) -> bytes:
        key = self.codec.key
        if key is None:
            raise BlockedError("remote snapshot operations require a repository key")
        return key

    @staticmethod
    def _list_catalog_entries(storage: ObjectStorage, layout: RemoteLayout) -> list[RemoteFileInfo]:
        entries: dict[int, RemoteFileInfo] = {}
        file_ids: set[str] = set()
        for entry in storage.list_folder(layout.catalogs_id):
            generation = parse_catalog_generation(entry.name)
            if generation is None:
                continue
            if (
                entry.is_folder or not entry.file_id or entry.file_id in file_ids
                or entry.parent_id != layout.catalogs_id
                or generation < 1 or entry.name != catalog_name(generation)
                or generation in entries
            ):
                raise IntegrityError("remote catalog listing contains an ambiguous identity")
            entries[generation] = entry
            file_ids.add(entry.file_id)
        return [entries[generation] for generation in sorted(entries)]

    def list_remote_catalogs(self) -> list[RemoteFileInfo]:
        return self._list_catalog_entries(self.storage, self.layout)

    @classmethod
    def discover_layout(
        cls, *, storage: ObjectStorage, root_id: str, codec: CatalogCodec,
    ) -> RemoteLayout:
        """Resolve the repository identity from the newest visible authenticated commit."""
        if codec.key is None:
            raise BlockedError("remote snapshot operations require a repository key")
        layout = RemoteLayout.discover(storage=storage, root_id=root_id)
        entries = cls._list_catalog_entries(storage, layout)
        if not entries:
            raise NotFoundError("no committed catalog is visible at the repository locator")
        selected = entries[-1]
        blob = cls._read_catalog_bytes(storage, selected)
        catalog = codec.decode(blob)
        if (catalog.layout_ids != layout.identity()
                or catalog.generation != parse_catalog_generation(selected.name)):
            raise IntegrityError("catalog does not authenticate the discovered repository layout")
        return replace(layout, repo_id=catalog.repo_id, discovery_head=(
            catalog.generation, catalog.commit_id, hashlib.sha256(blob).hexdigest(),
        ))

    def load_catalog(self, generation: int | None = None) -> LoadedCatalog | None:
        self._require_key()
        catalogs = self.list_remote_catalogs()
        if generation is not None:
            for selected in catalogs:
                if selected.name == catalog_name(generation):
                    return self._load_catalog_entry(selected)
            return None
        observed = self._get_observed_head()
        loaded = self._load_catalog_head(catalogs)
        if loaded is not None and (observed is None or loaded.generation > observed[0]):
            self._remember_observed_head(loaded, observed)
        return loaded

    def _load_catalog_head(self, catalogs: Sequence[RemoteFileInfo]) -> LoadedCatalog | None:
        observed = self._get_observed_head()
        meta = self.index.meta()
        published = self.ledger.latest_commit(published_only=True)
        discovered = self.layout.discovery_head
        floor = max(
            meta.generation, published.generation if published else 0,
            observed[0] if observed else 0,
            discovered[0] if discovered else 0,
        )
        remote_generation = parse_catalog_generation(catalogs[-1].name) if catalogs else 0
        assert remote_generation is not None
        if remote_generation < floor:
            raise BlockedError(
                f"remote catalog head {remote_generation} is below trusted generation {floor}; "
                "possible rollback or incomplete listing"
            )
        if not catalogs:
            if self._retirement_entries():
                raise BlockedError("retirement history exists but no active catalog is visible")
            return None
        loaded = self._load_catalog_entry(catalogs[-1])
        by_name = {entry.name: entry for entry in catalogs}
        ancestor = loaded
        while floor and ancestor.generation > floor:
            prev = ancestor.catalog.prev_catalog
            expected_name = catalog_name(ancestor.generation - 1)
            entry = by_name.get(expected_name)
            if prev is None:
                raise BlockedError("cannot authenticate remote catalog ancestry to the trusted head")
            if entry is None:
                checkpoints = self._retirement_entries()
                retired = checkpoints.get(ancestor.generation - 1)
                if retired is None:
                    raise BlockedError("cannot authenticate remote catalog ancestry to the trusted head")
                ancestor = self._load_retirement(retired, prev)
            else:
                ancestor = self._load_catalog_entry(entry)
            if not _same_object_ref(_catalog_ref(ancestor), prev):
                raise BlockedError("remote catalog predecessor identity does not match")
        if ancestor.generation == meta.generation and ancestor.catalog.commit_id != meta.commit_id:
            raise BlockedError("remote catalog commit does not match the trusted local index")
        if published and ancestor.generation == published.generation and ancestor.catalog.commit_id != published.commit_id:
            raise BlockedError("remote catalog commit does not match the published ledger commit")
        if observed and ancestor.generation == observed[0] and (
            ancestor.catalog.commit_id != observed[1] or ancestor.digest != observed[2]
        ):
            raise BlockedError("remote catalog commit does not match the last authenticated head")
        if discovered and ancestor.generation == discovered[0] and (
            ancestor.catalog.commit_id != discovered[1] or ancestor.digest != discovered[2]
        ):
            raise BlockedError("remote catalog changed since repository discovery")
        return loaded

    def _retirement_entries(self) -> dict[int, RemoteFileInfo]:
        entries: dict[int, RemoteFileInfo] = {}
        ids: set[str] = set()
        for entry in self.storage.list_folder(self.layout.catalogs_id):
            stem, sep, suffix = entry.name.rpartition(".")
            if not sep or suffix != "retired" or not stem.isascii() or not stem.isdigit():
                continue
            generation = int(stem)
            if (generation < 1 or generation in entries or entry.name != retirement_name(generation)
                    or entry.is_folder or not entry.file_id or entry.file_id in ids
                    or entry.parent_id != self.layout.catalogs_id):
                raise IntegrityError("remote retirement listing contains an ambiguous identity")
            entries[generation] = entry
            ids.add(entry.file_id)
        return entries

    def _load_retirement(self, entry: RemoteFileInfo, expected: ObjectRef) -> LoadedCatalog:
        blob = self._read_catalog_bytes(self.storage, entry)
        identity, catalog_blob = self.codec.decode_retirement(blob)
        if (entry.name != retirement_name(int(expected.object_id.split(":")[1]))
                or not _same_object_ref(identity, expected)
                or len(catalog_blob) != expected.size):
            raise IntegrityError("retirement proof does not match the linked predecessor")
        original = replace(entry, file_id=identity.remote_file_id, name=identity.remote_name,
                           size=identity.size, sha1=identity.sha1)
        loaded = self._decode_catalog_entry(original, catalog_blob)
        if not _same_object_ref(_catalog_ref(loaded), expected):
            raise IntegrityError("retirement proof does not bind the predecessor bytes")
        return loaded

    def _authorize_retirement(self, ref: ObjectRef) -> None:
        generation = int(ref.object_id.split(":")[1])
        checkpoints = self._retirement_entries()
        if (entry := checkpoints.get(generation)) is None:
            original = self.storage.get_info(ref.remote_file_id)
            blob = self._read_catalog_bytes(self.storage, original)
            if not _same_object_ref(_catalog_ref(self._decode_catalog_entry(original, blob)), ref):
                raise BlockedError("cannot authorize retirement of a different catalog")
            encoded = self.codec.encode_retirement(ref, blob)
            name = retirement_name(generation)
            digest = hashlib.sha1(encoded, usedforsecurity=False).hexdigest().upper()
            self.storage.upload_bytes(self.layout.catalogs_id, name, encoded, expected_sha1=digest)
            entry = self._retirement_entries().get(generation)
            if entry is None:
                raise BlockedError("catalog retirement proof is not durably visible")
        self._load_retirement(entry, ref)

    def _linked_history(
        self, head: LoadedCatalog, catalogs: Sequence[RemoteFileInfo],
        checkpoints: dict[int, RemoteFileInfo],
    ) -> tuple[list[LoadedCatalog], dict[int, ObjectRef], bool]:
        """Return the authenticated chain and explicit predecessor identities."""
        if any(generation >= head.generation for generation in checkpoints):
            raise BlockedError("a visible retirement proof requires a newer catalog head")
        by_name = {entry.name: entry for entry in catalogs}
        history = [head]
        links: dict[int, ObjectRef] = {}
        while history[-1].generation > 1:
            child = history[-1]
            generation = child.generation - 1
            ref = child.catalog.prev_catalog
            assert ref is not None  # Catalog validation requires this.
            name = catalog_name(generation)
            if (ref.object_id != f"{CATALOG_OBJECT_PREFIX}{generation}"
                    or ref.remote_name != name or ref.remote_parent_id != self.layout.catalogs_id):
                raise IntegrityError("catalog predecessor has an invalid repository identity")
            links[generation] = ref
            entry = by_name.get(name)
            proof = checkpoints.get(generation)
            if entry is None and proof is None:
                return history, links, False
            if proof is not None:
                checkpoint = self._load_retirement(proof, ref)
            if entry is not None:
                ancestor = self._load_catalog_entry(entry)
                if not _same_object_ref(_catalog_ref(ancestor), ref):
                    raise BlockedError("visible catalog predecessor does not match authenticated history")
            else:
                ancestor = checkpoint
            history.append(ancestor)
        return history, links, True

    def _get_observed_head(self, *, conn=None) -> tuple[int, str, str] | None:
        missing = object()
        # Distinguish a corrupt JSON row from a never-initialized anchor.
        value = self.ledger.get_config(CATALOG_HEAD_CONFIG, missing, conn=conn, strict=True)
        if value is missing:
            return None
        if (
            not isinstance(value, list) or len(value) != 3
            or not isinstance(value[0], int) or value[0] < 1
            or not isinstance(value[1], str) or not value[1]
            or not isinstance(value[2], str) or len(value[2]) != 64
        ):
            raise BlockedError("trusted catalog head anchor is malformed")
        return value[0], value[1], value[2]

    def _remember_observed_head(
        self, loaded: LoadedCatalog, observed: tuple[int, str, str] | None,
    ) -> None:
        new = (loaded.generation, loaded.catalog.commit_id, loaded.digest)
        # An unchanged read need not take the SQLite writer lock.
        if new == observed:
            if self._get_observed_head() != observed:
                raise BlockedError("trusted catalog head changed during authentication; retry")
            return
        with self.ledger.db.transaction() as conn:
            actual = self._get_observed_head(conn=conn)
            if actual != observed and actual != new:
                raise BlockedError("trusted catalog head changed during authentication; retry")
            if actual != new:
                self.ledger.set_config(CATALOG_HEAD_CONFIG, new, conn=conn)

    @staticmethod
    def _read_catalog_bytes(storage: ObjectStorage, selected: RemoteFileInfo) -> bytes:
        info = storage.get_info(selected.file_id)
        if (not selected.sha1 or selected.size <= 0 or info.file_id != selected.file_id
                or info.name != selected.name or info.parent_id != selected.parent_id
                or info.is_folder or not info.matches(size=selected.size, sha1=selected.sha1)):
            raise IntegrityError("catalog identity does not match by ID and listing")
        blob = storage.download_bytes(
            selected.file_id,
            expected_size=selected.size or None,
            expected_sha1=selected.sha1 or None,
        )
        digest = hashlib.sha1(blob, usedforsecurity=False).hexdigest().upper()
        if selected.sha1 and digest != selected.sha1.upper():
            raise IntegrityError("catalog object SHA1 does not match the listing")
        if selected.size and len(blob) != selected.size:
            raise IntegrityError("catalog object size does not match the listing")
        return blob

    def _load_catalog_entry(self, selected: RemoteFileInfo) -> LoadedCatalog:
        return self._decode_catalog_entry(selected, self._read_catalog_bytes(self.storage, selected))

    def _decode_catalog_entry(self, selected: RemoteFileInfo, blob: bytes) -> LoadedCatalog:
        digest = hashlib.sha1(blob, usedforsecurity=False).hexdigest().upper()
        strong_digest = hashlib.sha256(blob).hexdigest()
        catalog = self.codec.decode(blob)
        if catalog.repo_id != self.repo_id or catalog.layout_ids != self.layout.identity():
            raise IntegrityError("catalog belongs to a different repository")
        expected_generation = parse_catalog_generation(selected.name)
        if expected_generation is not None and catalog.generation != expected_generation:
            raise IntegrityError(
                "catalog generation does not match the remote object name"
            )
        known = self.ledger.commit_by_generation(catalog.generation)
        if known is not None and (
            known.commit_id != catalog.commit_id
            or (known.catalog_sha1 and known.catalog_sha1.upper() != digest)
            or (known.catalog_digest and known.catalog_digest.lower() != strong_digest)
        ):
            raise BlockedError(
                f"catalog generation {catalog.generation} was replaced or "
                "rolled back; repository is read-only pending confirmation"
            )
        return LoadedCatalog(
            catalog=catalog,
            info=selected,
            sha1=digest,
            size=len(blob),
            digest=strong_digest,
        )

    def _require_mutation_head(self, loaded: LoadedCatalog | None) -> None:
        generation = loaded.generation if loaded else 0
        latest = self.ledger.latest_commit()
        if latest and (
            latest.generation > generation
            or latest.publish_state != PublishState.PUBLISHED
            or latest.index_switch_state != SwitchState.SWITCHED
        ):
            raise BlockedError("unreconciled catalog commit; refusing remote mutation")
        meta = self.index.meta()
        if meta.generation != generation or meta.commit_id != (loaded.catalog.commit_id if loaded else None):
            raise BlockedError("local index does not match the authenticated catalog head")

    def _verify_index_snapshots(
        self, index: IndexStore, loaded: LoadedCatalog, *, expected_extra: tuple[str, ...] = ()
    ) -> None:
        local = index.list_snapshots()
        if tuple(item.snapshot_id for item in local) != loaded.catalog.snapshot_ids + expected_extra:
            raise BlockedError("local recovery points do not match the authenticated catalog")
        for record, item in zip(local, loaded.catalog.snapshots):
            if (
                record.commit_order != item.commit_order
                or record.snapshot_type != item.snapshot_type
                or record.parent_snapshot_id != item.parent_snapshot_id
                or record.source_snapshot_guid != item.source_snapshot_guid
                or record.source_created_at_ns != item.source_created_at_ns
                or not _same_object_ref(self._manifest_ref(index, record), item.manifest)
            ):
                raise BlockedError("local snapshot or manifest does not match the authenticated catalog")

    def preflight_publish(self) -> LoadedCatalog | None:
        """Fail before uploading metadata/data if the remote/local head is unknown."""
        self._require_key()
        self.layout.verify(self.storage)
        loaded = self.load_catalog()
        self._require_mutation_head(loaded)
        if loaded:
            ok, reason = self.verify_catalog_copy(loaded)
            if not ok:
                raise BlockedError(f"current SQLite backup is not verified: {reason}")
        return loaded

    def status(self) -> RemoteStatus | None:
        loaded = self.load_catalog()
        if loaded is None:
            return None
        return RemoteStatus(
            generation=loaded.catalog.generation,
            commit_id=loaded.catalog.commit_id,
            created_at_ns=loaded.catalog.created_at_ns,
            recovery_points=len(loaded.catalog.snapshots),
            max_remote_snapshots=self._max_snapshots(),
            sqlite_backup_size=loaded.catalog.sqlite_backup.size,
            catalog_sha1=loaded.sha1,
            catalog_file_id=loaded.info.file_id,
            snapshots=loaded.catalog.snapshots,
        )

    def list_recovery_points(self) -> list[CatalogSnapshot]:
        loaded = self.load_catalog()
        return list(loaded.catalog.snapshots) if loaded else []

    def plan_retention(self, max_snapshots: int | None = None) -> RetentionPlan:
        if max_snapshots is None:
            max_snapshots = self._max_snapshots()
        loaded = self.load_catalog()
        if loaded is None:
            return RetentionPlan(0, max_snapshots, (), ())
        snapshots = loaded.catalog.snapshots
        if max_snapshots is None or len(snapshots) <= max_snapshots:
            return RetentionPlan(
                loaded.catalog.generation,
                max_snapshots,
                tuple(item.snapshot_id for item in snapshots),
                (),
            )
        evict_count = len(snapshots) - max_snapshots
        evicted = snapshots[:evict_count]
        retained = snapshots[evict_count:]
        return RetentionPlan(
            input_generation=loaded.catalog.generation,
            max_snapshots=max_snapshots,
            retained_ids=tuple(item.snapshot_id for item in retained),
            evicted_ids=tuple(item.snapshot_id for item in evicted),
        )

    # ------------------------------------------------------------- manifests
    def _manifest_entries(
        self, index: IndexStore, snapshot: SnapshotRecord
    ) -> Iterator[ManifestEntry]:
        if snapshot.snapshot_type == SnapshotType.BASE:
            for entry in index.view_entries(snapshot.snapshot_id):
                yield ManifestEntry(
                    op="UPSERT", path=entry.path, entry=entry_to_dict(entry.version)
                )
            return
        connection = index.db.connection
        rows = connection.execute(
            "SELECT p.relative_path AS relative_path, se.op AS op, "
            "ev.entry_version_id, ev.path_id, ev.entry_type, ev.content_id, "
            "ev.link_target, ev.mode, ev.uid, ev.gid, ev.acl_type, ev.acl_blob, "
            "ev.birthtime_ns, ev.mtime_ns, ev.ctime_ns, ev.inode, ev.nlink "
            "FROM snapshot_entries se "
            "JOIN paths p ON p.path_id = se.path_id "
            "LEFT JOIN entry_versions ev ON ev.entry_version_id = se.entry_version_id "
            "WHERE se.snapshot_id = ? ORDER BY p.relative_path",
            (snapshot.snapshot_id,),
        )
        for row in rows:
            path = bytes(row["relative_path"])
            if str(row["op"]) == "DELETE":
                yield ManifestEntry(op="DELETE", path=path)
                continue
            version = EntryVersion(
                entry_version_id=str(row["entry_version_id"]),
                path_id=int(row["path_id"]),
                entry_type=str(row["entry_type"]),
                content_id=row["content_id"],
                link_target=row["link_target"],
                mode=int(row["mode"]),
                uid=int(row["uid"]),
                gid=int(row["gid"]),
                acl_type=str(row["acl_type"]),
                acl_blob=row["acl_blob"],
                birthtime_ns=row["birthtime_ns"],
                mtime_ns=row["mtime_ns"],
                ctime_ns=row["ctime_ns"],
                inode=row["inode"],
                nlink=row["nlink"],
            )
            yield ManifestEntry(
                op="UPSERT", path=path, entry=entry_to_dict(version)
            )

    def _write_manifest(
        self, index: IndexStore, snapshot: SnapshotRecord, path: Path
    ) -> ManifestInfo:
        with ManifestWriter(
            path,
            repo_id=self.repo_id,
            snapshot_id=snapshot.snapshot_id,
            snapshot_type=snapshot.snapshot_type,
            parent_snapshot_id=snapshot.parent_snapshot_id,
            source_snapshot_guid=snapshot.source_snapshot_guid,
            source_created_at_ns=snapshot.source_created_at_ns,
        ) as writer:
            writer.write_many(self._manifest_entries(index, snapshot))
        return writer.close()

    def _manifest_ref(
        self, index: IndexStore, snapshot: SnapshotRecord
    ) -> ObjectRef:
        if snapshot.manifest_root_object_id:
            record = index.get_object(snapshot.manifest_root_object_id)
            if record is None:
                raise IntegrityError(
                    f"snapshot {snapshot.snapshot_id} references an unknown manifest "
                    f"object {snapshot.manifest_root_object_id}"
                )
            return _index_object_ref(record)
        raise IntegrityError(
            f"snapshot {snapshot.snapshot_id} has no manifest; build it first"
        )

    def ensure_manifest(
        self,
        index: IndexStore,
        snapshot_id: str,
        *,
        force: bool = False,
    ) -> ObjectRef:
        self._require_key()
        snapshot = index.get_snapshot(snapshot_id)
        if snapshot is None:
            raise NotFoundError(f"snapshot not found: {snapshot_id}")
        if snapshot.manifest_root_object_id and not force:
            return self._manifest_ref(index, snapshot)
        manifest_id = uuid.uuid4().hex
        temp_path = self.work_dir / f"manifest-{manifest_id}.jsonl.gz"
        try:
            self._write_manifest(index, snapshot, temp_path)
            folder_id = self.layout.manifest_folder(self.storage, manifest_id)
            uploaded, size, sha1, sha256 = self._upload_local_file(
                folder_id,
                manifest_name(manifest_id),
                temp_path,
                kind="MANIFEST",
            )
            if not uploaded.matches(size=size, sha1=sha1):
                raise IntegrityError("uploaded manifest identity mismatch")
            object_id = manifest_id
            index.upsert_objects(
                [
                    _object_record(
                        object_id=object_id,
                        kind="MANIFEST",
                        remote=uploaded,
                        size=size,
                        sha1=sha1,
                        sha256=sha256,
                    )
                ]
            )
            index.set_snapshot_type(
                snapshot.snapshot_id,
                snapshot.snapshot_type,
                snapshot.parent_snapshot_id,
                object_id,
            )
            return ObjectRef(
                object_id=object_id,
                remote_file_id=uploaded.file_id,
                remote_parent_id=uploaded.parent_id,
                remote_name=uploaded.name,
                size=size,
                sha1=sha1,
                pick_code=uploaded.pick_code,
                kind="MANIFEST",
                sha256=sha256,
            )
        finally:
            with contextlib.suppress(FileNotFoundError):
                temp_path.unlink()

    # -------------------------------------------------------------- publish
    def _catalog_snapshot(
        self, index: IndexStore, snapshot: SnapshotRecord, *, force_manifest: bool = False
    ) -> CatalogSnapshot:
        ref = (
            self.ensure_manifest(index, snapshot.snapshot_id, force=True)
            if force_manifest or not snapshot.manifest_root_object_id
            else self._manifest_ref(index, snapshot)
        )
        return CatalogSnapshot(
            snapshot_id=snapshot.snapshot_id,
            commit_order=snapshot.commit_order,
            snapshot_type=snapshot.snapshot_type,
            source_snapshot_guid=snapshot.source_snapshot_guid,
            source_created_at_ns=snapshot.source_created_at_ns,
            parent_snapshot_id=snapshot.parent_snapshot_id,
            manifest=ref,
        )

    @staticmethod
    def _retired_objects(
        index: IndexStore, old_reachable: set[str], retained: Sequence[str],
    ) -> tuple[ObjectRef, ...]:
        retired = []
        for object_id in sorted(old_reachable - set(index.object_ids_for_snapshots(retained))):
            obj = index.get_object(object_id)
            if obj is None:
                raise IntegrityError("previously reachable object is missing from the candidate index")
            retired.append(_index_object_ref(obj))
        return tuple(retired)

    def _upload_sqlite_backup(
        self,
        index: IndexStore,
        *,
        generation: int,
        backup_id: str,
    ) -> tuple[ObjectRef, Path]:
        temp_path = self.work_dir / f"index-{generation}-{backup_id}.db"
        try:
            index.db.backup_to(temp_path)
            uploaded, size, sha1, sha256 = self._upload_local_file(
                self.layout.database_backups_id,
                database_backup_name(generation, backup_id),
                temp_path,
                kind="DATABASE_BACKUP",
            )
            if not uploaded.matches(size=size, sha1=sha1):
                raise IntegrityError("uploaded SQLite copy identity mismatch")
            return (
                ObjectRef(
                    object_id=backup_id,
                    remote_file_id=uploaded.file_id,
                    remote_parent_id=uploaded.parent_id,
                    remote_name=uploaded.name,
                    size=size,
                    sha1=sha1,
                    pick_code=uploaded.pick_code,
                    kind="DATABASE_BACKUP",
                    sha256=sha256,
                ),
                temp_path,
            )
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                temp_path.unlink()
            raise

    def _upload_local_file(
        self,
        parent_id: str,
        name: str,
        path: Path,
        *,
        kind: str,
    ) -> tuple[RemoteFileInfo, int, str, str]:
        """Upload an encrypted local metadata file."""
        key = self._require_key()
        source = EncryptedPayloadSource(
            _file_source(path),
            key,
            context=f"{self.repo_id}:{kind}".encode(),
        )
        size = 0
        strong = hashlib.sha256()
        digest = hashlib.sha1(usedforsecurity=False)
        prefix_digest = hashlib.sha1(usedforsecurity=False)
        for chunk in source.iter_range(0, source.size):
            if size < 128 * 1024:
                prefix_digest.update(chunk[:128 * 1024 - size])
            strong.update(chunk)
            digest.update(chunk)
            size += len(chunk)
        sha1 = digest.hexdigest().upper()
        uploaded = self.storage.upload_source(
            parent_id,
            name,
            source,
            sha1=sha1,
            prefix_sha1=prefix_digest.hexdigest().upper(),
            content_type="application/octet-stream",
        ).info
        if uploaded.parent_id != parent_id or uploaded.name != name or uploaded.is_folder:
            raise IntegrityError("uploaded metadata location does not match the target")
        return uploaded, size, sha1, strong.hexdigest()

    def _publish_catalog(
        self,
        index: IndexStore,
        *,
        catalog: Catalog,
        previous: LoadedCatalog | None,
        task_id: str | None,
        switch_callback: Callable[[], None] | None = None,
    ) -> LoadedCatalog:
        self._require_key()
        catalogs = self.list_remote_catalogs()
        # Recheck immediately before committing: candidate index metadata now
        # identifies the *new* catalog, so use the authenticated preflight head.
        observed = self._load_catalog_entry(catalogs[-1]) if catalogs else None
        if (observed is None) != (previous is None) or (
            observed is not None and previous is not None
            and (observed.info.file_id != previous.info.file_id or observed.digest != previous.digest)
        ):
            raise BlockedError("remote catalog head changed during publication")
        name = catalog_name(catalog.generation)
        self._fault("before_catalog_publish")
        encoded = self.codec.encode(catalog)
        sha1 = hashlib.sha1(encoded, usedforsecurity=False).hexdigest().upper()
        digest = hashlib.sha256(encoded).hexdigest()
        commit_id = catalog.commit_id
        commit = CatalogCommit(
            commit_id=commit_id,
            task_id=task_id,
            generation=catalog.generation,
            catalog_object_id=f"catalog:{catalog.generation}",
            catalog_sha1=sha1,
            catalog_digest=digest,
            sqlite_backup_object_id=catalog.sqlite_backup.object_id,
            publish_state=PublishState.PUBLISHING,
            index_switch_state=SwitchState.PENDING,
        )
        known = self.ledger.commit_by_generation(catalog.generation)
        if known is None:
            self.ledger.record_commit(commit)
        elif known.catalog_sha1 and known.catalog_sha1.upper() != sha1:
            raise BlockedError(
                f"catalog generation {catalog.generation} already exists with a "
                "different digest"
            )
        self._fault("after_commit_intent")
        try:
            info = self.storage.upload_bytes(
                self.layout.catalogs_id,
                name,
                encoded,
                expected_sha1=sha1,
            )
        except RateLimitedError:
            # Upload or its verification may already have succeeded. Preserve
            # the commit intent and defer reconciliation until after cooldown.
            self.ledger.update_commit(commit_id, publish_state=PublishState.UNCERTAIN)
            raise
        except Exception as exc:  # noqa: BLE001 - reconcile unknown writes
            reconciled = self._reconcile_catalog_upload(name=name, expected_sha1=sha1)
            if reconciled is None:
                self.ledger.update_commit(commit_id, publish_state=PublishState.UNCERTAIN)
                raise RemoteWriteUncertainError("catalog upload outcome is unknown") from exc
            info = reconciled
        # Authenticate the published bytes again before declaring success.
        entries = self.list_remote_catalogs()
        if not entries or entries[-1].file_id != info.file_id or entries[-1].name != name:
            raise BlockedError("published catalog head could not be confirmed")
        loaded = self._load_catalog_entry(entries[-1])
        if loaded.digest != digest:
            raise IntegrityError("published catalog failed identity verification")
        self.ledger.update_commit(
            commit_id,
            catalog_object_id=f"catalog:{catalog.generation}",
            catalog_sha1=sha1,
            catalog_digest=digest,
            publish_state=PublishState.PUBLISHED,
        )
        self._remember_observed_head(loaded, self._get_observed_head())
        self.layout.save(self.ledger)
        self._fault("after_catalog_published")
        index.update_meta(
            generation=catalog.generation,
            commit_id=catalog.commit_id,
            baseline_snapshot_id=(
                catalog.snapshots[-1].snapshot_id if catalog.snapshots else None
            ),
        )
        if switch_callback is not None:
            switch_callback()
        self._fault("after_switch")
        self.ledger.update_commit(
            commit_id,
            publish_state=PublishState.PUBLISHED,
            index_switch_state=SwitchState.SWITCHED,
        )
        return loaded

    def _reconcile_catalog_upload(
        self, *, name: str, expected_sha1: str
    ) -> RemoteFileInfo | None:
        for attempt in range(4):
            for entry in self.list_remote_catalogs():
                if entry.name != name:
                    continue
                try:
                    blob = self.storage.download_bytes(
                        entry.file_id,
                        expected_size=entry.size or None,
                        expected_sha1=expected_sha1 if entry.sha1 else None,
                    )
                except RateLimitedError:
                    raise
                except Exception:  # noqa: BLE001 - object may still be inconsistent
                    continue
                actual = hashlib.sha1(blob, usedforsecurity=False).hexdigest().upper()
                if actual == expected_sha1:
                    return entry
            self._sleep(0.2 * (attempt + 1))
        return None

    def publish_snapshot(
        self,
        snapshot_id: str,
        *,
        task_id: str | None = None,
        switch_callback: Callable[[], None] | None = None,
        lock_held: bool = False,
    ) -> LoadedCatalog:
        """Publish the candidate index as a new catalog generation.

        The caller has already inserted the logical snapshot and its entries
        into ``self.index`` (the candidate index).  This method uploads the
        manifest, SQLite copy and catalog and then invokes ``switch_callback``
        (if provided) before updating the local metadata.
        """
        # BackupEngine may already hold this exact per-ledger lock from
        # preflight through uploads to prevent GC from racing object reuse.
        with contextlib.nullcontext() if lock_held else self._lock():
            current = self.preflight_publish()
            snapshot = self.index.get_snapshot(snapshot_id)
            if snapshot is None:
                raise NotFoundError(f"snapshot not found: {snapshot_id}")
            if snapshot.commit_order != max(
                item.commit_order for item in self.index.list_snapshots()
            ):
                raise ValidationError(
                    "only the newest logical snapshot can be published"
                )
            if current:
                self._verify_index_snapshots(self.index, current, expected_extra=(snapshot_id,))
            elif tuple(item.snapshot_id for item in self.index.list_snapshots()) != (snapshot_id,):
                raise BlockedError("cannot bootstrap with unverified historical snapshots")
            generation = 1 if current is None else current.catalog.generation + 1
            commit_id = uuid.uuid4().hex
            baseline_guid = snapshot.source_snapshot_guid
            source_guid = self.index.meta().source_dataset_guid or ""
            snapshots = self.index.list_snapshots()
            catalog_snapshots: list[CatalogSnapshot] = []
            for item in snapshots:
                force = item.snapshot_id == snapshot_id
                catalog_snapshots.append(
                    self._catalog_snapshot(self.index, item, force_manifest=force)
                )
            self.index.update_meta(
                generation=generation,
                commit_id=commit_id,
                source_dataset_guid=source_guid,
                baseline_snapshot_id=snapshot_id,
            )
            self.index.refresh_files()
            backup_id = uuid.uuid4().hex[:16]
            backup_ref, backup_path = self._upload_sqlite_backup(
                self.index, generation=generation, backup_id=backup_id
            )
            prev_ref = _catalog_ref(current) if current else None
            catalog = Catalog(
                repo_id=self.repo_id,
                generation=generation,
                commit_id=commit_id,
                created_at_ns=self._now_ns(),
                source_dataset_guid=source_guid,
                baseline_snapshot_guid=baseline_guid,
                snapshots=tuple(catalog_snapshots),
                sqlite_backup=backup_ref,
                layout_ids=self.layout.identity(),
                prev_catalog=prev_ref,
            )
            try:
                loaded = self._publish_catalog(
                    self.index,
                    catalog=catalog,
                    previous=current,
                    task_id=task_id,
                    switch_callback=switch_callback,
                )
            finally:
                with contextlib.suppress(FileNotFoundError):
                    backup_path.unlink()
            if current is not None:
                # A durable authenticated retirement proof must exist before
                # the superseded catalog or its dependents may ever be GC'd.
                self._authorize_retirement(_catalog_ref(current))
                self._enqueue_catalog_metadata(
                    current,
                    reason=f"superseded by catalog generation {generation}",
                )
            return loaded

    # ------------------------------------------------------------- retention
    def set_max_remote_snapshots(
        self, max_snapshots: int | None, *, lock_held: bool = False
    ) -> CompactionResult | None:
        if max_snapshots is not None and int(max_snapshots) < 1:
            raise ValidationError("max_remote_snapshots must be a positive integer")
        self.ledger.set_max_remote_snapshots(
            None if max_snapshots is None else int(max_snapshots)
        )
        plan = self.plan_retention(max_snapshots)
        if plan.needs_compaction:
            return self.compact(max_snapshots=max_snapshots, lock_held=lock_held)
        return None

    def compact(
        self,
        *,
        max_snapshots: int | None = None,
        dry_run: bool = False,
        switch: bool = True,
        lock_held: bool = False,
    ) -> CompactionResult:
        with contextlib.nullcontext() if lock_held else self._lock():
            plan = self.plan_retention(max_snapshots)
            if not plan.needs_compaction:
                return CompactionResult(
                    performed=False,
                    generation=plan.input_generation,
                    previous_generation=plan.input_generation,
                    retained_ids=plan.retained_ids,
                    evicted_ids=(),
                )
            if dry_run:
                return CompactionResult(
                    performed=False,
                    generation=plan.input_generation + 1,
                    previous_generation=plan.input_generation,
                    retained_ids=plan.retained_ids,
                    evicted_ids=plan.evicted_ids,
                )
            current = self.preflight_publish()
            if current is None:
                raise IntegrityError("cannot compact without a current catalog")
            if current.catalog.generation != plan.input_generation:
                raise ConflictError("catalog changed while planning compaction")
            self._verify_index_snapshots(self.index, current)
            all_snapshot_ids = current.catalog.snapshot_ids
            old_reachable = set(self.index.object_ids_for_snapshots(all_snapshot_ids))
            candidate_path = self.work_dir / (
                f"candidate-{uuid.uuid4().hex}.db"
            )
            self.index.db.backup_to(candidate_path)
            candidate_db = Database(candidate_path)
            candidate_index = IndexStore(candidate_db, self.repo_id)
            # The new head may currently be an incremental snapshot.  Capture
            # its full logical view before evicting ancestors, then materialize
            # it as the new BASE delta; changing only snapshot_type would lose
            # all inherited entries.
            new_head_id = plan.retained_ids[0]
            head_view_rows = [
                (item.version.path_id, item.version.entry_version_id)
                for item in candidate_index.view_entries(new_head_id)
            ]
            generation = current.catalog.generation + 1
            commit_id = uuid.uuid4().hex
            backup_path: Path | None = None
            try:
                candidate_index.delete_snapshots(plan.evicted_ids)
                retained = [
                    item
                    for item in candidate_index.list_snapshots()
                    if item.snapshot_id in plan.retained_ids
                ]
                if len(retained) != len(plan.retained_ids):
                    raise IntegrityError("retained snapshot set is incomplete")
                for index_no, item in enumerate(retained):
                    snapshot_type = (
                        SnapshotType.BASE
                        if index_no == 0
                        else SnapshotType.INCREMENTAL
                    )
                    parent_id = None if index_no == 0 else retained[index_no - 1].snapshot_id
                    candidate_index.set_snapshot_type(
                        item.snapshot_id,
                        snapshot_type,
                        parent_id,
                        item.manifest_root_object_id,
                    )
                    if index_no == 0:
                        candidate_index.replace_snapshot_entries(
                            item.snapshot_id, head_view_rows
                        )
                head = candidate_index.get_snapshot(retained[0].snapshot_id)
                if head is None:
                    raise IntegrityError("new head snapshot disappeared")
                head_ref = self.ensure_manifest(
                    candidate_index, head.snapshot_id, force=True
                )
                catalog_snapshots: list[CatalogSnapshot] = []
                old_by_id = {
                    item.snapshot_id: item for item in current.catalog.snapshots
                }
                for item in retained:
                    record = candidate_index.get_snapshot(item.snapshot_id)
                    if record is None:
                        raise IntegrityError("retained snapshot disappeared")
                    if record.snapshot_id == head.snapshot_id:
                        manifest_ref = head_ref
                    else:
                        old = old_by_id.get(record.snapshot_id)
                        if old is None:
                            raise IntegrityError(
                                "retained snapshot is missing from the previous catalog"
                            )
                        manifest_ref = old.manifest
                        candidate_index.set_snapshot_type(
                            record.snapshot_id,
                            record.snapshot_type,
                            record.parent_snapshot_id,
                            manifest_ref.object_id,
                        )
                    catalog_snapshots.append(
                        CatalogSnapshot(
                            snapshot_id=record.snapshot_id,
                            commit_order=record.commit_order,
                            snapshot_type=record.snapshot_type,
                            source_snapshot_guid=record.source_snapshot_guid,
                            source_created_at_ns=record.source_created_at_ns,
                            parent_snapshot_id=record.parent_snapshot_id,
                            manifest=manifest_ref,
                        )
                    )
                candidate_index.update_meta(
                    generation=generation,
                    commit_id=commit_id,
                    baseline_snapshot_id=head.snapshot_id,
                )
                candidate_index.refresh_files()
                backup_id = uuid.uuid4().hex[:16]
                backup_ref, backup_path = self._upload_sqlite_backup(
                    candidate_index, generation=generation, backup_id=backup_id
                )
                source_guid = candidate_index.meta().source_dataset_guid or ""
                catalog = Catalog(
                    repo_id=self.repo_id,
                    generation=generation,
                    commit_id=commit_id,
                    created_at_ns=self._now_ns(),
                    source_dataset_guid=source_guid,
                    baseline_snapshot_guid=head.source_snapshot_guid,
                    snapshots=tuple(catalog_snapshots),
                    sqlite_backup=backup_ref,
                    layout_ids=self.layout.identity(),
                    prev_catalog=_catalog_ref(current),
                    retired_objects=self._retired_objects(candidate_index, old_reachable, plan.retained_ids),
                )

                def switch_callback() -> None:
                    if not switch:
                        return
                    candidate_db.close()
                    self.index.db.atomic_switch_to(
                        candidate_path,
                        intent_path=self.work_dir
                        / f"switch-{generation}.json",
                    )

                loaded = self._publish_catalog(
                    candidate_index,
                    catalog=catalog,
                    previous=current,
                    task_id=None,
                    switch_callback=switch_callback,
                )
                assert loaded.catalog.generation == generation
                self.ledger.set_max_remote_snapshots(
                    None if max_snapshots is None else int(max_snapshots)
                )
                # ``switch_callback`` replaced the live database; use the live
                # index from here on.
                new_reachable = set(
                    self.index.object_ids_for_snapshots(plan.retained_ids)
                )
                enqueued = self._enqueue_compaction_gc(
                    current=current,
                    evicted_ids=set(plan.evicted_ids),
                    old_reachable=old_reachable,
                    new_reachable=new_reachable,
                )
                return CompactionResult(
                    performed=True,
                    generation=generation,
                    previous_generation=current.catalog.generation,
                    retained_ids=plan.retained_ids,
                    evicted_ids=plan.evicted_ids,
                    catalog_sha1=loaded.sha1,
                    gc_enqueued=enqueued,
                )
            except BaseException:
                raise
            finally:
                with contextlib.suppress(Exception):
                    candidate_db.close()
                with contextlib.suppress(FileNotFoundError):
                    candidate_path.unlink()
                if backup_path is not None:
                    with contextlib.suppress(FileNotFoundError):
                        backup_path.unlink()

    def verify_catalog_copy(
        self, loaded: LoadedCatalog, *, deep: bool = False
    ) -> tuple[bool, str]:
        """Return whether a catalog's SQLite backup is complete and readable.

        A catalog without its SQLite copy is not a valid backup version, even
        if all data objects exist.  ``deep`` also decrypts and opens the copy
        and runs SQLite integrity_check.
        """
        ref = loaded.catalog.sqlite_backup
        try:
            info = self.storage.get_info(ref.remote_file_id)
        except (NotFoundError, RemoteNotFoundError):
            return False, "SQLite copy is missing"
        except Exception as exc:  # noqa: BLE001 - transient does not invalidate
            return False, f"SQLite copy is unverifiable: {type(exc).__name__}"
        if info.file_id != ref.remote_file_id or info.is_folder or not info.matches(size=ref.size, sha1=ref.sha1):
            return False, "SQLite copy size/SHA1 mismatch"
        if info.name != ref.remote_name or info.parent_id != self.layout.database_backups_id or info.parent_id != ref.remote_parent_id:
            return False, "SQLite copy name/parent mismatch"
        if not deep:
            return True, "ok"
        temp = self.work_dir / f"verify-sqlite-{loaded.catalog.generation}-{uuid.uuid4().hex}.db"
        try:
            self._download_sqlite_ref(ref, temp)
            probe = Database(temp, readonly=True)
            try:
                self._verify_catalog_index(probe, loaded)
            finally:
                probe.close()
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, f"SQLite copy is unreadable: {type(exc).__name__}"
        finally:
            with contextlib.suppress(FileNotFoundError):
                temp.unlink()

    def find_incomplete_historical_snapshots(self) -> dict[str, Any]:
        """Return non-latest snapshots whose logical view references a faulted object."""
        faults = self.ledger.active_faults()
        object_ids = {fault.object_id for fault in faults}
        if not object_ids:
            return {"incomplete": [], "current": None, "faulted_objects": []}
        placeholders = ",".join("?" for _ in object_ids)
        rows = self.index.db.connection.execute(
            "SELECT DISTINCT content_id FROM content_segments "
            f"WHERE object_id IN ({placeholders})",
            tuple(object_ids),
        ).fetchall()
        content_ids = {str(row[0]) for row in rows}
        snapshots = self.index.list_snapshots()
        current = max(snapshots, key=lambda item: item.commit_order) if snapshots else None
        incomplete = []
        for snapshot in snapshots:
            if current is not None and snapshot.snapshot_id == current.snapshot_id:
                continue
            for entry in self.index.view_entries(snapshot.snapshot_id):
                if entry.version.content_id in content_ids:
                    incomplete.append(snapshot)
                    break
        return {
            "incomplete": incomplete,
            "current": current,
            "faulted_objects": sorted(object_ids),
        }

    def purge_snapshots(self, snapshot_ids: Sequence[str]) -> dict[str, Any]:
        """Purge selected logical snapshots and rebase surviving descendants.

        This is intended for incomplete historical versions caused by an
        interrupted upload.  The latest/current snapshot is never purged by
        ``cleanup_incomplete_history``.  Surviving snapshots whose parent is
        removed are rewritten as full BASE views before the new catalog is
        published; their manifest and SQLite copy are replaced atomically.
        """
        purge_ids = {str(item) for item in snapshot_ids}
        if not purge_ids:
            return {"performed": False, "purged": []}
        with self._lock():
            current = self.preflight_publish()
            if current is None:
                raise IntegrityError("cannot purge history without a current catalog")
            self._verify_index_snapshots(self.index, current)
            catalog_ids = list(current.catalog.snapshot_ids)
            if not purge_ids <= set(catalog_ids):
                raise ValidationError("one or more snapshots are not in the current catalog")
            retained = [item for item in catalog_ids if item not in purge_ids]
            if not retained:
                raise ValidationError("refusing to purge every snapshot")
            old_by_id = {
                item.snapshot_id: item for item in current.catalog.snapshots
            }
            records = {
                item: self.index.get_snapshot(item) for item in catalog_ids
            }
            if any(records[item] is None for item in retained):
                raise IntegrityError("retained snapshot record is missing")
            # Capture complete views before deleting ancestors.
            full_rows: dict[str, list[tuple[int, str]]] = {}
            for position, snapshot_id in enumerate(retained):
                record = records[snapshot_id]
                assert record is not None
                parent = record.parent_snapshot_id
                if position == 0 or parent not in retained:
                    full_rows[snapshot_id] = [
                        (entry.version.path_id, entry.version.entry_version_id)
                        for entry in self.index.view_entries(snapshot_id)
                    ]
            old_reachable = set(self.index.object_ids_for_snapshots(catalog_ids))
            candidate_path = self.work_dir / f"purge-{uuid.uuid4().hex}.db"
            self.index.db.backup_to(candidate_path)
            candidate_db = Database(candidate_path)
            candidate_index = IndexStore(candidate_db, self.repo_id)
            generation = current.catalog.generation + 1
            commit_id = uuid.uuid4().hex
            backup_path: Path | None = None
            try:
                candidate_index.delete_snapshots(sorted(purge_ids))
                for snapshot_id in retained:
                    record = candidate_index.get_snapshot(snapshot_id)
                    assert record is not None
                    if snapshot_id in full_rows:
                        candidate_index.set_snapshot_type(
                            snapshot_id,
                            SnapshotType.BASE,
                            None,
                            record.manifest_root_object_id,
                        )
                        candidate_index.replace_snapshot_entries(
                            snapshot_id, full_rows[snapshot_id]
                        )
                head = candidate_index.get_snapshot(retained[0])
                assert head is not None
                catalog_snapshots: list[CatalogSnapshot] = []
                new_manifests: set[str] = set()
                for snapshot_id in retained:
                    record = candidate_index.get_snapshot(snapshot_id)
                    assert record is not None
                    old = old_by_id.get(snapshot_id)
                    if snapshot_id in full_rows:
                        ref = self.ensure_manifest(
                            candidate_index, snapshot_id, force=True
                        )
                        candidate_index.set_snapshot_type(
                            snapshot_id,
                            SnapshotType.BASE,
                            None,
                            ref.object_id,
                        )
                        record = candidate_index.get_snapshot(snapshot_id)
                        assert record is not None
                    else:
                        if old is None:
                            raise IntegrityError(
                                "retained snapshot is missing from the previous catalog"
                            )
                        ref = old.manifest
                        candidate_index.set_snapshot_type(
                            snapshot_id,
                            record.snapshot_type,
                            record.parent_snapshot_id,
                            ref.object_id,
                        )
                    new_manifests.add(ref.object_id)
                    catalog_snapshots.append(
                        CatalogSnapshot(
                            snapshot_id=record.snapshot_id,
                            commit_order=record.commit_order,
                            snapshot_type=record.snapshot_type,
                            source_snapshot_guid=record.source_snapshot_guid,
                            source_created_at_ns=record.source_created_at_ns,
                            parent_snapshot_id=record.parent_snapshot_id,
                            manifest=ref,
                        )
                    )
                candidate_index.update_meta(
                    generation=generation,
                    commit_id=commit_id,
                    baseline_snapshot_id=head.snapshot_id,
                )
                candidate_index.refresh_files()
                backup_id = uuid.uuid4().hex[:16]
                backup_ref, backup_path = self._upload_sqlite_backup(
                    candidate_index, generation=generation, backup_id=backup_id
                )
                source_guid = candidate_index.meta().source_dataset_guid or ""
                catalog = Catalog(
                    repo_id=self.repo_id,
                    generation=generation,
                    commit_id=commit_id,
                    created_at_ns=self._now_ns(),
                    source_dataset_guid=source_guid,
                    baseline_snapshot_guid=head.source_snapshot_guid,
                    snapshots=tuple(catalog_snapshots),
                    sqlite_backup=backup_ref,
                    layout_ids=self.layout.identity(),
                    prev_catalog=_catalog_ref(current),
                    retired_objects=self._retired_objects(candidate_index, old_reachable, retained),
                )

                def switch_callback() -> None:
                    candidate_db.close()
                    self.index.db.atomic_switch_to(
                        candidate_path,
                        intent_path=self.work_dir / f"switch-{generation}.json",
                    )

                loaded = self._publish_catalog(
                    candidate_index,
                    catalog=catalog,
                    previous=current,
                    task_id=None,
                    switch_callback=switch_callback,
                )
                now = self._now_ns()
                # Queue only the superseded catalog/DB and manifests that are
                # not reused by the new catalog, plus objects no longer
                # reachable from the retained snapshots.
                self._remember_gc_backup(current)
                self._authorize_retirement(_catalog_ref(current))
                self.ledger.upsert_gc_candidate(
                    GcCandidate(
                        object_id=f"{CATALOG_OBJECT_PREFIX}{current.catalog.generation}",
                        remote_file_id=current.info.file_id,
                        remote_parent_id=self.layout.catalogs_id,
                        reason="superseded catalog after history purge",
                        state=GcState.WAITING_WINDOW,
                        discovered_at_ns=now,
                    )
                )
                self.ledger.upsert_gc_candidate(
                    GcCandidate(
                        object_id=(
                            f"{DB_BACKUP_OBJECT_PREFIX}{current.catalog.generation}:"
                            f"{current.catalog.sqlite_backup.object_id}"
                        ),
                        remote_file_id=current.catalog.sqlite_backup.remote_file_id,
                        remote_parent_id=current.catalog.sqlite_backup.remote_parent_id,
                        reason="SQLite copy after history purge",
                        state=GcState.WAITING_WINDOW,
                        discovered_at_ns=now,
                    )
                )
                enqueued = 0
                for old in current.catalog.snapshots:
                    ref = old.manifest
                    if ref.object_id in new_manifests:
                        continue
                    self.ledger.upsert_gc_candidate(
                        GcCandidate(
                            object_id=ref.object_id,
                            remote_file_id=ref.remote_file_id,
                            remote_parent_id=ref.remote_parent_id,
                            reason="manifest removed by history purge",
                            state=GcState.WAITING_WINDOW,
                            discovered_at_ns=now,
                        )
                    )
                    enqueued += 1
                new_reachable = set(
                    self.index.object_ids_for_snapshots(retained)
                )
                for object_id in old_reachable - new_reachable:
                    record = self.index.get_object(object_id)
                    if record is None or not record.remote_file_id:
                        continue
                    self.ledger.upsert_gc_candidate(
                        GcCandidate(
                            object_id=object_id,
                            remote_file_id=record.remote_file_id,
                            remote_parent_id=record.remote_parent_id,
                            reason="unreachable after incomplete-history purge",
                            state=GcState.WAITING_WINDOW,
                            discovered_at_ns=now,
                        )
                    )
                    enqueued += 1
                return {
                    "performed": True,
                    "purged": sorted(purge_ids),
                    "retained": retained,
                    "generation": generation,
                    "catalog_sha1": loaded.sha1,
                    "gc_enqueued": enqueued,
                }
            finally:
                with contextlib.suppress(Exception):
                    candidate_db.close()
                with contextlib.suppress(FileNotFoundError):
                    candidate_path.unlink()
                if backup_path is not None:
                    with contextlib.suppress(FileNotFoundError):
                        backup_path.unlink()

    def cleanup_invalid_catalogs(self) -> dict[str, Any]:
        """Remove superseded catalog generations whose SQLite copy is invalid.

        A catalog without a complete SQLite copy is not a valid backup version.
        The current catalog is never deleted automatically; callers must fall
        back/repair first.
        """
        current = self.load_catalog()
        if current is None:
            return {"invalid": [], "current_invalid": False}
        current_ok, current_reason = self.verify_catalog_copy(current, deep=False)
        if not current_ok:
            raise IntegrityError(
                f"current catalog SQLite copy is invalid: {current_reason}"
            )
        invalid: list[dict[str, Any]] = []
        now = self._now_ns()
        for entry in self.list_remote_catalogs():
            generation = parse_catalog_generation(entry.name)
            if generation is None or generation >= current.catalog.generation:
                continue
            try:
                loaded = self.load_catalog(generation)
            except Exception:
                continue
            if loaded is None:
                continue
            ok, reason = self.verify_catalog_copy(loaded)
            if ok:
                continue
            invalid.append({"generation": generation, "reason": reason})
            self.ledger.upsert_gc_candidate(
                GcCandidate(
                    object_id=f"{CATALOG_OBJECT_PREFIX}{generation}",
                    remote_file_id=loaded.info.file_id,
                    remote_parent_id=self.layout.catalogs_id,
                    reason=f"invalid historical catalog: {reason}",
                    state=GcState.WAITING_WINDOW,
                    discovered_at_ns=now,
                )
            )
            backup = loaded.catalog.sqlite_backup
            self._remember_gc_backup(loaded)
            self.ledger.upsert_gc_candidate(
                GcCandidate(
                    object_id=f"{DB_BACKUP_OBJECT_PREFIX}{generation}:{backup.object_id}",
                    remote_file_id=backup.remote_file_id,
                    remote_parent_id=backup.remote_parent_id,
                    reason=f"SQLite copy of invalid historical catalog: {reason}",
                    state=GcState.WAITING_WINDOW,
                    discovered_at_ns=now,
                )
            )
        return {"invalid": invalid, "current_invalid": False}

    def cleanup_incomplete_history(self) -> dict[str, Any]:
        invalid_catalogs = self.cleanup_invalid_catalogs()
        found = self.find_incomplete_historical_snapshots()
        ids = [item.snapshot_id for item in found.get("incomplete", [])]
        if not ids:
            return {
                "performed": False,
                "purged": [],
                "invalid_catalogs": invalid_catalogs.get("invalid", []),
                "message": "no incomplete historical snapshots",
            }
        result = self.purge_snapshots(ids)
        result["invalid_catalogs"] = invalid_catalogs.get("invalid", [])
        return result

    def _enqueue_compaction_gc(
        self,
        *,
        current: LoadedCatalog,
        evicted_ids: set[str],
        old_reachable: set[str],
        new_reachable: set[str],
    ) -> int:
        now = self._now_ns()
        enqueued = 0
        enqueued += self._enqueue_catalog_metadata(
            current,
            reason=f"superseded catalog generation {current.catalog.generation}",
            now_ns=now,
        )
        for object_id in old_reachable - new_reachable:
            record = self.index.get_object(object_id)
            if record is None or not record.remote_file_id:
                continue
            self.ledger.upsert_gc_candidate(
                GcCandidate(
                    object_id=object_id,
                    remote_file_id=record.remote_file_id,
                    remote_parent_id=record.remote_parent_id,
                    reason="no longer reachable after compaction",
                    state=GcState.WAITING_WINDOW,
                    discovered_at_ns=now,
                )
            )
            enqueued += 1
        return enqueued

    def _enqueue_catalog_metadata(
        self,
        loaded: LoadedCatalog,
        *,
        reason: str,
        now_ns: int | None = None,
    ) -> int:
        """Queue the catalog, its SQLite copy and its manifests for GC."""
        self._remember_gc_backup(loaded)
        now = int(now_ns if now_ns is not None else self._now_ns())
        enqueued = 0
        self.ledger.upsert_gc_candidate(
            GcCandidate(
                object_id=f"{CATALOG_OBJECT_PREFIX}{loaded.catalog.generation}",
                remote_file_id=loaded.info.file_id,
                remote_parent_id=self.layout.catalogs_id,
                reason=reason,
                state=GcState.WAITING_WINDOW,
                discovered_at_ns=now,
            )
        )
        enqueued += 1
        backup = loaded.catalog.sqlite_backup
        self.ledger.upsert_gc_candidate(
            GcCandidate(
                object_id=(
                    f"{DB_BACKUP_OBJECT_PREFIX}{loaded.catalog.generation}:"
                    f"{backup.object_id}"
                ),
                remote_file_id=backup.remote_file_id,
                remote_parent_id=backup.remote_parent_id,
                reason="SQLite copy of superseded catalog",
                state=GcState.WAITING_WINDOW,
                discovered_at_ns=now,
            )
        )
        enqueued += 1
        for snapshot in loaded.catalog.snapshots:
            ref = snapshot.manifest
            self.ledger.upsert_gc_candidate(
                GcCandidate(
                    object_id=ref.object_id,
                    remote_file_id=ref.remote_file_id,
                    remote_parent_id=ref.remote_parent_id,
                    reason=f"manifest of superseded catalog snapshot {snapshot.snapshot_id}",
                    state=GcState.WAITING_WINDOW,
                    discovered_at_ns=now,
                )
            )
            enqueued += 1
        return enqueued

    # ------------------------------------------------------------------- GC
    def collect_garbage(
        self,
        *,
        dry_run: bool = False,
        now_ns: int | None = None,
    ) -> GcReport:
        with self._lock():
            now = int(now_ns if now_ns is not None else self._now_ns())
            self._require_key()
            self.layout.verify(self.storage)
            listing = self.list_remote_catalogs()
            current = self._load_catalog_head(listing)
            self._require_mutation_head(current)
            if current is None:
                if self.ledger.list_gc_candidates():
                    raise BlockedError("cannot establish GC reachability without an authenticated catalog")
                return GcReport(examined=0, deleted=0, waiting=0, blocked=0, skipped=0)
            self._verify_index_snapshots(self.index, current)
            current_generation = current.generation
            referenced, protected_ids = self._gc_reachable(current)
            checkpoints = self._retirement_entries()
            history, links, chain_complete = self._linked_history(current, listing, checkpoints)
            old_listed = {parse_catalog_generation(entry.name) for entry in listing[:-1]}
            if not chain_complete:
                # A missing predecessor without a checkpoint is not retirement evidence.
                # Preserve all older versions and dependents while visibility is unknown.
                for generation, ref in links.items():
                    if generation not in old_listed and generation not in checkpoints:
                        try:
                            info = self.storage.get_info(ref.remote_file_id)
                        except (NotFoundError, RemoteNotFoundError):
                            continue
                        if info.parent_id != ref.remote_parent_id:
                            return GcReport(0, 0, 0, 1, 0, ("catalog moved outside its repository parent",))
                return GcReport(0, 0, 1, 0, 0)
            authorized: dict[str, ObjectRef] = {}
            timestamps: dict[str, int] = {}
            for child, ancestor in zip(history, history[1:]):
                ref = links[ancestor.generation]
                backup = ancestor.catalog.sqlite_backup
                values = (
                    (ref.object_id, ref),
                    (f"{DB_BACKUP_OBJECT_PREFIX}{ancestor.generation}:{backup.object_id}", backup),
                    *((item.manifest.object_id, item.manifest) for item in ancestor.catalog.snapshots),
                )
                for key, identity in values:
                    if key in authorized and not _same_object_ref(authorized[key], identity):
                        raise BlockedError("historical catalog contains conflicting GC identities")
                    authorized[key], timestamps[key] = identity, child.catalog.created_at_ns
            for commit in history:
                for ref in commit.catalog.retired_objects:
                    if ref.object_id in authorized and not _same_object_ref(authorized[ref.object_id], ref):
                        raise BlockedError("retirement contains conflicting GC identities")
                    authorized[ref.object_id], timestamps[ref.object_id] = ref, commit.catalog.created_at_ns
            candidate_map = {item.object_id: item for item in self.ledger.list_gc_candidates()}
            for key, ref in authorized.items():
                if key not in candidate_map:
                    candidate = GcCandidate(
                        object_id=key, remote_file_id=ref.remote_file_id,
                        remote_parent_id=ref.remote_parent_id,
                        reason="authenticated remote retirement history",
                        state=GcState.WAITING_WINDOW, discovered_at_ns=now,
                    )
                    candidate_map[key] = candidate
                    if not dry_run:
                        self.ledger.upsert_gc_candidate(candidate)
            pinned_generations = self._pinned_generations()
            active_pins = bool(self.ledger.active_pins())
            deleted = waiting = blocked = skipped = examined = 0
            errors: list[str] = []
            candidates = sorted(
                candidate_map.values(),
                key=lambda item: (
                    0 if self._is_catalog_candidate(item.object_id) else 1,
                    int(item.discovered_at_ns),
                    item.object_id,
                ),
            )
            retired_generations = {
                generation for generation, ref in links.items()
                if generation in checkpoints and generation not in old_listed
                and self.verifier.confirm(self.storage, parent_id=ref.remote_parent_id,
                                          file_id=ref.remote_file_id) == DeletionVerdict.ABSENT
            }
            for candidate in candidates:
                examined += 1
                if candidate.state in {GcState.DELETED, GcState.BLOCKED}:
                    if candidate.state == GcState.BLOCKED:
                        blocked += 1
                    else:
                        skipped += 1
                    continue
                if not candidate.remote_file_id or not candidate.remote_parent_id:
                    errors.append(
                        f"{candidate.object_id}: missing remote identity; refusing to delete"
                    )
                    skipped += 1
                    continue
                if candidate.remote_file_id in protected_ids or candidate.object_id in referenced:
                    skipped += 1
                    continue
                identity = authorized.get(candidate.object_id)
                if identity is None:
                    skipped += 1
                    continue
                if (candidate.remote_file_id, candidate.remote_parent_id) != (
                    identity.remote_file_id, identity.remote_parent_id,
                ):
                    errors.append(f"{candidate.object_id}: candidate conflicts with authenticated retirement")
                    blocked += 1
                    break
                discovered_at = max(int(candidate.discovered_at_ns), timestamps[candidate.object_id])
                if self._is_catalog_candidate(candidate.object_id):
                    generation = self._catalog_generation(candidate.object_id)
                    if generation is None or generation < 1:
                        errors.append(f"{candidate.object_id}: invalid catalog GC generation")
                        blocked += 1
                        break
                    if generation >= current_generation:
                        skipped += 1
                        continue
                    if generation is not None and generation in pinned_generations:
                        skipped += 1
                        continue
                    ready = now - discovered_at >= (
                        self.retention.rollback_window_seconds * 1_000_000_000
                    )
                else:
                    # Data objects and old SQLite copies/manifests are only
                    # collectible after every older catalog is confirmed gone
                    # and no restore pin is active; either can still reference
                    # them even when the current index does not.
                    # Every previously possible generation must have positive
                    # retirement evidence. A fresh ledger and a partial listing
                    # cannot establish that older recovery points are gone.
                    if len(retired_generations) != current_generation - 1 or active_pins:
                        waiting += 1
                        continue
                    ready = now - discovered_at >= max(
                        self.retention.rollback_window_seconds,
                        self.retention.gc_isolation_seconds,
                    ) * 1_000_000_000
                if not ready:
                    if not dry_run and candidate.state != GcState.WAITING_WINDOW:
                        self._update_gc(candidate, state=GcState.WAITING_WINDOW)
                    waiting += 1
                    continue
                if candidate.next_attempt_ns and now < candidate.next_attempt_ns:
                    waiting += 1
                    continue
                if dry_run:
                    waiting += 1
                    continue
                try:
                    if self._is_catalog_candidate(candidate.object_id):
                        if checkpoints.get(generation) is None:
                            self._authorize_retirement(identity)
                    result = self._process_gc_candidate(candidate, identity, now=now)
                except Exception as exc:  # noqa: BLE001 - persist and pause
                    self._update_gc(
                        candidate,
                        state=GcState.BLOCKED,
                        last_error=f"{type(exc).__name__}: {exc}"[:1000],
                    )
                    errors.append(f"{candidate.object_id}: {exc}")
                    blocked += 1
                    break
                if result == GcState.DELETED:
                    deleted += 1
                    # Drop the local row of an object whose remote deletion was
                    # confirmed; otherwise remote verification reports it as
                    # missing forever.  Referenced objects are never purged.
                    try:
                        self.index.delete_object(candidate.object_id)
                    except Exception:  # noqa: BLE001 - GC must not fail on local cleanup
                        logger.warning(
                            "could not purge deleted object row %s",
                            candidate.object_id,
                        )
                    if self._is_catalog_candidate(candidate.object_id):
                        retired_generations.add(generation)
                elif result == GcState.BLOCKED:
                    blocked += 1
                    break
                else:
                    waiting += 1
            return GcReport(
                examined=examined,
                deleted=deleted,
                waiting=waiting,
                blocked=blocked,
                skipped=skipped,
                errors=tuple(errors),
            )

    def _discover_superseded_catalogs(
        self, entries: Sequence[RemoteFileInfo], now: int
    ) -> None:
        """Queue old catalogs that were created by an earlier process/version."""
        pinned = self._pinned_generations()
        for entry in entries:
            generation = parse_catalog_generation(entry.name)
            if generation in pinned:
                continue
            try:
                loaded = self._load_catalog_entry(entry)
            except Exception as exc:  # noqa: BLE001 - do not delete unreadable catalogs
                logger.warning(
                    "not scheduling unreadable old catalog %s: %s", generation, exc
                )
                continue
            key = f"{CATALOG_OBJECT_PREFIX}{generation}"
            if self.ledger.get_gc_candidate(key) is None:
                self._enqueue_catalog_metadata(
                    loaded, reason=f"older catalog generation {generation}", now_ns=now,
                )
            else:
                self._remember_gc_backup(loaded)

    def _gc_reachable(self, current: LoadedCatalog) -> tuple[set[str], set[str]]:
        """Use the authenticated committed index, not just a mutable local view."""
        path = self.work_dir / f"gc-index-{uuid.uuid4().hex}.db"
        try:
            self._download_sqlite_ref(current.catalog.sqlite_backup, path)
            with Database(path, readonly=True) as db:
                index = self._verify_catalog_index(db, current)
                referenced = index.all_referenced_object_ids()
                protected = {current.info.file_id, current.catalog.sqlite_backup.remote_file_id}
                protected.update(item.manifest.remote_file_id for item in current.catalog.snapshots)
                for object_id in referenced:
                    obj = index.get_object(object_id)
                    if obj is None or not obj.remote_file_id:
                        raise BlockedError("cannot verify the remote identity of a reachable object")
                    protected.add(obj.remote_file_id)
                return referenced, protected
        finally:
            with contextlib.suppress(FileNotFoundError):
                path.unlink()

    def _remember_gc_backup(self, loaded: LoadedCatalog) -> None:
        ref = loaded.catalog.sqlite_backup
        key = f"{DB_BACKUP_OBJECT_PREFIX}{loaded.generation}:{ref.object_id}"
        self.ledger.set_config(f"gc_backup_ref:{key}", ref.to_dict())

    def _check_delete_target(self, candidate: GcCandidate, identity: ObjectRef) -> str:
        """Verify a specific file and its repository parent before requesting deletion."""
        file_id, parent_id = candidate.remote_file_id, candidate.remote_parent_id
        assert file_id and parent_id
        if self._is_catalog_candidate(candidate.object_id):
            generation = self._catalog_generation(candidate.object_id)
            assert generation is not None
            expected_parent, expected_name = self.layout.catalogs_id, catalog_name(generation)
        elif candidate.object_id.startswith(DB_BACKUP_OBJECT_PREFIX):
            _, generation_raw, object_id = candidate.object_id.split(":", 2)
            expected_parent = self.layout.database_backups_id
            expected_name = database_backup_name(int(generation_raw), object_id)
        else:
            parent = self.storage.get_info(parent_id)
            root = self.layout.objects_id if identity.kind == "DATA" else self.layout.manifests_id
            if (
                not parent.is_folder or parent.file_id != parent_id or parent.parent_id != root
                or parent.name != object_shard(identity.object_id)
            ):
                raise BlockedError("GC object parent is outside the repository shard")
            expected_parent, expected_name = parent_id, object_name(identity.object_id)
        if parent_id != expected_parent or (
            file_id != identity.remote_file_id or parent_id != identity.remote_parent_id
            or expected_name != identity.remote_name
        ):
            raise BlockedError("GC candidate does not match its repository identity")
        matches = [entry for entry in self.storage.list_folder(parent_id) if entry.name == expected_name or entry.file_id == file_id]
        if len(matches) > 1 or (matches and matches[0].file_id != file_id):
            raise BlockedError("GC target has an ambiguous or replaced identity")
        verdict = self.verifier.confirm(self.storage, parent_id=parent_id, file_id=file_id)
        if matches and verdict == DeletionVerdict.ABSENT:
            return DeletionVerdict.UNKNOWN
        if verdict != DeletionVerdict.EXISTS:
            return verdict
        info = self.storage.get_info(file_id)
        if info.file_id != file_id or info.parent_id != parent_id or info.name != expected_name or info.is_folder:
            raise BlockedError("GC candidate is not the expected file in its repository parent")
        if not matches:
            # Lookup still sees the expected object, but the listing is likely
            # lagging. Wait without issuing any write or confirming deletion.
            if not info.matches(size=identity.size, sha1=identity.sha1):
                raise BlockedError("GC target no longer matches its recorded size/SHA1")
            return DeletionVerdict.UNKNOWN
        if (
            matches[0].parent_id != parent_id or matches[0].is_folder
            or matches[0].name != expected_name
            or not matches[0].matches(size=info.size, sha1=info.sha1)
        ):
            raise BlockedError("GC target cannot be independently verified in its parent listing")
        if not info.matches(size=identity.size, sha1=identity.sha1):
            raise BlockedError("GC target no longer matches its recorded size/SHA1")
        return verdict

    def _process_gc_candidate(self, candidate: GcCandidate, identity: ObjectRef, *, now: int) -> str:
        assert candidate.remote_file_id and candidate.remote_parent_id
        if candidate.state in {GcState.CANDIDATE, GcState.WAITING_WINDOW, GcState.CHECKING}:
            # A never-requested object that is already gone is simply complete.
            verdict = self._check_delete_target(candidate, identity)
            if verdict == DeletionVerdict.ABSENT:
                self._update_gc(
                    candidate,
                    state=GcState.DELETED,
                    confirmed_at_ns=now,
                )
                return GcState.DELETED
            if verdict == DeletionVerdict.UNKNOWN:
                return self._defer_gc_check(candidate, now=now)
            try:
                accepted = self.storage.delete_files(
                    candidate.remote_parent_id, [candidate.remote_file_id]
                )
            except Exception as exc:  # noqa: BLE001
                self._update_gc(
                    candidate,
                    state=GcState.WAIT_DELETE_CONFIRMATION,
                    attempts=int(candidate.attempts) + 1,
                    next_attempt_ns=now
                    + int(self.retention.delete_confirm_interval_seconds * 1e9),
                    last_error=f"{type(exc).__name__}: {exc}"[:1000],
                )
                return GcState.WAIT_DELETE_CONFIRMATION
            if not accepted:
                return self._defer_gc_check(candidate, now=now)
            self._fault("gc_after_delete_request")
            self._update_gc(
                candidate,
                state=GcState.WAIT_DELETE_CONFIRMATION,
                attempts=int(candidate.attempts) + 1,
                next_attempt_ns=now
                + int(self.retention.delete_confirm_interval_seconds * 1e9),
            )
            return GcState.WAIT_DELETE_CONFIRMATION
        if candidate.state in {
            GcState.WAIT_DELETE_CONFIRMATION,
            GcState.RETIRING,
            GcState.DELETING,
        }:
            verdict = self._check_delete_target(candidate, identity)
            if verdict == DeletionVerdict.ABSENT:
                self._update_gc(
                    candidate, state=GcState.DELETED, confirmed_at_ns=now
                )
                return GcState.DELETED
            if verdict == DeletionVerdict.EXISTS:
                return self._retry_or_block(candidate, now=now)
            return self._retry_or_block(candidate, now=now)
        return GcState.WAITING_WINDOW

    def _defer_gc_check(self, candidate: GcCandidate, *, now: int) -> str:
        self._update_gc(
            candidate,
            state=GcState.CHECKING,
            next_attempt_ns=now + int(self.retention.delete_confirm_interval_seconds * 1e9),
            last_error="waiting for consistent remote object identity",
        )
        return GcState.CHECKING

    def _retry_or_block(self, candidate: GcCandidate, *, now: int) -> str:
        attempts = int(candidate.attempts) + 1
        elapsed = (now - int(candidate.discovered_at_ns)) / 1_000_000_000
        if elapsed > self.retention.delete_confirm_budget_seconds:
            self._update_gc(
                candidate,
                state=GcState.BLOCKED,
                attempts=attempts,
                last_error="deletion could not be confirmed within the budget",
            )
            return GcState.BLOCKED
        self._update_gc(
            candidate,
            state=GcState.WAIT_DELETE_CONFIRMATION,
            attempts=attempts,
            next_attempt_ns=now
            + int(self.retention.delete_confirm_interval_seconds * 1e9),
        )
        return GcState.WAIT_DELETE_CONFIRMATION

    def _update_gc(self, candidate: GcCandidate, **fields: Any) -> GcCandidate:
        return self.ledger.update_gc_candidate(candidate.object_id, **fields)

    @staticmethod
    def _is_catalog_candidate(object_id: str) -> bool:
        return object_id.startswith(CATALOG_OBJECT_PREFIX)

    @staticmethod
    def _catalog_generation(object_id: str) -> int | None:
        try:
            return int(object_id.split(":", 1)[1])
        except (IndexError, ValueError):
            return None

    # --------------------------------------------------------------- pins
    def pin_restore(
        self, *, pin_id: str, generation: int, reason: str = ""
    ) -> None:
        self.ledger.create_pin(
            pin_id=pin_id,
            task_id=None,
            reason=reason or f"restore pin for catalog generation {generation}",
        )
        self.ledger.set_config(f"pin_generation:{pin_id}", int(generation))

    def release_restore(self, pin_id: str) -> bool:
        released = self.ledger.release_pin(pin_id)
        self.ledger.set_config(f"pin_generation:{pin_id}", None)
        return released

    def pin_restore_snapshot(
        self, *, pin_id: str, snapshot_id: str, reason: str = ""
    ) -> None:
        loaded = self.load_catalog()
        if loaded is None:
            raise NotFoundError("no catalog is available")
        for snapshot in loaded.catalog.snapshots:
            if snapshot.snapshot_id == snapshot_id:
                self.pin_restore(
                    pin_id=pin_id,
                    generation=loaded.catalog.generation,
                    reason=reason or f"restore of snapshot {snapshot_id}",
                )
                return
        raise NotFoundError(f"snapshot not in the current catalog: {snapshot_id}")

    def _pinned_generations(self) -> set[int]:
        generations: set[int] = set()
        for pin in self.ledger.active_pins():
            value = self.ledger.get_config(f"pin_generation:{pin.pin_id}")
            try:
                if value is not None:
                    generations.add(int(value))
            except (TypeError, ValueError):
                continue
            entries = self.ledger.restore_entries_for_pin(pin.pin_id)
            if entries:
                loaded = self.load_catalog()
                if loaded is not None:
                    snapshot_ids = {entry.snapshot_id for entry in entries}
                    if snapshot_ids & set(loaded.catalog.snapshot_ids):
                        generations.add(loaded.catalog.generation)
        return generations

    # ------------------------------------------------------- index recovery
    def _download_sqlite_ref(self, ref: ObjectRef, target: str | Path) -> Path:
        self._verify_remote_ref(ref)
        return self._download_metadata_ref(ref, target)

    def _verify_remote_ref(
        self, ref: ObjectRef, *, folders: dict[str, tuple[str, dict[str, list[RemoteFileInfo]]]] | None = None,
    ) -> None:
        ref.validate()
        if ref.kind == "DATABASE_BACKUP":
            if ref.remote_parent_id != self.layout.database_backups_id:
                raise IntegrityError("SQLite copy is outside the authenticated backup folder")
            folder_key = ref.kind
        elif ref.kind in {"DATA", "MANIFEST"}:
            root = self.layout.objects_id if ref.kind == "DATA" else self.layout.manifests_id
            if ref.remote_name != object_name(ref.object_id):
                raise IntegrityError("referenced object name does not match its ID")
            expected_shard = object_shard(ref.object_id)
            folder_key = f"{root}:{expected_shard}"
            if folders is None or ref.remote_parent_id not in folders:
                parent = self.storage.get_info(ref.remote_parent_id)
                if (not parent.is_folder or parent.file_id != ref.remote_parent_id
                        or parent.parent_id != root or parent.name != expected_shard):
                    raise IntegrityError("referenced object is outside its repository shard")
        else:
            raise IntegrityError("unknown referenced object kind")
        info = self.storage.get_info(ref.remote_file_id)
        if (info.file_id != ref.remote_file_id or info.is_folder or info.name != ref.remote_name
                or info.parent_id != ref.remote_parent_id or not info.matches(size=ref.size, sha1=ref.sha1)):
            raise IntegrityError("referenced remote file does not match its authenticated identity")
        if folders is not None and ref.remote_parent_id in folders:
            cached_key, by_identity = folders[ref.remote_parent_id]
            if cached_key != folder_key:
                raise IntegrityError("referenced remote shard identity is ambiguous")
        else:
            by_identity = {}
            for entry in self.storage.list_folder(ref.remote_parent_id):
                by_identity.setdefault(f"id:{entry.file_id}", []).append(entry)
                by_identity.setdefault(f"name:{entry.name}", []).append(entry)
            if folders is not None:
                folders[ref.remote_parent_id] = (folder_key, by_identity)
        by_id = by_identity.get(f"id:{ref.remote_file_id}", [])
        by_name = by_identity.get(f"name:{ref.remote_name}", [])
        if (len(by_id) != 1 or len(by_name) != 1 or by_id != by_name
                or by_id[0].is_folder or by_id[0].parent_id != ref.remote_parent_id
                or not by_id[0].matches(size=ref.size, sha1=ref.sha1)):
            raise IntegrityError("referenced remote file is missing or ambiguous in its parent listing")

    def _download_metadata_ref(self, ref: ObjectRef, target: str | Path) -> Path:
        key = self._require_key()
        destination = Path(target)
        destination.parent.mkdir(parents=True, exist_ok=True)
        encrypted_path = destination.with_name(f".{destination.name}.{uuid.uuid4().hex}.enc")
        try:
            downloader = getattr(self.storage, "download_file", None)
            if callable(downloader):
                downloader(
                    ref.remote_file_id,
                    encrypted_path,
                    expected_size=ref.size,
                    expected_sha1=ref.sha1,
                    overwrite=True,
                )
            else:
                blob = self.storage.download_bytes(
                    ref.remote_file_id,
                    expected_size=ref.size,
                    expected_sha1=ref.sha1,
                )
                encrypted_path.write_bytes(blob)
            if (encrypted_path.stat().st_size != ref.size
                    or _hash_file(encrypted_path, "sha1").upper() != ref.sha1.upper()
                    or _hash_file(encrypted_path, "sha256") != ref.sha256):
                raise IntegrityError("downloaded metadata copy failed strong identity verification")
            decrypt_file(
                encrypted_path,
                destination,
                key,
                context=f"{self.repo_id}:{ref.kind}".encode(),
            )
        finally:
            with contextlib.suppress(FileNotFoundError):
                encrypted_path.unlink()
        return destination

    def download_current_sqlite_copy(self, target: str | Path) -> Path:
        """Download and verify the SQLite copy referenced by the current catalog."""
        loaded = self.load_catalog()
        if loaded is None:
            raise NotFoundError("no committed catalog is available")
        return self._download_sqlite_ref(loaded.catalog.sqlite_backup, target)

    def _install_catalog_copy(self, loaded: LoadedCatalog) -> Path:
        candidate = self.index.db.path.parent / (
            f".recover-{loaded.catalog.generation}-{uuid.uuid4().hex}.db"
        )
        try:
            self._download_sqlite_ref(loaded.catalog.sqlite_backup, candidate)
            probe = Database(candidate, readonly=True)
            try:
                index = self._verify_catalog_index(probe, loaded)
                self._verify_recovery_refs(index, loaded)
            finally:
                probe.close()
            self.index.db.atomic_switch_to(
                candidate,
                intent_path=self.work_dir
                / f"recover-switch-{loaded.catalog.generation}.json",
            )
            return self.index.db.path
        finally:
            with contextlib.suppress(FileNotFoundError):
                candidate.unlink()

    def _verify_catalog_index(self, db: Database, loaded: LoadedCatalog) -> IndexStore:
        db.ensure_schema()
        if db.integrity_check() != ["ok"]:
            raise IntegrityError("downloaded SQLite copy failed integrity_check")
        index = IndexStore(db, self.repo_id)
        meta = index.meta()
        if (meta.generation, meta.commit_id) != (loaded.generation, loaded.catalog.commit_id):
            raise IntegrityError("SQLite copy belongs to a different catalog commit")
        baseline = index.get_snapshot(meta.baseline_snapshot_id or "")
        if ((meta.source_dataset_guid or "") != loaded.catalog.source_dataset_guid
                or baseline is None or baseline.source_snapshot_guid != loaded.catalog.baseline_snapshot_guid):
            raise IntegrityError("SQLite copy has a different dataset or baseline identity")
        self._verify_index_snapshots(index, loaded)
        return index

    def _verify_recovery_refs(self, index: IndexStore, loaded: LoadedCatalog) -> None:
        folders = {}
        for item in loaded.catalog.snapshots:
            self._verify_remote_ref(item.manifest, folders=folders)
            temp = self.work_dir / f"verify-manifest-{uuid.uuid4().hex}.jsonl.gz"
            try:
                self._download_metadata_ref(item.manifest, temp)
                with ManifestReader(temp) as reader:
                    header = reader.read_header()
                    if (
                        header.repo_id, header.snapshot_id, header.snapshot_type, header.parent_snapshot_id,
                        header.source_snapshot_guid, header.source_created_at_ns,
                    ) != (
                        self.repo_id, item.snapshot_id, item.snapshot_type, item.parent_snapshot_id,
                        item.source_snapshot_guid, item.source_created_at_ns,
                    ):
                        raise IntegrityError("manifest header does not match authenticated snapshot")
                    for _ in reader:
                        pass
            finally:
                with contextlib.suppress(FileNotFoundError):
                    temp.unlink()
        for object_id in index.all_referenced_object_ids():
            obj = index.get_object(object_id)
            if obj is None:
                raise IntegrityError("committed index references an unknown object")
            if obj.object_kind == "DATA":
                self._verify_remote_ref(_index_object_ref(obj), folders=folders)

    def _record_recovered_catalog(self, loaded: LoadedCatalog, *, state: str) -> None:
        known = self.ledger.commit_by_generation(loaded.generation)
        fields = dict(
            catalog_object_id=f"{CATALOG_OBJECT_PREFIX}{loaded.generation}",
            catalog_sha1=loaded.sha1,
            catalog_digest=loaded.digest,
            sqlite_backup_object_id=loaded.catalog.sqlite_backup.object_id,
            publish_state=PublishState.PUBLISHED,
            index_switch_state=state,
        )
        if known is None:
            self.ledger.record_commit(
                commit_id=loaded.catalog.commit_id, task_id=None, generation=loaded.generation,
                **fields,
            )
        else:
            self.ledger.update_commit(known.commit_id, **fields)

    def repair_index_from_catalog(self, *, lock_held: bool = False) -> Path:
        """Atomically install the catalog's verified SQLite copy as the live index."""
        with contextlib.nullcontext() if lock_held else self._lock():
            loaded = self._select_recovery_head()
            if loaded is None:
                raise NotFoundError("no committed catalog is available")
            self._record_recovered_catalog(loaded, state=SwitchState.PENDING)
            path = self._install_catalog_copy(loaded)
            self._record_recovered_catalog(loaded, state=SwitchState.SWITCHED)
            self.layout.save(self.ledger)
            return path

    def _select_recovery_head(self) -> LoadedCatalog | None:
        self._require_key()
        self.layout.verify(self.storage)
        observed = self._get_observed_head()
        listing = self.list_remote_catalogs()
        loaded = self._load_catalog_head(listing)
        if loaded is not None:
            _, _, complete = self._linked_history(loaded, listing, self._retirement_entries())
            if not complete:
                raise BlockedError("visible catalog history has an unproven gap")
            self._remember_observed_head(loaded, observed)
        return loaded

    def recover_commits(self, *, lock_held: bool = False) -> dict[str, Any]:
        """Reconcile catalog commits left behind by a crash/restart.

        The ledger is the source of truth for intent.  A verified remote catalog
        can be promoted and its SQLite copy installed; a commit for which no
        remote catalog exists remains ``UNCERTAIN`` (absence in one listing is
        not authoritative).  Already-switched commits are marked ``SWITCHED``.
        """
        recovered = switched = uncertain = 0
        problems: list[str] = []
        with contextlib.nullcontext() if lock_held else self._lock():
            self._require_key()
            self.layout.verify(self.storage)
            fresh_host = self._get_observed_head() is None and self.index.meta().generation == 0 and self.ledger.latest_commit() is None
            loaded = self._select_recovery_head()
            latest = self.ledger.latest_commit()
            if latest and (loaded is None or latest.generation > loaded.generation):
                self.ledger.update_commit(
                    latest.commit_id, publish_state=PublishState.UNCERTAIN,
                    index_switch_state=SwitchState.UNCERTAIN,
                )
                uncertain += 1
            elif loaded is not None:
                known = self.ledger.commit_by_generation(loaded.generation)
                meta = self.index.meta()
                local_matches = (meta.generation, meta.commit_id) == (
                    loaded.generation, loaded.catalog.commit_id,
                )
                if not (
                    known and known.publish_state == PublishState.PUBLISHED
                    and known.index_switch_state == SwitchState.SWITCHED and local_matches
                ):
                    self._record_recovered_catalog(loaded, state=SwitchState.PENDING)
                    try:
                        if local_matches:
                            self._verify_index_snapshots(self.index, loaded)
                            ok, reason = self.verify_catalog_copy(loaded, deep=True)
                            if not ok:
                                raise IntegrityError(reason)
                            switched += 1
                        else:
                            self._install_catalog_copy(loaded)
                            recovered += 1
                    except Exception as exc:  # noqa: BLE001 - leave a durable pending anchor
                        problems.append(f"generation {loaded.generation}: cannot verify/install copy: {exc}")
                    else:
                        self._record_recovered_catalog(loaded, state=SwitchState.SWITCHED)
                        self.layout.save(self.ledger)
        return {
            "generation": loaded.generation if loaded is not None else 0,
            "fresh_host": fresh_host,
            "recovered": recovered,
            "switched": switched,
            "uncertain": uncertain,
            "problems": problems,
        }

    # ----------------------------------------------------------- integrity
    def scan_integrity(
        self, *, max_objects: int = 1000, verify_catalogs: bool = True
    ) -> dict[str, Any]:
        """Verify data objects through the authoritative parent-folder listing.

        The listing response carries the remote file id, name, size and SHA1.
        A listing failure is transient/unknown and never a deletion verdict.
        """
        current = self.load_catalog()
        missing: list[str] = []
        corrupt: list[str] = []
        unknown: list[str] = []
        checked = 0
        folders: dict[str, dict[str, Any] | None] = {}
        for record in self.index.list_objects(limit=max_objects):
            checked += 1
            parent_id = record.remote_parent_id
            if not parent_id or not record.remote_file_id or not record.remote_name:
                missing.append(record.object_id)
                self.ledger.record_fault(record.object_id, "REMOTE_UNKNOWN")
                continue
            if parent_id not in folders:
                try:
                    entries = self.storage.list_folder(parent_id)
                    folders[parent_id] = {
                        str(entry.file_id): entry for entry in entries
                    }
                except Exception:  # noqa: BLE001 - never call transient loss
                    folders[parent_id] = None
            folder = folders[parent_id]
            if folder is None:
                unknown.append(record.object_id)
                continue
            info = folder.get(str(record.remote_file_id))
            if info is None:
                by_name = [
                    entry
                    for entry in folder.values()
                    if entry.name == record.remote_name
                ]
                if len(by_name) == 1:
                    info = by_name[0]
            if info is None:
                missing.append(record.object_id)
                self.ledger.record_fault(record.object_id, "OBJECT_MISSING")
            elif not info.matches(
                size=record.ciphertext_size, sha1=record.ciphertext_sha1
            ):
                corrupt.append(record.object_id)
                self.ledger.record_fault(record.object_id, "OBJECT_CORRUPT")
            elif info.name != record.remote_name:
                corrupt.append(record.object_id)
                self.ledger.record_fault(record.object_id, "OBJECT_RENAMED")
        invalid_catalogs: list[dict[str, Any]] = []
        if verify_catalogs:
            for entry in self.list_remote_catalogs():
                generation = parse_catalog_generation(entry.name)
                if generation is None:
                    continue
                try:
                    loaded = self.load_catalog(generation)
                except Exception as exc:  # noqa: BLE001
                    corrupt.append(f"catalog:{generation}")
                    invalid_catalogs.append(
                        {"generation": generation, "reason": f"catalog invalid: {type(exc).__name__}"}
                    )
                    self.ledger.record_fault(
                        f"{CATALOG_OBJECT_PREFIX}{generation}",
                        f"CATALOG_INVALID:{type(exc).__name__}",
                    )
                    continue
                if loaded is None:
                    continue
                ok, reason = self.verify_catalog_copy(loaded)
                if not ok:
                    corrupt.append(f"catalog:{generation}:sqlite")
                    invalid_catalogs.append(
                        {"generation": generation, "reason": reason}
                    )
                    self.ledger.record_fault(
                        f"{CATALOG_OBJECT_PREFIX}{generation}",
                        f"CATALOG_SQLITE_INVALID:{reason}",
                    )
        return {
            "checked": checked,
            "missing": missing,
            "corrupt": corrupt,
            "invalid_catalogs": invalid_catalogs,
            "unknown": unknown,
            "current_generation": current.catalog.generation if current else 0,
        }


def _catalog_ref(loaded: LoadedCatalog) -> ObjectRef:
    return ObjectRef(
        object_id=f"{CATALOG_OBJECT_PREFIX}{loaded.catalog.generation}",
        remote_file_id=loaded.info.file_id,
        remote_parent_id=loaded.info.parent_id,
        remote_name=loaded.info.name,
        size=loaded.size,
        sha1=loaded.sha1,
        pick_code=loaded.info.pick_code,
        kind="CATALOG",
        sha256=loaded.digest,
    )


def _same_object_ref(first: ObjectRef, second: ObjectRef) -> bool:
    return (
        first.object_id == second.object_id
        and first.remote_file_id == second.remote_file_id
        and first.remote_parent_id == second.remote_parent_id
        and first.remote_name == second.remote_name
        and first.size == second.size
        and first.sha1.upper() == second.sha1.upper()
        and first.kind == second.kind
        and first.sha256 == second.sha256
    )


def _index_object_ref(record: ObjectRecord) -> ObjectRef:
    return ObjectRef(
        object_id=record.object_id,
        remote_file_id=record.remote_file_id or "",
        remote_parent_id=record.remote_parent_id or "",
        remote_name=record.remote_name or "",
        size=record.ciphertext_size,
        sha1=record.ciphertext_sha1,
        pick_code=record.pick_code or "",
        kind=record.object_kind,
        sha256=record.ciphertext_sha256,
    )


def _object_record(
    *, object_id: str, kind: str, remote: RemoteFileInfo, size: int, sha1: str, sha256: str
):
    return ObjectRecord(
        object_id=object_id,
        object_kind=kind,
        layout_version=1,
        remote_parent_id=remote.parent_id,
        remote_file_id=remote.file_id,
        remote_name=remote.name,
        pick_code=remote.pick_code,
        ciphertext_size=size,
        ciphertext_sha1=sha1,
        ciphertext_sha256=sha256,
        verified_at_ns=utc_now_ns(),
    )


def file_identity(path: str | Path) -> tuple[int, str, str]:
    """Return ``(size, uppercase SHA1, first-128KiB SHA1)`` with bounded memory."""
    target = Path(path)
    digest = hashlib.sha1(usedforsecurity=False)
    prefix = hashlib.sha1(usedforsecurity=False)
    size = 0
    with target.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            if size < 128 * 1024:
                prefix.update(chunk[: 128 * 1024 - size])
            digest.update(chunk)
            size += len(chunk)
    return (
        size,
        digest.hexdigest().upper(),
        prefix.hexdigest().upper(),
    )


def _file_source(path: Path) -> FilePayloadSource:
    return FilePayloadSource(path)


def _hash_file(path: Path, algorithm: str) -> str:
    digest = hashlib.new(algorithm, usedforsecurity=(algorithm != "sha1"))
    with Path(path).open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()

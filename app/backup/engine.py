"""Executable backup engine: snapshot -> scan -> encrypt -> upload -> commit.

This executor uses ``zfs diff`` file candidates when the previous task snapshot
is still available, and falls back to a complete snapshot traversal for first
runs, directory/rename/hardlink events, diff failures and the configured full
hash interval.  Content is reused by plaintext SHA1/BLAKE3; only changed
non-empty files are encrypted/uploaded.  The formal SQLite index is replaced
only after the remote catalog is verified (candidate copy + atomic switch), so
a failed backup cannot corrupt the previous index.
"""

from __future__ import annotations

import contextlib
import logging
import os
import queue
import re
import secrets
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from app.backup.blocks import (
    BLOCK_HEADER_SIZE,
    BlockMember,
    LogicalBlockSource,
    jittered_size,
)
from app.backup.scanner import ScanReport, SnapshotScanner
from app.backup.stages import (
    AdaptiveBlockSize,
    ByteUploadQueue,
    SpoolQueue,
    StageTracker,
    UploadBufferController,
    available_cpu_count,
)
from app.config import Settings
from app.crypto.file import (
    EncryptedFileSource,
    FileHeader,
    source_identity,
)
from app.database.index import (
    ContentSegment,
    EntryVersion,
    FileContent,
    IndexStore,
    ObjectRecord,
    SnapshotRecord,
)
from app.database.ledger import LedgerStore, TaskRecord
from app.database.manager import Database
from app.database.schema import CREATE_SCAN_CURRENT_SQL, CREATE_SCAN_STATE_SQL, TaskStatus
from app.errors import (
    AppError,
    BlockedError,
    IntegrityError,
    OperationCancelled,
    RateLimitedError,
    ValidationError,
    describe_error,
)
from app.hasher import Fingerprinter
from app.snapshot.catalog import CatalogCodec
from app.snapshot.layout import RemoteLayout, object_name
from app.snapshot.remote import RemoteSnapshotService, repository_lock_path
from app.snapshot.zfs import SnapshotInfo, ZfsAdapter, ZfsDiffType, snapshot_name
from app.utils.atomic import FileLock
from app.utils.time import utc_now_ns

logger = logging.getLogger(__name__)

class ProgressSink(Protocol):
    def __call__(
        self,
        phase: str,
        done: int,
        total: int,
        message: str,
        *,
        metrics: dict[str, Any] | None = None,
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class _PendingMember:
    content_id: str
    path: bytes
    header: bytes
    cipher_size: int
    plaintext_size: int
    plaintext_sha1: str
    plaintext_blake3: str


@dataclass(frozen=True, slots=True)
class _ResumeState:
    task: TaskRecord
    snapshot: SnapshotInfo
    candidate_path: Path


@dataclass(frozen=True, slots=True)
class _QueuedState:
    task: TaskRecord
    snapshot: SnapshotInfo


@dataclass(frozen=True, slots=True)
class _PreparedContent:
    fingerprint: Any
    header: bytes
    cipher_size: int
    segments: tuple[int, ...] | None = None


@dataclass(frozen=True, slots=True)
class BackupOutcome:
    task_id: str
    snapshot_id: str
    generation: int
    files: int
    uploaded_objects: int
    reused_contents: int
    bytes_uploaded: int
    scan: ScanReport


class BackupExecutor:
    def __init__(
        self,
        *,
        repo_id: str,
        dataset: str,
        source_subdir: str,
        database: Database,
        index: IndexStore,
        ledger: LedgerStore,
        layout: RemoteLayout,
        storage: Any,
        zfs: ZfsAdapter,
        settings: Settings,
        repo_key: bytes | None,
        work_dir: str | Path,
        progress: ProgressSink | None = None,
        cancel_event: Any = None,
        fault_hook: Callable[[str], None] | None = None,
        full_hash_interval_days: int = 30,
        pause_event: Any = None,
        expected_dataset_guid: str | None = None,
    ) -> None:
        self.repo_id = repo_id
        self.dataset = dataset
        self.source_subdir = source_subdir
        self.database = database
        self.index = index
        self.ledger = ledger
        self.layout = layout
        self.storage = storage
        self.zfs = zfs
        self.settings = settings
        self.repo_key = repo_key
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.progress = progress
        self.cancel_event = cancel_event
        self.fault_hook = fault_hook
        self.full_hash_interval_days = max(0, int(full_hash_interval_days))
        self._used_full_scan = False
        self.pause_event = pause_event
        self.expected_dataset_guid = expected_dataset_guid
        self.uploaded_objects = 0
        self.reused_contents = 0
        self.bytes_uploaded = 0
        self.files = 0
        self._uploaded_remote: list[tuple[str, str]] = []
        self.split_enabled = bool(
            ledger.get_config("split_enabled", settings.resources.split_enabled)
        )
        self.pack_enabled = bool(
            ledger.get_config(
                "pack_small_files_enabled",
                settings.resources.pack_small_files_enabled,
            )
        )
        self.logical_block_max = int(
            ledger.get_config(
                "logical_block_max_bytes",
                settings.resources.logical_block_max_bytes,
            )
        )
        self.small_file_max = int(
            ledger.get_config(
                "small_file_max_bytes",
                settings.resources.small_file_max_bytes,
            )
        )
        if self.logical_block_max <= BLOCK_HEADER_SIZE:
            raise ValidationError(
                "logical_block_max_bytes is too small: "
                f"value={self.logical_block_max}, header={BLOCK_HEADER_SIZE}"
            )
        adaptive_min = min(
            self.logical_block_max,
            max(1024 * 1024, self.small_file_max + BLOCK_HEADER_SIZE),
        )
        self._block_size = AdaptiveBlockSize(
            min_bytes=adaptive_min,
            max_bytes=self.logical_block_max,
        )
        legacy_jitter = float(
            ledger.get_config(
                "block_size_jitter_ratio",
                settings.resources.block_size_jitter_ratio,
            )
        )
        self.split_jitter = float(
            ledger.get_config("split_jitter_ratio", legacy_jitter)
        )
        self.pack_jitter = float(
            ledger.get_config("pack_jitter_ratio", legacy_jitter)
        )
        if not 0.0 <= self.split_jitter < 1.0:
            raise ValidationError(
                f"split_jitter_ratio must be in [0, 1): value={self.split_jitter}"
            )
        if not 0.0 <= self.pack_jitter < 1.0:
            raise ValidationError(
                f"pack_jitter_ratio must be in [0, 1): value={self.pack_jitter}"
            )
        self._pending: list[_PendingMember] = []
        self._pending_bytes = 0
        self._pending_target = 0
        self._faulted_objects: set[str] = set()
        self._upload_queue: ByteUploadQueue | None = None
        self._upload_workers: list[threading.Thread] = []
        self._upload_controller: UploadBufferController | None = None
        self._upload_error: BaseException | None = None
        self._checkpoint_queue: queue.Queue[Any] | None = None
        self._checkpoint_thread: threading.Thread | None = None
        self._checkpoint_db: Database | None = None
        self._checkpoint_error: BaseException | None = None
        self._result_lock = threading.RLock()
        self._layout_lock = threading.RLock()
        self._open_sources: list[Any] = []
        self._stages = StageTracker()
        self._prepared_queue: SpoolQueue | None = None
        self._producer_thread: threading.Thread | None = None
        self._hash_pool: ThreadPoolExecutor | None = None
        self._hash_workers = 1
        self._pipeline_stop = threading.Event()
        self._pipeline_error: BaseException | None = None
        self._scan_complete = False
        self._expected_upload_bytes = 0
        self._expected_lock = threading.Lock()
        self._scan_batch: list[tuple[Any, ...]] = []
        self._resume_lookup_enabled = False
        self._resumed = False
        self._deferred_snapshot = False
        self._pack_cpu = 1
        self._pack_executor: ThreadPoolExecutor | None = None
        self._last_progress_emit = 0.0
        with contextlib.suppress(Exception):
            self._faulted_objects = {
                fault.object_id for fault in ledger.active_faults()
            }
        self.current_snapshot_root: bytes | None = None

    # ------------------------------------------------------------------ utils
    def _report(
        self,
        phase: str,
        done: int = 0,
        total: int = 0,
        message: str = "",
        *,
        force: bool = False,
    ) -> None:
        if self.progress is None:
            return
        now = time.monotonic()
        if not force and now - self._last_progress_emit < 0.1:
            return
        self._last_progress_emit = now
        stages = self._stages.snapshot()
        if done == 0 and total == 0:
            upload = stages["UPLOAD"]
            if upload["total"]:
                done, total = upload["done"], upload["total"]
            else:
                pack = stages["PACK"]
                if pack["done"]:
                    done, total = pack["done"], pack["total"] or pack["done"]
                else:
                    scan = stages["SCAN_HASH"]
                    done, total = scan["done"], scan["total"] or scan["done"]
        metrics = {
            "stages": stages,
            "scan_complete": self._scan_complete,
            "expected_upload_bytes": self._expected_upload_bytes,
            "resumed": self._resumed,
            "deferred_snapshot": self._deferred_snapshot,
        }
        try:
            self.progress(phase, done, total, message, metrics=metrics)
        except TypeError:
            # Keep compatibility with simple external progress sinks.
            self.progress(phase, done, total, message)

    def _stage(
        self,
        key: str,
        *,
        add: int = 0,
        done: int | None = None,
        total: int | None = None,
        add_total: int = 0,
        message: str | None = None,
        state: str | None = None,
        force: bool = False,
    ) -> None:
        self._stages.update(
            key,
            add=add,
            done=done,
            total=total,
            add_total=add_total,
            message=message,
            state=state,
        )
        self._report("PROCESSING", force=force)

    def _block_target(self) -> int:
        """Adaptive logical-block/pack size for the current network."""
        bps = 0.0
        if self._upload_controller is not None:
            bps, _ = self._upload_controller.metrics()
        latency = 0.0
        getter = getattr(self.storage, "upload_latency_seconds", None)
        if callable(getter):
            with contextlib.suppress(Exception):
                latency = float(getter())
        previous = self._block_size.target_bytes
        target = self._block_size.update(bps, latency)
        if target != previous:
            self._stages.update(
                "PACK",
                message=f"目标包大小 {target / (1024 * 1024):.1f} MiB",
            )
            logger.info(
                "adaptive block target: %.1f -> %.1f MiB "
                "(egress %.2f MiB/s, latency %.3fs)",
                previous / (1024 * 1024),
                target / (1024 * 1024),
                bps / (1024 * 1024),
                latency,
            )
        return target

    def _pack_target(self) -> int:
        """Maximum payload bytes in one packed object."""
        payload = max(0, self.small_file_max)
        if payload and self.pack_jitter:
            payload = max(payload, jittered_size(payload, self.pack_jitter))
        return max(BLOCK_HEADER_SIZE + 1, BLOCK_HEADER_SIZE + payload)

    def _split_target(self) -> int:
        """Files larger than this are split into multiple objects."""
        return max(BLOCK_HEADER_SIZE + 1, self.logical_block_max)

    def _update_task(self, task_id: str, **fields: Any) -> None:
        self.ledger.update_task(task_id, **fields)

    # -------------------------------------------------------------------- run
    def run(self) -> BackupOutcome:
        if self.repo_key is None or len(self.repo_key) != 32:
            raise ValidationError(
                "a valid repository key is required before starting a backup: "
                f"repo_id={getattr(self, 'repo_id', '?')!r}, "
                f"dataset={getattr(self, 'dataset', '?')!r}"
            )
        with FileLock(repository_lock_path(self.ledger), timeout=0):
            interrupted = self.ledger.interrupt_running_tasks()
            self._recover_remote_commits()
            candidates = list(interrupted)
            seen = {task.task_id for task in candidates}
            candidates.extend(
                task
                for task in self.ledger.list_tasks(limit=20, status=TaskStatus.ABANDONED)
                if task.task_id not in seen
            )
            resume = self._find_resume(candidates)
            queued = None if resume is not None else self._find_queued()
            return self._run_locked(resume=resume, queued=queued)

    def _find_queued(self) -> _QueuedState | None:
        """Return the oldest scheduled snapshot waiting for upload."""
        try:
            tasks = self.ledger.list_tasks(limit=50, status=TaskStatus.QUEUED)
        except Exception:  # noqa: BLE001 - ledger unavailable: fall back to a new run
            return None
        for task in sorted(tasks, key=lambda item: item.started_at_ns):
            if task.task_type != "BACKUP" or not task.source_snapshot_guid:
                continue
            try:
                snapshots = self.zfs.list_snapshots(
                    prefix=f"{self.settings.zfs.snapshot_prefix}-{task.task_id}"
                )
                snapshot = next(
                    (
                        item
                        for item in snapshots
                        if item.guid == task.source_snapshot_guid
                    ),
                    None,
                )
            except Exception:  # noqa: BLE001 - snapshot lookup failure is treated as absent
                snapshot = None
            if snapshot is None:
                with contextlib.suppress(Exception):
                    self._update_task(
                        task.task_id,
                        status=TaskStatus.CANCELLED,
                        phase="CANCELLED",
                        finished_at_ns=utc_now_ns(),
                        error_code="SNAPSHOT_MISSING",
                        error_message=(
                            "queued scheduled snapshot is missing; skipping this round"
                        ),
                    )
                continue
            return _QueuedState(task=task, snapshot=snapshot)
        return None

    def _find_resume(self, abandoned: list[TaskRecord]) -> _ResumeState | None:
        """Find an interrupted backup with a usable candidate index + snapshot."""
        if not abandoned:
            return None
        try:
            live_meta = self.index.meta()
        except Exception:  # noqa: BLE001 - cannot safely resume without an index
            return None
        expected_guid = live_meta.source_dataset_guid
        live_snapshots = self.index.list_snapshots()
        live_guids = {item.source_snapshot_guid for item in live_snapshots}
        for task in sorted(abandoned, key=lambda item: item.started_at_ns, reverse=True):
            if (
                task.task_type != "BACKUP"
                or not task.temporary_index_path
                or not task.source_snapshot_guid
                or task.source_snapshot_guid in live_guids
            ):
                continue
            candidate_path = Path(task.temporary_index_path)
            if not candidate_path.is_file():
                continue
            try:
                probe = Database(candidate_path, create=False)
                try:
                    index = IndexStore(probe, self.repo_id)
                    meta = index.meta()
                    live_meta = self.index.meta()
                    if (
                        meta.source_dataset_guid != expected_guid
                        or meta.generation != live_meta.generation
                        or meta.commit_id != live_meta.commit_id
                    ):
                        continue
                    if any(
                        item.source_snapshot_guid == task.source_snapshot_guid
                        for item in index.list_snapshots()
                    ):
                        # The previous run already inserted this snapshot;
                        # continuing would need a publish-only recovery path.
                        continue
                finally:
                    probe.close()
            except Exception:  # noqa: BLE001 - damaged candidate cannot resume
                continue
            try:
                snapshots = self.zfs.list_snapshots(
                    prefix=f"{self.settings.zfs.snapshot_prefix}-"
                )
            except Exception:  # noqa: BLE001
                continue
            snapshot = next(
                (item for item in snapshots if item.guid == task.source_snapshot_guid),
                None,
            )
            if snapshot is None or snapshot.dataset != self.dataset:
                continue
            try:
                self.zfs.ensure_hold(snapshot.full_name)
            except Exception:  # noqa: BLE001
                continue
            logger.info(
                "resuming backup task %s from candidate %s and snapshot %s",
                task.task_id,
                candidate_path,
                snapshot.name,
            )
            return _ResumeState(task=task, snapshot=snapshot, candidate_path=candidate_path)
        return None

    def _recover_remote_commits(self) -> None:
        service = RemoteSnapshotService(
            repo_id=self.repo_id,
            storage=self.storage,
            ledger=self.ledger,
            index=self.index,
            layout=self.layout,
            work_dir=self.work_dir,
            retention=self.settings.retention,
            codec=CatalogCodec(self.repo_key),
        )
        recovery = service.recover_commits(lock_held=True)
        if recovery.get("problems"):
            raise BlockedError(
                "remote commit recovery failed; verify the repository before backup: "
                + "; ".join(str(item) for item in recovery["problems"][:5])
            )
        service.preflight_publish()

    def _run_locked(
        self,
        resume: _ResumeState | None = None,
        queued: _QueuedState | None = None,
    ) -> BackupOutcome:
        self._resumed = resume is not None
        self._deferred_snapshot = queued is not None
        resume_task = resume.task if resume is not None else None
        queued_task = queued.task if queued is not None else None
        task_id = (
            resume_task.task_id
            if resume_task is not None
            else queued_task.task_id
            if queued_task is not None
            else uuid.uuid4().hex[:16]
        )
        started = (
            resume_task.started_at_ns
            if resume_task is not None
            else queued_task.started_at_ns
            if queued_task is not None
            else utc_now_ns()
        )
        self._report(
            "PROCESSING",
            message=(
                f"resuming interrupted backup {task_id}"
                if resume_task is not None
                else f"processing queued scheduled snapshot {task_id}"
                if queued_task is not None
                else "starting backup"
            ),
            force=True,
        )
        if resume_task is None and queued_task is None:
            self.ledger.create_task(
                TaskRecord(
                    task_id=task_id,
                    task_type="BACKUP",
                    phase="PINNING",
                    status=TaskStatus.RUNNING,
                    started_at_ns=started,
                )
            )
        snapshot = (
            resume.snapshot
            if resume is not None
            else queued.snapshot
            if queued is not None
            else None
        )
        candidate_path: Path | None = resume.candidate_path if resume is not None else None
        candidate_db: Database | None = None
        published = False
        publish_started = False
        discard_checkpoint = False
        try:
            self._report("PINNING", message="checking ZFS and creating snapshot")
            environment = self.zfs.check_environment()
            if not environment.ok:
                raise AppError(
                    "ZFS is not ready: " + "; ".join(environment.problems)
                )
            if self.expected_dataset_guid:
                actual_guid = self.zfs.dataset_guid()
                if actual_guid != self.expected_dataset_guid:
                    raise AppError(
                        "source dataset GUID no longer matches this repository"
                    )
            if resume_task is None and queued_task is None:
                name = snapshot_name(self.settings.zfs.snapshot_prefix, task_id)
                snapshot = self.zfs.create_and_hold(name)
                self._update_task(
                    task_id,
                    phase="SCANNING",
                    source_snapshot_guid=snapshot.guid,
                )
                root = self.zfs.snapshot_mount_path(
                    snapshot.name,
                    subdir=self.source_subdir.encode("utf-8") if self.source_subdir else None,
                )
                self._report("SCANNING", message=f"scanning {root}", force=True)
                candidate_path = self.database.path.parent / (
                    f".candidate-{task_id}.db"
                )
                self.database.backup_to(candidate_path)
                self._update_task(
                    task_id, temporary_index_path=str(candidate_path)
                )
            elif resume_task is not None:
                assert snapshot is not None and candidate_path is not None
                self.zfs.ensure_hold(snapshot.full_name)
                self._update_task(
                    task_id,
                    status=TaskStatus.RUNNING,
                    phase="PROCESSING",
                    finished_at_ns=None,
                    error_code=None,
                    error_message=None,
                    temporary_index_path=str(candidate_path),
                )
                root = self.zfs.snapshot_mount_path(
                    snapshot.name,
                    subdir=self.source_subdir.encode("utf-8") if self.source_subdir else None,
                )
                self._report(
                    "PROCESSING",
                    message=f"resuming backup from {candidate_path.name}",
                    force=True,
                )
            elif queued_task is not None:
                assert snapshot is not None
                self.zfs.ensure_hold(snapshot.full_name)
                self._update_task(
                    task_id,
                    status=TaskStatus.RUNNING,
                    phase="PROCESSING",
                    finished_at_ns=None,
                    error_code=None,
                    error_message=None,
                )
                root = self.zfs.snapshot_mount_path(
                    snapshot.name,
                    subdir=self.source_subdir.encode("utf-8") if self.source_subdir else None,
                )
                candidate_path = self.database.path.parent / (
                    f".candidate-{task_id}.db"
                )
                self.database.backup_to(candidate_path)
                self._update_task(
                    task_id, temporary_index_path=str(candidate_path)
                )
                self._report(
                    "PROCESSING",
                    message=f"uploading queued snapshot {snapshot.name}",
                    force=True,
                )
            self.current_snapshot_root = os.fsencode(root)

            candidate_db = Database(
                candidate_path,
                create=resume is None and queued_task is None,
                pragmas={"synchronous": "NORMAL"},
            )
            candidate_index = IndexStore(candidate_db, self.repo_id)
            if resume is not None:
                candidate_index.ensure_content_identity_index()
                self._ensure_scan_checkpoint(candidate_db)
                self._scan_batch = []
            else:
                self._create_scan_checkpoint(candidate_db, task_id)
            previous = candidate_index.latest_snapshot()
            old_view = (
                {entry.path: entry.version for entry in candidate_index.view_entries(previous.snapshot_id)}
                if previous is not None
                else {}
            )
            candidate_index.refresh_files()
            self._resume_lookup_enabled = resume is not None
            self._pack_cpu = available_cpu_count()
            self._pack_executor = ThreadPoolExecutor(
                max_workers=self._pack_cpu,
                thread_name_prefix=f"nasb-pack-{self.repo_id[:8]}",
            )
            self._start_checkpoint(candidate_path)
            self._start_uploader()
            checkpoint_rows = (
                self._load_scan_checkpoint(candidate_db, task_id)
                if resume is not None
                else []
            )
            scan_checkpoint_complete = (
                resume is not None
                and self._scan_checkpoint_complete(candidate_db, task_id)
            )
            restored_paths: set[bytes] = set()
            incomplete_paths: list[bytes] = []
            if resume is not None:
                for row in checkpoint_rows:
                    path = bytes(row["relative_path"])
                    if row["entry_type"] == "FILE" and row["content_id"]:
                        content = candidate_index.get_content(row["content_id"])
                        if content is None or not self._content_complete(
                            candidate_index, content
                        ):
                            incomplete_paths.append(path)
                            continue
                    restored_paths.add(path)
            scanner = SnapshotScanner(root)
            diff_deletions: set[bytes] | None = None
            scan_total = 0
            if scan_checkpoint_complete:
                # The scan already finished before the interruption.  Only
                # files whose content was not fully uploaded need hashing again;
                # everything else is restored directly from the checkpoint.
                scan_iterator = (
                    scanner.scan_paths(incomplete_paths)
                    if incomplete_paths
                    else iter(())
                )
                scan_total = len(incomplete_paths)
                self._report(
                    "PROCESSING",
                    message=(
                        "scan checkpoint complete; skipping rescan"
                        if not incomplete_paths
                        else f"scan checkpoint complete; rehashing {scan_total} unfinished file(s)"
                    ),
                    force=True,
                )
            else:
                incremental = (
                    self._incremental_candidates(
                        previous, snapshot, root, old_view, candidate_index
                    )
                    if previous is not None
                    else None
                )
                if incremental is None:
                    self._used_full_scan = True
                    scan_iterator = scanner.scan()
                    self._report(
                        "PROCESSING", message=f"full scan of {root}", force=True
                    )
                else:
                    candidates, diff_deletions = incremental
                    scan_total = len(candidates)
                    scan_iterator = scanner.scan_paths(candidates)
                    self._report(
                        "PROCESSING",
                        message=f"incremental scan: {scan_total} candidates",
                        force=True,
                    )
            snapshot_id = uuid.uuid4().hex
            commit_order = (previous.commit_order + 1) if previous else 1
            snapshot_type = "INCREMENTAL" if previous else "BASE"
            versions: list[EntryVersion] = []
            entries: list[tuple[bytes, str, str | None]] = []
            seen_paths: set[bytes] = set()
            entry_count = 0
            restored_bytes = 0
            if resume is not None:
                for row in checkpoint_rows:
                    path = bytes(row["relative_path"])
                    seen_paths.add(path)
                    content_id = row["content_id"]
                    if row["entry_type"] == "FILE" and content_id:
                        content = candidate_index.get_content(content_id)
                        if content is None or not self._content_complete(
                            candidate_index, content
                        ):
                            continue
                        restored_bytes += int(content.encrypted_size)
                    version_id = f"{snapshot_id}:{uuid.uuid4().hex[:12]}"
                    version = EntryVersion(
                        entry_version_id=version_id,
                        path_id=candidate_index.get_or_create_path(path),
                        entry_type=row["entry_type"],
                        content_id=content_id,
                        link_target=row["link_target"],
                        mode=int(row["mode"]),
                        uid=int(row["uid"]),
                        gid=int(row["gid"]),
                        acl_type=row["acl_type"],
                        acl_blob=row["acl_blob"],
                        birthtime_ns=row["birthtime_ns"],
                        mtime_ns=row["mtime_ns"],
                        ctime_ns=row["ctime_ns"],
                        inode=row["inode"],
                        nlink=row["nlink"],
                    )
                    old = old_view.get(path)
                    unchanged = old is not None and _same_entry(old, version)
                    if not unchanged:
                        versions.append(version)
                        entries.append((path, "UPSERT", version_id))
                    restored_paths.add(path)
                    entry_count += 1
                    self.files += 1 if row["entry_type"] == "FILE" else 0
                if restored_paths and not scan_checkpoint_complete:
                    scan_iterator = (
                        item for item in scan_iterator if item.path not in restored_paths
                    )
                    scan_total = max(0, scan_total - len(restored_paths))
                if restored_paths:
                    self._stages.update(
                        "SCAN_HASH",
                        add=restored_bytes,
                        message=f"{entry_count} 项（已恢复）",
                    )
            base_count = entry_count
            self._start_pipeline(scan_iterator, scan_total=scan_total)
            self._update_task(task_id, phase="PROCESSING")
            # Streaming pipeline: scanning, hashing, packing and uploading run
            # concurrently; only this thread mutates the candidate index.
            # Paths are resolved in batches to avoid one SQLite transaction per
            # file, which was a major packing bottleneck for large trees.
            processed = 0
            for batch in self._iter_prepared_batches(512):
                path_ids = candidate_index.get_or_create_paths(
                    [item.path for item, _prepared in batch]
                )
                for item, prepared in batch:
                    self._wait_if_paused()
                    if self.cancel_event is not None and self.cancel_event.is_set():
                        raise OperationCancelled("backup cancelled")
                    processed += 1
                    entry_count = base_count + processed
                    self.files += 1 if item.entry_type == "FILE" else 0
                    seen_paths.add(item.path)
                    old = old_view.get(item.path)
                    content_id = self._content_for_prepared(
                        candidate_index, item, old, prepared
                    )
                    self._queue_scan_checkpoint(
                        candidate_db,
                        self._scan_checkpoint_row(task_id, item, content_id, prepared),
                    )
                    version_id = f"{snapshot_id}:{uuid.uuid4().hex[:12]}"
                    version = EntryVersion(
                        entry_version_id=version_id,
                        path_id=path_ids[item.path],
                        entry_type=item.entry_type,
                        content_id=content_id,
                        link_target=item.link_target,
                        mode=item.mode,
                        uid=item.uid,
                        gid=item.gid,
                        acl_type=item.acl_type,
                        acl_blob=item.acl_blob,
                        birthtime_ns=item.birthtime_ns,
                        mtime_ns=item.mtime_ns,
                        ctime_ns=item.ctime_ns,
                        inode=item.inode,
                        nlink=item.nlink,
                    )
                    unchanged = old is not None and _same_entry(old, version)
                    if not unchanged:
                        versions.append(version)
                        entries.append((item.path, "UPSERT", version_id))
                    if processed % 200 == 0:
                        self._report("PROCESSING", message=f"{processed} entries")
            self._flush_scan_checkpoint(candidate_db)
            self._stop_pipeline()
            if scanner.errors:
                raise AppError(
                    "snapshot scan was incomplete: " + "; ".join(scanner.errors[:5])
                )
            self._mark_scan_checkpoint_complete(candidate_db, task_id)
            if scan_checkpoint_complete:
                scan_stage = self._stages.snapshot()["SCAN_HASH"]
                self._stages.update(
                    "SCAN_HASH",
                    done=scan_stage["done"],
                    total=scan_stage["done"],
                    message=f"{entry_count} 项（已恢复，跳过重扫）",
                    state="done",
                )
            if entry_count == 0:
                self._update_task(task_id, phase="PROCESSING")
            self._flush_pending(candidate_index)
            self._stages.finish("PACK")
            self._report("PROCESSING", force=True)
            self._drain_uploads(candidate_index)
            if diff_deletions is not None:
                for path in sorted(diff_deletions - seen_paths):
                    entries.append((path, "DELETE", None))
            else:
                for path in sorted(set(old_view) - seen_paths):
                    entries.append((path, "DELETE", None))
            if versions:
                candidate_index.insert_entry_versions(versions)
            candidate_index.insert_snapshot(
                SnapshotRecord(
                    snapshot_id=snapshot_id,
                    commit_order=commit_order,
                    source_snapshot_guid=snapshot.guid,
                    source_created_at_ns=snapshot.creation_ns,
                    parent_snapshot_id=(
                        previous.snapshot_id if previous is not None else None
                    ),
                    snapshot_type=snapshot_type,
                ),
                entries,
            )
            candidate_index.refresh_files()
            self._flush_scan_checkpoint(candidate_db)
            self._clear_scan_checkpoint(candidate_db, task_id)
            self._wait_if_paused()
            if self.cancel_event is not None and self.cancel_event.is_set():
                raise OperationCancelled("backup cancelled")
            self._update_task(task_id, phase="PUBLISHING")
            self._report("PUBLISHING", message="uploading manifests/catalog")

            def switch_callback() -> None:
                nonlocal published
                published = True
                candidate_db.close()
                self.database.atomic_switch_to(candidate_path)

            publish_started = True
            service = RemoteSnapshotService(
                repo_id=self.repo_id,
                storage=self.storage,
                ledger=self.ledger,
                index=candidate_index,
                layout=self.layout,
                work_dir=self.work_dir,
                retention=self.settings.retention,
                codec=CatalogCodec(self.repo_key),
                fault_hook=self.fault_hook,
            )
            loaded = service.publish_snapshot(
                snapshot_id,
                task_id=task_id,
                switch_callback=switch_callback,
                lock_held=True,
            )
            # Apply the repository's recovery-point limit after the commit.
            with contextlib.suppress(Exception):
                limit = self.ledger.max_remote_snapshots()
                if limit is None:
                    limit = self.settings.retention.max_remote_snapshots
                if limit is not None:
                    live_service = RemoteSnapshotService(
                        repo_id=self.repo_id,
                        storage=self.storage,
                        ledger=self.ledger,
                        index=self.index,
                        layout=self.layout,
                        work_dir=self.work_dir,
                        retention=self.settings.retention,
                        codec=CatalogCodec(self.repo_key),
                    )
                    if len(live_service.list_recovery_points()) > limit:
                        live_service.set_max_remote_snapshots(limit, lock_held=True)
            final_generation = self.index.meta().generation
            if self._used_full_scan:
                self.ledger.set_config(
                    "last_full_hash_ns", utc_now_ns()
                )
            self._update_task(
                task_id,
                phase="COMPLETED",
                status=TaskStatus.COMPLETED,
                finished_at_ns=utc_now_ns(),
                temporary_index_path=None,
            )
            self._report(
                "COMPLETED",
                done=entry_count,
                total=entry_count,
                message=f"generation {loaded.catalog.generation}",
            )
            # Keep the current and previous task snapshots; remove older ones
            # owned by this task prefix.
            self._cleanup_old_snapshots(snapshot.name)
            return BackupOutcome(
                task_id=task_id,
                snapshot_id=snapshot_id,
                generation=final_generation,
                files=self.files,
                uploaded_objects=self.uploaded_objects,
                reused_contents=self.reused_contents,
                bytes_uploaded=self.bytes_uploaded,
                scan=scanner.report(entry_count),
            )
        except BaseException as exc:
            message = describe_error(exc)
            rate_limited = isinstance(exc, RateLimitedError)
            cancelled = isinstance(exc, OperationCancelled) or (
                getattr(exc, "code", "") == "CANCELLED"
            )
            interrupted = isinstance(exc, (KeyboardInterrupt, SystemExit))
            resumable = interrupted or rate_limited or publish_started
            discard_checkpoint = not resumable
            status = (
                TaskStatus.ABANDONED if interrupted or publish_started
                else TaskStatus.BLOCKED if rate_limited
                else TaskStatus.CANCELLED if cancelled
                else TaskStatus.FAILED
            )
            phase = (
                "ABANDONED" if interrupted or publish_started
                else "WAITING_RATE_LIMIT" if rate_limited
                else "CANCELLED" if cancelled
                else "FAILED"
            )
            with contextlib.suppress(Exception):
                self._update_task(
                    task_id,
                    phase=phase,
                    status=status,
                    finished_at_ns=utc_now_ns(),
                    error_code=getattr(exc, "code", "BACKUP_FAILED"),
                    error_message=message[:2000],
                    temporary_index_path=(
                        None if discard_checkpoint else str(candidate_path)
                    ),
                )
            self._stages.fail(message)
            self._report(
                phase,
                message=message,
                force=True,
            )
            self._stop_uploader()
            if discard_checkpoint and snapshot is not None:
                self._delete_uploaded_objects()
                with contextlib.suppress(Exception):
                    self.zfs.cleanup_snapshot(snapshot, expected_guid=snapshot.guid)
            raise
        finally:
            self._stop_pipeline()
            self._stop_uploader()
            if self._pack_executor is not None:
                self._pack_executor.shutdown(wait=False, cancel_futures=True)
                self._pack_executor = None
            if candidate_db is not None:
                with contextlib.suppress(Exception):
                    candidate_db.close()
            if (
                discard_checkpoint
                and candidate_path is not None
                and candidate_path.exists()
            ):
                with contextlib.suppress(OSError):
                    candidate_path.unlink()

    # --------------------------------------------------------------- contents
    def _prepare_entry(self, item: Any) -> _PreparedContent | None:
        """Fingerprint one file (runs in the hash worker thread)."""
        if item.entry_type != "FILE" or item.size == 0:
            return None
        data_path = item.data_path
        if data_path is None:
            raise IntegrityError(f"regular file has no data path: {item.path!r}")
        fingerprint = Fingerprinter().hash_file(os.fsdecode(data_path))
        if self.repo_key is None:
            raise ValidationError(
                "a repository key is required to encrypt new file contents"
            )
        with _file_source(data_path) as plaintext:
            prepared = EncryptedFileSource.create(
                plaintext,
                self.repo_key,
                chunk_size=min(
                    self.settings.resources.buffer_bytes, 16 * 1024 * 1024
                ),
            )
        segments: tuple[int, ...] | None = None
        split_target = self._split_target()
        if self.split_enabled and prepared.size > split_target:
            nominal = split_target - BLOCK_HEADER_SIZE
            remaining = prepared.size
            lengths: list[int] = []
            while remaining > 0:
                length = min(
                    remaining,
                    max(nominal, jittered_size(nominal, self.split_jitter)),
                )
                lengths.append(length)
                remaining -= length
            segments = tuple(lengths)
        return _PreparedContent(
            fingerprint=fingerprint,
            header=prepared.header_bytes,
            cipher_size=prepared.size,
            segments=segments,
        )

    def _content_complete(self, index: IndexStore, content: FileContent) -> bool:
        segments = index.segments_for_content(content.content_id)
        if not segments:
            return False
        offset = 0
        for number, segment in enumerate(segments):
            if segment.segment_no != number or segment.file_cipher_offset != offset:
                return False
            offset += segment.segment_length
        return offset == int(content.encrypted_size)

    def _reuse_expected_bytes(self, cipher_size: int) -> None:
        with self._expected_lock:
            self._expected_upload_bytes = max(
                0, self._expected_upload_bytes - cipher_size
            )
        if self._scan_complete:
            self._sync_upload_total()

    def _content_for_prepared(
        self,
        index: IndexStore,
        item: Any,
        old: EntryVersion | None,
        prepared: _PreparedContent | None,
    ) -> str | None:
        if item.entry_type != "FILE" or item.size == 0:
            return None
        if prepared is None:
            raise IntegrityError(
                "file was not prepared for upload: "
                f"path={item.path!r}, size={item.size}, repo_id={self.repo_id!r}"
            )
        fingerprint = prepared.fingerprint
        if old is not None and old.content_id and old.entry_type == "FILE":
            existing = index.get_content(old.content_id)
            old_objects = {
                segment.object_id
                for segment in index.segments_for_content(old.content_id)
            }
            if old_objects & self._faulted_objects:
                existing = None
            if (
                existing is not None
                and existing.plaintext_size == fingerprint.size
                and existing.plaintext_sha1.upper() == fingerprint.sha1.upper()
                and existing.plaintext_blake3 == fingerprint.blake3
            ):
                self.reused_contents += 1
                self._reuse_expected_bytes(prepared.cipher_size)
                return old.content_id
        # A checkpointed candidate index can already hold a fully uploaded
        # content whose entry version was not committed before interruption.
        resumable = (
            index.find_content_by_identity(
                fingerprint.size, fingerprint.sha1, fingerprint.blake3
            )
            if self._resume_lookup_enabled
            else None
        )
        if resumable is not None:
            resumable_objects = {
                segment.object_id
                for segment in index.segments_for_content(resumable.content_id)
            }
            if not (resumable_objects & self._faulted_objects) and self._content_complete(
                index, resumable
            ):
                self.reused_contents += 1
                self._reuse_expected_bytes(prepared.cipher_size)
                return resumable.content_id
        if self.repo_key is None:
            raise ValidationError(
                "a repository key is required to encrypt new file contents"
            )
        content_id = secrets.token_hex(16)
        header_raw = prepared.header
        cipher_size = prepared.cipher_size
        self._stages.start("PACK")
        pack_target = self._pack_target()
        self._stages.update(
            "PACK",
            message=f"合包目标 {pack_target / (1024 * 1024):.1f} MiB",
        )
        # Files below the configured pack threshold are packed until the
        # threshold is reached.  Larger files stay as individual objects and
        # are only split when they exceed the separate split threshold.
        can_pack = (
            self.pack_enabled
            and cipher_size <= self.small_file_max
            and BLOCK_HEADER_SIZE + cipher_size <= pack_target
        )
        if can_pack:
            if not self._pending:
                self._pending_target = pack_target
            elif (
                BLOCK_HEADER_SIZE + self._pending_bytes + cipher_size
                > self._pending_target
            ):
                self._flush_pending(index)
                self._pending_target = pack_target
            self._pending.append(
                _PendingMember(
                    content_id=content_id,
                    path=item.path,
                    header=header_raw,
                    cipher_size=cipher_size,
                    plaintext_size=fingerprint.size,
                    plaintext_sha1=fingerprint.sha1,
                    plaintext_blake3=fingerprint.blake3,
                )
            )
            self._pending_bytes += cipher_size
            self._stage("PACK", add=cipher_size)
            return content_id

        # Any non-packed file seals the pending pack first to preserve the
        # scan/consumption ordering and fixed layout.
        if self._pending:
            self._flush_pending(index)
        self._upload_file_content(
            index,
            content_id=content_id,
            path=item.data_path or item.path,
            header=header_raw,
            cipher_size=cipher_size,
            fingerprint=fingerprint,
            segments=prepared.segments,
        )
        return content_id

    def _upload_file_content(
        self,
        index: IndexStore,
        *,
        content_id: str,
        path: bytes,
        header: bytes,
        cipher_size: int,
        fingerprint: Any,
        segments: tuple[int, ...] | None = None,
    ) -> None:
        FileHeader.decode(header)
        plaintext = _file_source(path)
        source = EncryptedFileSource.from_header(
            plaintext, self.repo_key, header
        )
        self._open_sources.append(source)
        content = FileContent(
            content_id=content_id,
            plaintext_size=fingerprint.size,
            plaintext_sha1=fingerprint.sha1,
            plaintext_blake3=fingerprint.blake3,
            encrypted_size=cipher_size,
            crypto_format_version=1,
            encrypted_header=header,
        )
        # Persist the content row once; split blocks only add object/segments.
        index.upsert_file_contents([content])
        if not self.split_enabled:
            self._stage("PACK", add=cipher_size)
            self._enqueue_block(
                index,
                members=[BlockMember(source, 0, source.size)],
                contents=[],
                segment_specs=[(content_id, 0, 0, 0, source.size)],
                persist_contents=False,
            )
            return
        offset = 0
        lengths = list(segments or ())
        if not lengths:
            split_target = self._split_target()
            if source.size <= split_target:
                lengths = [source.size]
            else:
                nominal = split_target - BLOCK_HEADER_SIZE
                while offset < source.size:
                    lengths.append(
                        min(
                            source.size - offset,
                            max(nominal, jittered_size(nominal, self.split_jitter)),
                        )
                    )
                    offset += lengths[-1]
        offset = 0
        for segment_no, length in enumerate(lengths):
            if length <= 0 or offset + length > source.size:
                raise IntegrityError("prepared split segment exceeds file ciphertext")
            self._stage("PACK", add=length)
            self._enqueue_block(
                index,
                members=[BlockMember(source, offset, length, offset)],
                contents=[],
                segment_specs=[(content_id, segment_no, offset, 0, length)],
                persist_contents=False,
            )
            offset += length
        if offset != source.size:
            raise IntegrityError("prepared split segments do not cover file ciphertext")

    def _incremental_candidates(
        self, previous: SnapshotRecord, snapshot: Any, root: Path,
        old_view: dict[bytes, EntryVersion], index: IndexStore,
    ) -> tuple[list[bytes], set[bytes]] | None:
        """Return diff candidates or ``None`` when a full scan is required.

        Only file/symlink additions, modifications and removals are accepted.
        Directory changes, renames, hardlink topology changes, unknown type
        columns and any diff failure fall back to a complete verification scan.
        """
        if self.full_hash_interval_days <= 0:
            return None
        last_full = int(self.ledger.get_config("last_full_hash_ns", 0) or 0)
        if last_full and (
            utc_now_ns() - last_full
            >= self.full_hash_interval_days * 86400 * 1_000_000_000
        ):
            logger.info("periodic full hash is due; full scan")
            return None
        old = None
        try:
            for item in self.zfs.list_snapshots():
                if item.guid == previous.source_snapshot_guid:
                    old = item
                    break
        except Exception:
            return None
        if old is None:
            logger.info("previous task snapshot is no longer available; full scan")
            return None
        try:
            mountpoint = self.zfs.get_property(self.dataset, "mountpoint").rstrip("/")
        except Exception:
            return None
        if not mountpoint or mountpoint == "-":
            return None
        prefix = mountpoint.encode() + b"/"
        sub = self.source_subdir.strip("/").encode()
        if sub:
            prefix += sub + b"/"
        candidates: set[bytes] = set()
        deletions: set[bytes] = set()
        # A current path whose object is known missing/corrupt must be
        # re-encrypted and re-uploaded even if the source content is unchanged.
        for path, version in old_view.items():
            if not version.content_id:
                continue
            objects = {
                segment.object_id
                for segment in index.segments_for_content(version.content_id)
            }
            if objects & self._faulted_objects:
                candidates.add(path)
        matched = 0
        try:
            diff = self.zfs.diff(old, snapshot)
        except Exception as exc:  # noqa: BLE001
            logger.warning("zfs diff failed; full scan: %s", exc)
            return None
        for entry in diff:
            if entry.kind == ZfsDiffType.RENAMED or entry.link_delta is not None:
                logger.info("directory/hardlink diff event; full scan")
                return None
            paths = [entry.path]
            if entry.new_path is not None:
                paths.append(entry.new_path)
            for raw in paths:
                if not raw.startswith(prefix):
                    continue
                matched += 1
                relative = b"/" + raw[len(prefix):]
                if entry.kind == ZfsDiffType.REMOVED:
                    if entry.file_type == "D":
                        return None
                    deletions.add(relative)
                else:
                    if entry.file_type not in {"F", "L"}:
                        return None
                    candidates.add(relative)
        # A changed path that is also listed as removed is ambiguous.
        if candidates & deletions:
            return None
        if diff and not matched and not sub:
            # Paths were not under the dataset mountpoint: the diff format is
            # not what this adapter expects, so fall back rather than miss data.
            return None
        return sorted(candidates), deletions

    def _pack_concurrency(self) -> int:
        bps = 0.0
        if self._upload_controller is not None:
            bps, _ = self._upload_controller.metrics()
        by_speed = 1 + int(bps / (8 * 1024 * 1024))
        return max(1, min(self._pack_cpu, by_speed))

    def _prepare_pending_member(
        self, member: _PendingMember
    ) -> tuple[EncryptedFileSource, BlockMember, FileContent]:
        plaintext = _file_source(
            os.fsencode(self._resolve_original_path(member.path))
        )
        try:
            source = EncryptedFileSource.from_header(
                plaintext, self.repo_key, member.header
            )
        except BaseException:
            with contextlib.suppress(Exception):
                plaintext.close()
            raise
        return (
            source,
            BlockMember(source, 0, member.cipher_size),
            FileContent(
                content_id=member.content_id,
                plaintext_size=member.plaintext_size,
                plaintext_sha1=member.plaintext_sha1,
                plaintext_blake3=member.plaintext_blake3,
                encrypted_size=member.cipher_size,
                crypto_format_version=1,
                encrypted_header=member.header,
            ),
        )

    def _flush_pending(self, index: IndexStore) -> None:
        if not self._pending:
            return
        members: list[_PendingMember] = list(self._pending)
        self._pending.clear()
        self._pending_bytes = 0
        self._pending_target = 0
        if self._pack_executor is not None and len(members) > 1:
            gate = threading.BoundedSemaphore(self._pack_concurrency())

            def prepare(member: _PendingMember):
                with gate:
                    return self._prepare_pending_member(member)

            prepared = []
            chunk_size = max(16, min(128, len(members)))
            for start in range(0, len(members), chunk_size):
                chunk = members[start : start + chunk_size]
                prepared.extend(self._pack_executor.map(prepare, chunk))
                self._stages.update(
                    "PACK",
                    message=f"整理 {len(prepared)}/{len(members)} 项",
                )
                self._report("PROCESSING", force=True)
        else:
            prepared = [self._prepare_pending_member(member) for member in members]
        block_members = []
        contents = []
        segment_specs = []
        block_offset = 0
        for member, (source, block_member, content) in zip(members, prepared, strict=True):
            self._open_sources.append(source)
            block_members.append(block_member)
            contents.append(content)
            segment_specs.append(
                (member.content_id, 0, 0, block_offset, member.cipher_size)
            )
            block_offset += member.cipher_size
        self._enqueue_block(
            index,
            members=block_members,
            contents=contents,
            segment_specs=segment_specs,
        )


    # ------------------------------------------------------------- pipeline
    def _start_pipeline(self, scan_iterator: Any, *, scan_total: int = 0) -> None:
        self._pipeline_stop.clear()
        self._pipeline_error = None
        self._hash_workers = available_cpu_count()
        self._hash_pool = ThreadPoolExecutor(
            max_workers=self._hash_workers,
            thread_name_prefix=f"nasb-hash-{self.repo_id[:8]}",
        )
        self._prepared_queue = SpoolQueue(
            self.work_dir / f"producer-{uuid.uuid4().hex}.spool"
        )
        self._stages.start("SCAN_HASH")
        if scan_total:
            self._stages.update("SCAN_HASH", message=f"0 / {scan_total} 项")
        logger.info(
            "scan/hash pipeline uses %d worker(s) on %s",
            self._hash_workers,
            "all available CPUs",
        )
        self._producer_thread = threading.Thread(
            target=self._scan_hash_worker,
            args=(scan_iterator,),
            name=f"nasb-producer-{self.repo_id[:8]}",
            daemon=True,
        )
        self._producer_thread.start()
        self._report("PROCESSING", force=True)

    def _hash_entry(self, item: Any) -> _PreparedContent | None:
        prepared = self._prepare_entry(item)
        if prepared is not None:
            self._stages.update("SCAN_HASH", add=prepared.cipher_size)
            with self._expected_lock:
                self._expected_upload_bytes += prepared.cipher_size
            self._report("PROCESSING")
        return prepared

    def _sync_upload_total(self, *, force: bool = False) -> None:
        """Publish the now-known upload byte total and let the UI show ETA."""
        with self._expected_lock:
            expected = self._expected_upload_bytes
        current = self._stages.snapshot()["UPLOAD"]["done"]
        self._stages.update("UPLOAD", total=max(expected, current))
        self._report("PROCESSING", force=force)

    def _scan_hash_worker(self, scan_iterator: Any) -> None:
        """Walk the tree and hash files concurrently; output order is preserved."""
        assert self._prepared_queue is not None
        assert self._hash_pool is not None
        count = 0
        pending: deque[tuple[Any, Future[Any] | None]] = deque()
        limit = max(2, self._hash_workers * 2)

        def write_one() -> None:
            item, future = pending.popleft()
            prepared = future.result() if future is not None else None
            self._prepared_queue.put((item, prepared))

        try:
            for item in scan_iterator:
                if self._pipeline_stop.is_set():
                    return
                self._wait_if_paused()
                if item.entry_type == "FILE" and item.size > 0:
                    future = self._hash_pool.submit(self._hash_entry, item)
                else:
                    future = None
                pending.append((item, future))
                if len(pending) >= limit:
                    write_one()
                if item.entry_type == "FILE":
                    count += 1
                self._stages.update("SCAN_HASH", message=f"{count} 项")
                self._report("PROCESSING")
            while pending:
                write_one()
            self._stages.finish("SCAN_HASH", message=f"{count} 项")
            self._scan_complete = True
            self._sync_upload_total(force=True)
            self._prepared_queue.finish()
        except BaseException as exc:  # noqa: BLE001 - forwarded to the packer
            self._pipeline_error = exc
            self._stages.fail(str(exc))
            if self._prepared_queue is not None:
                self._prepared_queue.finish()

    def _iter_prepared(self):
        assert self._prepared_queue is not None
        while True:
            payload = self._prepared_queue.get()
            if payload is None:
                if self._pipeline_error is not None:
                    raise self._pipeline_error
                return
            yield payload

    def _iter_prepared_batches(self, size: int):
        batch = []
        for payload in self._iter_prepared():
            batch.append(payload)
            if len(batch) >= size:
                yield batch
                batch = []
        if batch:
            yield batch

    def _stop_pipeline(self) -> None:
        self._pipeline_stop.set()
        if self._prepared_queue is not None:
            self._prepared_queue.close()
        if self._hash_pool is not None:
            self._hash_pool.shutdown(wait=False, cancel_futures=True)
            self._hash_pool = None
        if self._producer_thread is not None:
            self._producer_thread.join(timeout=15)
        self._producer_thread = None
        self._prepared_queue = None

    def _iter_prepared(self):
        assert self._prepared_queue is not None
        while True:
            payload = self._prepared_queue.get()
            if payload is None:
                if self._pipeline_error is not None:
                    raise self._pipeline_error
                return
            yield payload

    def _stop_pipeline(self) -> None:
        self._pipeline_stop.set()
        if self._prepared_queue is not None:
            self._prepared_queue.close()
        if self._producer_thread is not None:
            self._producer_thread.join(timeout=15)
        self._producer_thread = None
        self._prepared_queue = None

    def _resolve_original_path(self, relative_path: bytes) -> bytes:
        if self.current_snapshot_root is None:
            raise IntegrityError(
                f"snapshot root is not set: repo_id={self.repo_id!r}, "
                f"dataset={self.dataset!r}"
            )
        return os.path.join(self.current_snapshot_root, relative_path.lstrip(b"/"))

    def _ensure_scan_checkpoint(self, database: Database) -> None:
        with database.transaction() as conn:
            conn.execute(CREATE_SCAN_CURRENT_SQL)
            conn.execute(CREATE_SCAN_STATE_SQL)

    def _create_scan_checkpoint(self, database: Database, task_id: str) -> None:
        with database.transaction() as conn:
            conn.execute(CREATE_SCAN_CURRENT_SQL)
            conn.execute(CREATE_SCAN_STATE_SQL)
            conn.execute("DELETE FROM scan_current WHERE task_id = ?", (task_id,))
            conn.execute(
                "INSERT OR REPLACE INTO scan_state(task_id, complete) VALUES(?, 0)",
                (task_id,),
            )
        self._scan_batch = []

    def _scan_checkpoint_complete(self, database: Database, task_id: str) -> bool:
        row = database.connection.execute(
            "SELECT complete FROM scan_state WHERE task_id = ?", (task_id,)
        ).fetchone()
        return bool(row and int(row[0]))

    def _mark_scan_checkpoint_complete(
        self, database: Database, task_id: str
    ) -> None:
        with database.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO scan_state(task_id, complete) VALUES(?, 1)",
                (task_id,),
            )

    def _scan_checkpoint_row(
        self, task_id: str, item: Any, content_id: str | None, prepared: Any
    ) -> tuple[Any, ...]:
        fingerprint = prepared.fingerprint if prepared is not None else None
        return (
            task_id,
            item.path,
            item.entry_type,
            content_id,
            item.link_target,
            int(item.mode),
            int(item.uid),
            int(item.gid),
            item.acl_type,
            item.acl_blob,
            item.birthtime_ns,
            item.mtime_ns,
            item.ctime_ns,
            item.inode,
            item.nlink,
            int(item.size),
            fingerprint.sha1 if fingerprint is not None else None,
            fingerprint.blake3 if fingerprint is not None else None,
        )

    def _queue_scan_checkpoint(self, database: Database, row: tuple[Any, ...]) -> None:
        self._scan_batch.append(row)
        if len(self._scan_batch) >= 500:
            self._flush_scan_checkpoint(database)

    def _flush_scan_checkpoint(self, database: Database) -> None:
        if not self._scan_batch:
            return
        rows = self._scan_batch
        self._scan_batch = []
        with database.transaction() as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO scan_current("
                "task_id, relative_path, entry_type, content_id, link_target, "
                "mode, uid, gid, acl_type, acl_blob, birthtime_ns, mtime_ns, "
                "ctime_ns, inode, nlink, size, plaintext_sha1, plaintext_blake3"
                ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )

    def _load_scan_checkpoint(
        self, database: Database, task_id: str
    ) -> list[Any]:
        return database.connection.execute(
            "SELECT task_id, relative_path, entry_type, content_id, link_target, "
            "mode, uid, gid, acl_type, acl_blob, birthtime_ns, mtime_ns, "
            "ctime_ns, inode, nlink, size, plaintext_sha1, plaintext_blake3 "
            "FROM scan_current WHERE task_id = ?",
            (task_id,),
        ).fetchall()

    def _clear_scan_checkpoint(self, database: Database, task_id: str) -> None:
        with database.transaction() as conn:
            conn.execute("DELETE FROM scan_current WHERE task_id = ?", (task_id,))

    def _start_checkpoint(self, index_path: Path) -> None:
        if self._checkpoint_queue is not None:
            return
        self._checkpoint_queue = queue.Queue()
        self._checkpoint_db = Database(
            index_path, create=False, pragmas={"synchronous": "NORMAL"}
        )
        checkpoint_index = IndexStore(self._checkpoint_db, self.repo_id)
        self._checkpoint_thread = threading.Thread(
            target=self._checkpoint_worker,
            args=(checkpoint_index,),
            name=f"nasb-checkpoint-{self.repo_id[:8]}",
            daemon=True,
        )
        self._checkpoint_thread.start()

    def _checkpoint_worker(self, checkpoint_index: IndexStore) -> None:
        assert self._checkpoint_queue is not None
        while True:
            item = self._checkpoint_queue.get()
            try:
                if item is None:
                    return
                if self._checkpoint_error is not None:
                    continue
                object_id, uploaded, size, sha1, segment_specs = item
                with checkpoint_index.db.transaction() as conn:
                    checkpoint_index.upsert_objects(
                        [
                            ObjectRecord(
                                object_id=object_id,
                                object_kind="DATA",
                                layout_version=1,
                                remote_parent_id=uploaded.parent_id,
                                remote_file_id=uploaded.file_id,
                                remote_name=uploaded.name,
                                pick_code=uploaded.pick_code,
                                ciphertext_size=size,
                                ciphertext_sha1=sha1,
                                verified_at_ns=utc_now_ns(),
                            )
                        ],
                        conn=conn,
                    )
                    checkpoint_index.insert_content_segments(
                        [
                            ContentSegment(
                                content_id=content_id,
                                segment_no=segment_no,
                                object_id=object_id,
                                file_cipher_offset=file_offset,
                                object_offset=BLOCK_HEADER_SIZE + block_offset,
                                segment_length=length,
                            )
                            for (
                                content_id,
                                segment_no,
                                file_offset,
                                block_offset,
                                length,
                            ) in segment_specs
                        ],
                        conn=conn,
                    )
                with self._result_lock:
                    self.uploaded_objects += 1
                    self.bytes_uploaded += size
            except BaseException as exc:  # noqa: BLE001 - surfaced to the producer
                if self._checkpoint_error is None:
                    self._checkpoint_error = exc
            finally:
                self._checkpoint_queue.task_done()

    def _stop_checkpoint(self) -> None:
        queue_ref = self._checkpoint_queue
        if queue_ref is None:
            return
        queue_ref.join()
        queue_ref.put(None)
        if self._checkpoint_thread is not None:
            self._checkpoint_thread.join(timeout=60)
        if self._checkpoint_db is not None:
            self._checkpoint_db.close()
        self._checkpoint_queue = None
        self._checkpoint_thread = None
        self._checkpoint_db = None
        if self._checkpoint_error is not None:
            raise self._checkpoint_error

    def _raise_checkpoint_error(self) -> None:
        if self._checkpoint_error is not None:
            raise self._checkpoint_error

    def _start_uploader(self) -> None:
        if self._upload_queue is not None:
            return
        min_bytes = max(1, int(self.settings.resources.upload_buffer_min_bytes))
        max_bytes = max(
            min_bytes, int(self.settings.resources.upload_buffer_max_bytes)
        )
        workers = max(1, min(4, int(self.settings.cloud115.account_concurrency)))
        self._upload_queue = ByteUploadQueue(min_bytes)
        self._upload_controller = UploadBufferController(
            self._upload_queue,
            min_bytes=min_bytes,
            max_bytes=max_bytes,
        )
        self._stages.start("UPLOAD")
        self._upload_workers = [
            threading.Thread(
                target=self._upload_worker,
                name=f"nasb-upload-{self.repo_id[:8]}-{index}",
                daemon=True,
            )
            for index in range(workers)
        ]
        for thread in self._upload_workers:
            thread.start()

    def _raise_upload_error(self) -> None:
        if self._upload_error is not None:
            raise self._upload_error

    def _enqueue_block(
        self,
        index: IndexStore,
        *,
        members: list[BlockMember],
        contents: list[FileContent],
        segment_specs: list[tuple[str, int, int, int, int]],
        persist_contents: bool = True,
    ) -> None:
        self._raise_upload_error()
        self._raise_checkpoint_error()
        if self._upload_queue is None:
            raise IntegrityError(
                f"uploader was not started: repo_id={self.repo_id!r}"
            )
        block = LogicalBlockSource(members)
        object_id = secrets.token_hex(16)
        # Content metadata is written by the producer; object/segment rows are
        # written after the uploader has verified the object so the candidate
        # index never references an unverified object.
        if persist_contents and contents:
            index.upsert_file_contents(contents)
        job = (block, object_id, segment_specs)
        # A full byte budget blocks the packer; show that explicitly so the
        # stage does not look frozen while uploads drain.
        self._stages.update("PACK", message="等待上传缓冲")
        self._report("PROCESSING", force=True)
        self._upload_queue.put(job, block.size)
        self._stages.update(
            "PACK",
            message=f"已入队 {block.size / (1024 * 1024):.1f} MiB",
        )
        self._report("PROCESSING")

    def _upload_worker(self) -> None:
        assert self._upload_queue is not None
        while True:
            job, size, enqueued_at = self._upload_queue.get()
            try:
                if job is None:
                    return
                if self._upload_error is not None:
                    continue
                if self.cancel_event is not None and self.cancel_event.is_set():
                    raise OperationCancelled("backup cancelled")
                block, object_id, segment_specs = job
                if self._upload_controller is not None:
                    self._upload_controller.observe_wait(
                        max(0.0, time.monotonic() - enqueued_at)
                    )
                state = {"done": 0}

                def on_progress(done: int, total: int, _state: dict[str, int] = state) -> None:
                    current = max(0, int(done))
                    delta = current - _state["done"]
                    if delta > 0:
                        _state["done"] = current
                    if delta > 0:
                        self._stages.update("UPLOAD", add=delta)
                        if self._upload_controller is not None:
                            self._upload_controller.record_bytes(delta)
                        self._report("PROCESSING")

                size, sha1, prefix = source_identity(block)
                with self._layout_lock:
                    folder_id = self.layout.object_folder(self.storage, object_id)
                uploaded = self.storage.upload_source(
                    folder_id,
                    object_name(object_id),
                    block,
                    sha1=sha1,
                    prefix_sha1=prefix,
                    content_type="application/octet-stream",
                    progress=on_progress,
                ).info
                if not uploaded.matches(size=size, sha1=sha1):
                    raise IntegrityError(
                        "uploaded logical block identity mismatch: "
                        f"object_id={object_id!r}, expected_size={size}, "
                        f"expected_sha1={sha1}, actual_size={uploaded.size}, "
                        f"actual_sha1={uploaded.sha1}, "
                        f"remote_file_id={uploaded.file_id!r}"
                    )
                remaining = max(0, size - state["done"])
                if remaining:
                    self._stages.update("UPLOAD", add=remaining)
                    if self._upload_controller is not None:
                        self._upload_controller.record_bytes(remaining)
                if self._upload_controller is not None:
                    previous = self._upload_queue.capacity_bytes
                    capacity, bps, avg_wait = self._upload_controller.maybe_adjust()
                    if capacity != previous:
                        logger.info(
                            "adaptive upload buffer: %.1f -> %.1f MiB "
                            "(egress %.2f MiB/s, avg wait %.2fs)",
                            previous / (1024 * 1024),
                            capacity / (1024 * 1024),
                            bps / (1024 * 1024),
                            avg_wait,
                        )
                with self._result_lock:
                    self._uploaded_remote.append(
                        (uploaded.parent_id, uploaded.file_id)
                    )
                assert self._checkpoint_queue is not None
                self._checkpoint_queue.put(
                    (object_id, uploaded, size, sha1, segment_specs)
                )
                if self.fault_hook is not None:
                    self.fault_hook("after_upload_object")
            except BaseException as exc:  # noqa: BLE001 - surfaced to producer
                if self._upload_error is None:
                    self._upload_error = exc
            finally:
                self._upload_queue.task_done()

    def _drain_uploads(self, index: IndexStore) -> None:
        if self._upload_queue is None:
            return
        try:
            self._upload_queue.join()
            self._upload_queue.close()
            for thread in self._upload_workers:
                thread.join(timeout=60)
            self._stop_checkpoint()
            self._stages.finish("UPLOAD")
            self._report("PROCESSING", force=True)
            self._raise_upload_error()
        finally:
            self._close_sources()

    def _stop_uploader(self) -> None:
        if self._upload_queue is None:
            self._close_sources()
            return
        # Drop queued work, then let in-flight uploads finish before closing the
        # plaintext sources they may still be reading.
        with contextlib.suppress(Exception):
            self._upload_queue.drain()
        with contextlib.suppress(Exception):
            self._upload_queue.close()
        for thread in self._upload_workers:
            thread.join(timeout=60)
        with contextlib.suppress(Exception):
            self._stop_checkpoint()
        self._close_sources()
        self._upload_workers = []
        self._upload_queue = None
        self._upload_controller = None

    def _close_sources(self) -> None:
        for source in self._open_sources:
            with contextlib.suppress(Exception):
                source.plaintext.close()
        self._open_sources.clear()

    def _delete_uploaded_objects(self) -> None:
        # Batch by parent: one delete call per parent instead of one per object.
        # A failed backup can have hundreds of part/object uploads; issuing a
        # request per object trips the account rate limiter and starves the
        # next backup for minutes.
        grouped: dict[str, list[str]] = {}
        for parent_id, file_id in self._uploaded_remote:
            grouped.setdefault(parent_id, []).append(file_id)
        for parent_id, file_ids in grouped.items():
            for start in range(0, len(file_ids), 50):
                with contextlib.suppress(Exception):
                    self.storage.delete_files(parent_id, file_ids[start:start + 50])

    def _wait_if_paused(self) -> None:
        while self.pause_event is not None and self.pause_event.is_set():
            if self.cancel_event is not None and self.cancel_event.is_set():
                raise OperationCancelled("backup cancelled")
            self._report("PAUSED", message="backup paused")
            time.sleep(0.2)

    # ------------------------------------------------------------- cleanup
    def _cleanup_old_snapshots(self, current_name: str) -> None:
        try:
            if (
                self.expected_dataset_guid
                and self.zfs.dataset_guid() != self.expected_dataset_guid
            ):
                return
            prefix = self.settings.zfs.snapshot_prefix
            pattern = re.compile(
                rf"{re.escape(prefix)}-([0-9a-f]{{16}})-[0-9]{{8}}T[0-9]{{6}}Z"
            )
            snapshots = []
            completed = []
            for item in self.zfs.list_snapshots(prefix=f"{prefix}-"):
                match = pattern.fullmatch(item.name)
                if item.dataset != self.dataset or match is None or not item.guid:
                    continue
                task = self.ledger.get_task(match[1])
                if (
                    task is not None
                    and task.task_type == "BACKUP"
                    and task.source_snapshot_guid == item.guid
                ):
                    snapshots.append(item)
                    if item.name != current_name and task.status == TaskStatus.COMPLETED:
                        completed.append(item)
            previous = max(completed, key=lambda item: item.creation_ns, default=None)
        except (AppError, OSError):
            logger.warning("could not enumerate owned ZFS snapshots for cleanup", exc_info=True)
            return
        for item in snapshots:
            if item.name == current_name or item == previous:
                continue
            try:
                self.zfs.cleanup_snapshot(item, expected_guid=item.guid, require_hold=True)
            except (AppError, OSError):
                logger.warning("retaining ZFS snapshot %s after cleanup failure", item.name, exc_info=True)


def _file_source(path: bytes):
    from app.utils.streams import FilePayloadSource

    return FilePayloadSource(os.fsdecode(path))


def _same_entry(old: EntryVersion, new: EntryVersion) -> bool:
    return (
        old.entry_type == new.entry_type
        and old.content_id == new.content_id
        and old.link_target == new.link_target
        and old.mode == new.mode
        and old.uid == new.uid
        and old.gid == new.gid
        and old.acl_type == new.acl_type
        and old.acl_blob == new.acl_blob
        and old.mtime_ns == new.mtime_ns
        and old.nlink == new.nlink
    )

"""Web/CLI adapter that runs :class:`BackupExecutor` as a background job."""

from __future__ import annotations

import contextlib
import threading
import uuid
from dataclasses import replace
from typing import Any

from app.backup.engine import BackupExecutor
from app.database.ledger import TaskRecord
from app.database.schema import TaskStatus
from app.errors import BlockedError, OperationCancelled
from app.snapshot.layout import RemoteLayout
from app.snapshot.zfs import ZfsAdapter, snapshot_name
from app.utils.time import utc_now_ns


class ExecutableBackupEngine:
    """Default ``BackupEngine`` implementation for the console.

    It deliberately holds no long-lived database/cloud objects; each job opens
    the repository, performs the snapshot/scan/upload/commit sequence and
    closes its handles.  Cancellation is cooperative between files.
    """

    def __init__(self, context: Any) -> None:
        self.context = context
        self._cancel: dict[str, threading.Event] = {}
        self._pause: dict[str, threading.Event] = {}
        self._lock = threading.RLock()

    def request_backup(self, record) -> str:
        if self.context.runtime.dataset_key(record.dataset) is None:
            raise BlockedError(
                "a dataset key is required before starting a backup: "
                f"dataset={record.dataset!r}, repo_id={record.repo_id!r}"
            )
        self._check_source_binding(self.context.effective_settings().zfs, record.dataset)
        event = threading.Event()
        pause = threading.Event()
        def operation(job_id: str) -> dict[str, Any]:
            try:
                return self._run(record.repo_id, job_id, event, pause)
            finally:
                self._clear_controls(record.repo_id, event)

        with self._lock:
            if record.repo_id in self._cancel:
                raise BlockedError(
                    f"a backup is already queued or running: repo_id={record.repo_id!r}"
                )
            self._cancel[record.repo_id] = event
            self._pause[record.repo_id] = pause
            try:
                return self.context.submit(
                    record.repo_id, "backup", operation, message="backup requested"
                )
            except BaseException:
                self._clear_controls(record.repo_id, event)
                raise

    def take_scheduled_snapshot(self, record) -> str:
        """Create and hold a scheduled ZFS snapshot without starting upload.

        The snapshot is registered as a QUEUED backup task.  Once the current
        job finishes, the scheduler (or startup recovery) starts that task and
        the executor uploads this exact snapshot instead of taking another one.
        """
        ctx = self.context
        effective = ctx.effective_settings()
        self._check_source_binding(effective.zfs, record.dataset)
        handle = ctx.open_repo(record.repo_id)
        queued = handle.ledger.list_tasks(limit=10, status=TaskStatus.QUEUED)
        if len(queued) >= 3:
            raise BlockedError(
                "too many scheduled snapshots are already queued: "
                f"repo_id={record.repo_id!r}, queued={len(queued)}"
            )
        zfs = ZfsAdapter(replace(effective.zfs, dataset=record.dataset))
        task_id = uuid.uuid4().hex[:16]
        name = snapshot_name(effective.zfs.snapshot_prefix, task_id)
        snapshot = zfs.create_and_hold(name)
        try:
            handle.ledger.create_task(
                TaskRecord(
                    task_id=task_id,
                    task_type="BACKUP",
                    phase="QUEUED",
                    status=TaskStatus.QUEUED,
                    source_snapshot_guid=snapshot.guid,
                    started_at_ns=utc_now_ns(),
                    error_message=(
                        "scheduled snapshot queued while the previous backup was running"
                    ),
                )
            )
        except BaseException:
            with contextlib.suppress(Exception):
                zfs.release(
                    snapshot.full_name, expected_guid=snapshot.guid
                )
            with contextlib.suppress(Exception):
                zfs.destroy_snapshot(snapshot, expected_guid=snapshot.guid)
            raise
        ctx.audit.record(
            "task.snapshot_queued",
            target=record.repo_id,
            details={"task_id": task_id, "snapshot": snapshot.full_name},
        )
        return task_id

    def _clear_controls(self, repo_id: str, event: threading.Event) -> None:
        with self._lock:
            if self._cancel.get(repo_id) is event:
                self._cancel.pop(repo_id, None)
                self._pause.pop(repo_id, None)

    def pause(self, repo_id: str) -> None:
        with self._lock:
            event = self._pause.get(repo_id)
        if event is None:
            raise BlockedError(
                f"no backup is running for this repository: repo_id={repo_id!r}"
            )
        event.set()

    def resume(self, repo_id: str) -> None:
        with self._lock:
            event = self._pause.get(repo_id)
        if event is None:
            raise BlockedError(
                f"no backup is running for this repository: repo_id={repo_id!r}"
            )
        event.clear()

    def cancel(self, repo_id: str) -> None:
        with self._lock:
            event = self._cancel.get(repo_id)
        if event is None:
            raise BlockedError(
                f"no backup is running for this repository: repo_id={repo_id!r}"
            )
        event.set()

    @staticmethod
    def _check_source_binding(settings, dataset: str) -> None:
        if settings.mount_root is not None and settings.dataset != dataset:
            raise BlockedError(
                "the explicit ZFS mount root belongs to the configured dataset only: "
                f"dataset={dataset!r}, mount_root_dataset={settings.dataset!r}"
            )

    def _run(
        self, repo_id: str, job_id: str,
        cancel_event: threading.Event, pause_event: threading.Event,
    ) -> dict[str, Any]:
        ctx = self.context
        record = ctx.registry.get(repo_id)
        repo_key = ctx.runtime.dataset_key(record.dataset)
        if repo_key is None:
            raise BlockedError(
                "a dataset key is required before starting a backup: "
                f"dataset={record.dataset!r}, repo_id={record.repo_id!r}"
            )
        effective = ctx.effective_settings()
        self._check_source_binding(effective.zfs, record.dataset)
        handle = ctx.open_repo(repo_id)
        storage = ctx.storage()
        layout = RemoteLayout.load(handle.ledger)
        if layout is None:
            layout = RemoteLayout.ensure(
                storage=storage,
                ledger=handle.ledger,
                repo_id=repo_id,
                root_id=record.remote_root_id,
            )
        zfs = ZfsAdapter(replace(effective.zfs, dataset=record.dataset))

        def progress(
            phase: str,
            done: int,
            total: int,
            message: str,
            *,
            metrics: dict | None = None,
        ) -> None:
            if cancel_event.is_set():
                raise OperationCancelled("backup cancelled")
            ctx.progress.update(
                job_id,
                phase=phase,
                done=done,
                total=total,
                message=message,
                metrics=metrics,
            )

        executor = BackupExecutor(
            repo_id=repo_id,
            dataset=record.dataset,
            source_subdir=record.source_subdir,
            database=handle.database,
            index=handle.index,
            ledger=handle.ledger,
            layout=layout,
            storage=storage,
            zfs=zfs,
            settings=effective,
            repo_key=repo_key,
            work_dir=effective.paths.temp_dir / "backup" / repo_id,
            progress=progress,
            cancel_event=cancel_event,
            full_hash_interval_days=record.full_hash_interval_days,
            pause_event=pause_event,
            expected_dataset_guid=record.source_dataset_guid,
        )
        try:
            outcome = executor.run()
            ctx.registry.record_backup_result(
                repo_id, status="COMPLETED"
            )
            return {
                "message": (
                    f"backup committed generation {outcome.generation}: "
                    f"{outcome.files} files, {outcome.uploaded_objects} objects"
                ),
                "generation": outcome.generation,
                "files": outcome.files,
                "uploaded_objects": outcome.uploaded_objects,
                "reused_contents": outcome.reused_contents,
                "bytes_uploaded": outcome.bytes_uploaded,
            }
        except BaseException as exc:
            with contextlib.suppress(Exception):
                ctx.registry.record_backup_result(
                    repo_id,
                    status="FAILED",
                    error=getattr(exc, "message", str(exc)),
                )
            raise

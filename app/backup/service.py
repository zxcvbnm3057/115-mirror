"""Web/CLI adapter that runs :class:`BackupExecutor` as a background job."""

from __future__ import annotations

import contextlib
import threading
from dataclasses import replace
from typing import Any

from app.backup.engine import BackupExecutor
from app.errors import BlockedError, OperationCancelled
from app.snapshot.layout import RemoteLayout
from app.snapshot.zfs import ZfsAdapter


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

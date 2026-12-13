"""Application context for the Web console.

Repositories, cloud clients and long-running operations are opened lazily.  A
small background executor runs maintenance and backup/restore jobs while the
HTTP layer only renders progress snapshots.
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Protocol

from app.backup.service import ExecutableBackupEngine
from app.config import Settings
from app.core.contracts import ObjectStorage
from app.database.index import IndexStore
from app.database.ledger import LedgerStore
from app.database.manager import Database
from app.errors import (
    AppError,
    BlockedError,
    ConfigError,
    ConflictError,
    NotFoundError,
    RateLimitedError,
    ValidationError,
    describe_error,
)
from app.restore.engine import RestoreContentReader, RestoreExecutor, restore_target_parts
from app.snapshot.catalog import CatalogCodec
from app.snapshot.layout import RemoteLayout
from app.snapshot.remote import RemoteSnapshotService
from app.utils.atomic import FileLock
from app.web.alerts import AlertService
from app.web.audit import AuditLog
from app.web.quota import QuotaMonitor
from app.web.registry import RepositoryRecord, RepositoryRegistry
from app.web.runtime import RuntimeStore

logger = logging.getLogger(__name__)


class RestoreJobError(AppError):
    code = "RESTORE_FAILED"


class BackupEngine(Protocol):
    def request_backup(self, record: RepositoryRecord) -> str: ...
    def take_scheduled_snapshot(self, record: RepositoryRecord) -> str: ...
    def pause(self, repo_id: str) -> None: ...
    def resume(self, repo_id: str) -> None: ...
    def cancel(self, repo_id: str) -> None: ...


class UnavailableBackupEngine:
    def request_backup(self, record: RepositoryRecord) -> str:
        raise BlockedError("backup execution engine is not installed")

    def take_scheduled_snapshot(self, record: RepositoryRecord) -> str:
        raise BlockedError("backup execution engine is not installed")

    def pause(self, repo_id: str) -> None:
        raise BlockedError("no backup execution engine is installed")

    def resume(self, repo_id: str) -> None:
        raise BlockedError("no backup execution engine is installed")

    def cancel(self, repo_id: str) -> None:
        raise BlockedError("no backup execution engine is installed")


class ContentReader(Protocol):
    def iter_plaintext(
        self, index: IndexStore, snapshot_id: str, relative_path: bytes
    ) -> Iterator[bytes]: ...


class UnavailableContentReader:
    def iter_plaintext(
        self, index: IndexStore, snapshot_id: str, relative_path: bytes
    ) -> Iterator[bytes]:
        raise BlockedError("plaintext restore module is not installed")


@dataclass(frozen=True, slots=True)
class ProgressRecord:
    job_id: str
    repo_id: str
    kind: str
    phase: str
    status: str
    message: str
    done: int
    total: int
    started_at: float
    updated_at: float
    finished_at: float | None = None
    error: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)
    rate_bps: float = 0.0
    eta_seconds: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "repo_id": self.repo_id,
            "kind": self.kind,
            "phase": self.phase,
            "status": self.status,
            "message": self.message,
            "done": self.done,
            "total": self.total,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "error": self.error,
            "metrics": dict(self.metrics),
            "rate_bps": round(float(self.rate_bps), 2),
            "eta_seconds": (
                None if self.eta_seconds is None else round(float(self.eta_seconds), 1)
            ),
        }


class ProgressRegistry:
    def __init__(self, *, keep: int = 100) -> None:
        self._lock = threading.RLock()
        self._jobs: dict[str, ProgressRecord] = {}
        self._order: list[str] = []
        self._keep = keep

    def start(self, *, repo_id: str, kind: str, message: str = "") -> str:
        job_id = uuid.uuid4().hex[:12]
        now = time.time()
        record = ProgressRecord(
            job_id=job_id,
            repo_id=repo_id,
            kind=kind,
            phase="STARTING",
            status="RUNNING",
            message=message,
            done=0,
            total=0,
            started_at=now,
            updated_at=now,
        )
        with self._lock:
            self._jobs[job_id] = record
            self._order.append(job_id)
            while len(self._order) > self._keep:
                removed = self._order.pop(0)
                self._jobs.pop(removed, None)
        return job_id

    def update(
        self,
        job_id: str,
        *,
        phase: str | None = None,
        message: str | None = None,
        done: int | None = None,
        total: int | None = None,
        metrics: dict[str, Any] | None = None,
    ) -> None:
        with self._lock:
            record = self._jobs.get(job_id)
            if record is None:
                return
            now = time.time()
            new_phase = phase if phase is not None else record.phase
            new_done = int(done) if done is not None else record.done
            new_total = int(total) if total is not None else record.total
            rate = record.rate_bps
            eta = record.eta_seconds
            if new_phase == "PAUSED" or record.status != "RUNNING":
                rate = 0.0
                eta = None
            elif done is not None and new_done > record.done:
                elapsed = now - record.updated_at
                if elapsed > 0.05:
                    instant = (new_done - record.done) / elapsed
                    rate = instant if rate <= 0 else 0.7 * rate + 0.3 * instant
                    if new_total > new_done and rate > 0:
                        eta = (new_total - new_done) / rate
                    else:
                        eta = None
            elif new_total > new_done and rate > 0:
                eta = (new_total - new_done) / rate
            self._jobs[job_id] = replace(
                record,
                phase=new_phase,
                message=message if message is not None else record.message,
                done=new_done,
                total=new_total,
                updated_at=now,
                metrics={**record.metrics, **(metrics or {})},
                rate_bps=rate,
                eta_seconds=eta,
            )

    def finish(
        self,
        job_id: str,
        *,
        status: str = "COMPLETED",
        message: str = "",
        error: str = "",
        metrics: dict[str, Any] | None = None,
    ) -> None:
        with self._lock:
            record = self._jobs.get(job_id)
            if record is None:
                return
            now = time.time()
            self._jobs[job_id] = replace(
                record,
                status=status,
                phase=status,
                message=message or record.message,
                error=error[:2000],
                updated_at=now,
                finished_at=now,
                metrics={**record.metrics, **(metrics or {})},
                rate_bps=0.0,
                eta_seconds=0.0,
            )

    def get(self, job_id: str) -> ProgressRecord | None:
        with self._lock:
            return self._jobs.get(job_id)

    def list(self, *, active_only: bool = False) -> list[ProgressRecord]:
        with self._lock:
            records = [self._jobs[job_id] for job_id in self._order if job_id in self._jobs]
        if active_only:
            records = [item for item in records if item.status == "RUNNING"]
        return list(reversed(records))


@dataclass
class CloudBundle:
    client: Any
    uploader: Any
    downloader: Any
    storage: ObjectStorage
    fingerprint: tuple[str, ...]

    def close(self) -> None:
        for item in (self.downloader, self.uploader, self.client, self.client.tokens):
            with contextlib.suppress(Exception):
                item.close()


class RepoHandle:
    def __init__(
        self,
        record: RepositoryRecord,
        database: Database,
        index: IndexStore,
        ledger: LedgerStore,
        ledger_db: Database,
    ) -> None:
        self.record = record
        self.database = database
        self.index = index
        self.ledger = ledger
        self.ledger_db = ledger_db
        self.lock = threading.RLock()
        self._remote: RemoteSnapshotService | None = None

    def close(self) -> None:
        self._remote = None
        with contextlib.suppress(Exception):
            self.ledger_db.close()
        with contextlib.suppress(Exception):
            self.database.close()


class AppContext:
    def __init__(
        self,
        *,
        settings: Settings,
        runtime: RuntimeStore,
        registry: RepositoryRegistry,
        audit: AuditLog,
        storage_override: object | None = None,
        backup_engine: BackupEngine | None = None,
        content_reader: ContentReader | None = None,
    ) -> None:
        self.settings = settings
        self.runtime = runtime
        self.registry = registry
        self.audit = audit
        self.storage_override = storage_override
        self.progress = ProgressRegistry()
        self._restore_controls: dict[str, tuple[threading.Event, threading.Event]] = {}
        self._cloud: CloudBundle | None = None
        self._cloud_lock = threading.RLock()
        self._repos: dict[str, RepoHandle] = {}
        self._repos_lock = threading.RLock()
        self._active: dict[str, str] = {}
        self._active_lock = threading.RLock()
        self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="nasb-job")
        self._closed = False
        self.quota = QuotaMonitor(self._fetch_quota)
        effective = self.effective_settings()
        self.alerts = AlertService(
            effective.paths.log_dir / "alerts.jsonl",
            webhook_url=effective.alerts.webhook_url,
            timeout_seconds=effective.alerts.timeout_seconds,
            settings=effective.alerts,
        )
        self.backup_engine = backup_engine or ExecutableBackupEngine(self)
        self.content_reader = content_reader or RestoreContentReader(
            self._restore_executor
        )

    # ------------------------------------------------------------------ config
    def effective_settings(self) -> Settings:
        effective = self.runtime.apply(self.settings)
        if hasattr(self, "alerts"):
            self.alerts.update_settings(effective.alerts)
        level = getattr(logging, effective.logging.level.upper(), None)
        if isinstance(level, int):
            logging.getLogger().setLevel(level)
        return effective

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.quota.stop()
        self._executor.shutdown(wait=False, cancel_futures=True)
        with self._cloud_lock:
            if self._cloud is not None:
                self._cloud.close()
                self._cloud = None
        with self._repos_lock:
            handles = list(self._repos.values())
            self._repos.clear()
        for handle in handles:
            handle.close()

    # ------------------------------------------------------------------- cloud
    def _fetch_quota(self):
        client = self.cloud().client
        with client.scheduler.fail_fast_on_cooldown():
            return client.user_info()

    def cloud_status(self) -> dict[str, Any]:
        """Snapshot existing counters only; do not open a client from the UI."""
        with self._cloud_lock:
            bundle = self._cloud
        return bundle.client.scheduler.stats() if bundle is not None else {}

    def refresh_115_token(self) -> None:
        client = self.cloud().client
        with client.scheduler.fail_fast_on_cooldown(), client.scheduler.slot():
            try:
                client.tokens.refresh(force=True)
            except RateLimitedError as exc:
                client.scheduler.penalize(
                    0, retry_after=exc.retry_after, endpoint="/open/refreshToken",
                    upstream_code=exc.upstream_code,
                    upstream_status=exc.details.get("upstream_status"),
                )
                raise

    def cloud(self) -> CloudBundle:
        with self._cloud_lock:
            if self._closed:
                raise BlockedError("service is shutting down")
            if self._cloud is not None:
                return self._cloud
            effective = self.effective_settings()
            from app.cloud115.api import Open115Client
            from app.cloud115.download import DownloadManager
            from app.cloud115.storage import Cloud115ObjectStorage
            from app.cloud115.token import TokenManager
            from app.cloud115.upload import UploadManager

            cloud = effective.cloud115
            if not (cloud.app_id and cloud.app_secret) and not cloud.token_file.exists():
                raise ConfigError(
                    "115 credentials are not configured: set app_id/app_secret or import a token file"
                )
            tokens = TokenManager(cloud)
            client = Open115Client(cloud, tokens=tokens)
            uploader = UploadManager(client, settings=cloud)
            downloader = DownloadManager(client, settings=cloud)
            storage = Cloud115ObjectStorage(
                client, uploader, downloader, settings=cloud
            )
            self._cloud = CloudBundle(
                client=client,
                uploader=uploader,
                downloader=downloader,
                storage=storage,
                fingerprint=(cloud.api_base, str(cloud.token_file)),
            )
            return self._cloud

    def storage(self) -> ObjectStorage:
        if self.storage_override is not None:
            return self.storage_override  # type: ignore[return-value]
        return self.cloud().storage

    def _dataset_key(self, record: RepositoryRecord) -> bytes:
        key = self.runtime.dataset_key(record.dataset)
        if key is None:
            raise BlockedError(
                "no key is configured for this dataset: "
                f"dataset={record.dataset!r}, repo_id={record.repo_id!r}"
            )
        return key

    # -------------------------------------------------------------- repos/jobs
    def _ledger_path(self, db_path: Path) -> Path:
        candidate = db_path.with_name("index.ledger.sqlite")
        if candidate.exists():
            return candidate
        return db_path.with_name(db_path.stem + ".ledger" + db_path.suffix)

    def open_repo(self, repo_id: str) -> RepoHandle:
        with self._repos_lock:
            existing = self._repos.get(repo_id)
            if existing is not None:
                return existing
            record = self.registry.get(repo_id)
            db_path = Path(record.db_path)
            if not db_path.exists():
                raise NotFoundError(f"repository index is missing: {db_path}")
            database = Database(db_path, create=False)
            index = IndexStore(database, repo_id)
            ledger_db = Database(self._ledger_path(db_path), create=False)
            ledger = LedgerStore(ledger_db, repo_id)
            handle = RepoHandle(record, database, index, ledger, ledger_db)
            self._repos[repo_id] = handle
            return handle

    def invalidate_repo(self, repo_id: str) -> None:
        with self._repos_lock:
            handle = self._repos.pop(repo_id, None)
        if handle is not None:
            handle.close()

    def repo_remote(self, repo_id: str) -> RemoteSnapshotService:
        handle = self.open_repo(repo_id)
        with handle.lock:
            if handle._remote is not None:
                return handle._remote
            key = self._dataset_key(handle.record)
            effective = self.effective_settings()
            storage = self.storage()
            layout = RemoteLayout.load(handle.ledger) or RemoteLayout.ensure(
                storage=storage,
                ledger=handle.ledger,
                repo_id=repo_id,
                root_id=handle.record.remote_root_id,
            )
            layout.verify(storage)
            service = RemoteSnapshotService(
                repo_id=repo_id,
                storage=storage,
                ledger=handle.ledger,
                index=handle.index,
                layout=layout,
                work_dir=effective.paths.temp_dir / "remote" / repo_id,
                retention=effective.retention,
                codec=CatalogCodec(key),
            )
            handle._remote = service
            return service

    def _restore_executor(self, index: IndexStore) -> RestoreExecutor:
        record = self.registry.get(index.repo_id)
        return RestoreExecutor(
            index=index,
            storage=self.storage(),
            repository_key=self._dataset_key(record),
            target_root=self.effective_settings().paths.temp_dir
            / "restore"
            / record.repo_id,
        )

    def _run_job(
        self,
        repo_id: str,
        kind: str,
        job_id: str,
        operation: Callable[[str], dict[str, Any] | None],
    ) -> None:
        try:
            result = operation(job_id) or {}
            self.progress.finish(
                job_id,
                status="COMPLETED",
                message=str(result.get("message", "")),
                metrics=result,
            )
            if kind == "backup":
                self.registry.record_backup_result(repo_id, status="COMPLETED")
                self.alerts.emit(
                    "BACKUP_COMPLETED",
                    severity="INFO",
                    repo_id=repo_id,
                    message=str(result.get("message", "backup completed")),
                    details=result,
                )
        except AppError as exc:
            diagnostics = {}
            if isinstance(exc, RateLimitedError):
                diagnostics = {
                    "endpoint": exc.details.get("endpoint"),
                    "upstream_status": exc.details.get("upstream_status"),
                    "upstream_code": exc.upstream_code,
                    "retry_after": exc.retry_after,
                }
                self.progress.update(job_id, metrics=diagnostics)
            status = "CANCELLED" if exc.code == "CANCELLED" else (
                "BLOCKED"
                if exc.code in {"RATE_LIMITED", "WAIT_AUTH", "BLOCKED", "GC_BLOCKED"}
                else "FAILED"
            )
            message = describe_error(exc)
            self.progress.finish(
                job_id, status=status, error=message, message=exc.code
            )
            logger.warning("web job %s %s: %s %s", kind, status, message, diagnostics)
            if status == "CANCELLED":
                event = "BACKUP_CANCELLED" if kind == "backup" else "JOB_CANCELLED"
                severity = "INFO"
            else:
                event = "BACKUP_FAILED" if kind == "backup" else "JOB_FAILED"
                severity = "CRITICAL" if status in {"BLOCKED", "WAIT_AUTH"} else "ERROR"
            self.alerts.emit(
                event,
                severity=severity,
                repo_id=repo_id,
                message=f"{kind}: {message}",
            )
            if kind == "backup":
                self.registry.record_backup_result(
                    repo_id, status=status, error=message
                )
        except Exception as exc:  # noqa: BLE001
            message = describe_error(exc)
            self.progress.finish(job_id, status="FAILED", error=message[:2000])
            logger.exception("web job %s crashed", kind)
            self.alerts.emit(
                "BACKUP_FAILED" if kind == "backup" else "JOB_CRASHED",
                severity="ERROR",
                repo_id=repo_id,
                message=f"{kind}: {message}",
            )
            if kind == "backup":
                self.registry.record_backup_result(
                    repo_id, status="FAILED", error=message
                )
        finally:
            with self._active_lock:
                if self._active.get(repo_id) == job_id:
                    self._active.pop(repo_id, None)

    def submit(
        self,
        repo_id: str,
        kind: str,
        operation: Callable[[str], dict[str, Any] | None],
        *,
        message: str = "",
    ) -> str:
        with self._active_lock:
            if repo_id in self._active:
                raise ConflictError(
                    "the repository already has a running job: "
                    f"repo_id={repo_id!r}, active_kind={self._active.get(repo_id)!r}"
                )
            job_id = self.progress.start(repo_id=repo_id, kind=kind, message=message)
            self._active[repo_id] = job_id
        try:
            self._executor.submit(self._run_job, repo_id, kind, job_id, operation)
        except BaseException:
            with self._active_lock:
                self._active.pop(repo_id, None)
            raise
        return job_id

    def job_for_repo(self, repo_id: str) -> ProgressRecord | None:
        with self._active_lock:
            job_id = self._active.get(repo_id)
        return self.progress.get(job_id) if job_id else None

    def has_queued_backup(self, repo_id: str) -> bool:
        handle = self.open_repo(repo_id)
        return bool(handle.ledger.list_tasks(limit=1, status="QUEUED"))

    def resume_interrupted_backups(self) -> list[str]:
        """Start every interrupted backup that still has a usable checkpoint."""
        started: list[str] = []
        for record in self.registry.list():
            if record.status != "ACTIVE":
                continue
            try:
                handle = self.open_repo(record.repo_id)
                handle.ledger.interrupt_running_tasks()
                tasks = handle.ledger.list_tasks(limit=20)
                resumable = any(
                    (
                        task.task_type == "BACKUP"
                        and task.status == "ABANDONED"
                        and task.temporary_index_path
                        and Path(task.temporary_index_path).is_file()
                    )
                    or (
                        task.task_type == "BACKUP"
                        and task.status == "QUEUED"
                        and bool(task.source_snapshot_guid)
                    )
                    for task in tasks
                )
                if not resumable or self.job_for_repo(record.repo_id) is not None:
                    continue
                self.request_backup(record.repo_id)
                self.audit.record(
                    "task.auto_resume", target=record.repo_id
                )
                started.append(record.repo_id)
            except Exception as exc:  # noqa: BLE001 - one repo must not block startup
                logger.warning(
                    "cannot auto-resume backup for %s: %s", record.repo_id, exc
                )
        return started

    def has_active_job(self, repo_id: str) -> bool:
        with self._active_lock:
            return repo_id in self._active

    # --------------------------------------------------------------- operations
    def request_backup(self, repo_id: str) -> str:
        record = self.registry.get(repo_id)
        try:
            task_id = self.backup_engine.request_backup(record)
        except AppError as exc:
            self.alerts.emit(
                "BACKUP_REJECTED",
                severity="ERROR",
                repo_id=repo_id,
                message=exc.message,
            )
            raise
        self.audit.record(
            "task.backup_requested", target=repo_id, details={"engine_task": task_id}
        )
        return task_id

    def restore(
        self,
        repo_id: str,
        *,
        snapshot_id: str,
        target: str,
        prefix: str = "/",
        overwrite: bool = False,
        apply_owner: bool = False,
        root_mode: bool = False,
    ) -> str:
        trusted_root = self.settings.web.restore_root
        target = str(trusted_root.joinpath(*restore_target_parts(trusted_root, target)))
        cancel_event = threading.Event()
        pause_event = threading.Event()

        def operation(job_id: str) -> dict[str, Any]:
            try:
                handle = self.open_repo(repo_id)
                self.progress.update(
                    job_id, phase="RESTORING", message="restoring"
                )
                key = self._dataset_key(handle.record)
                # Hold the repository mutation/GC lock as a crash-safe restore
                # pin. The local index and referenced objects stay stable.
                ledger_path = handle.ledger.db.path
                with FileLock(ledger_path.with_name(f"{ledger_path.name}.remote.lock"), timeout=30):
                    report = RestoreExecutor(
                        index=handle.index,
                        storage=self.storage(),
                        repository_key=key,
                        target_root=target,
                        trusted_root=trusted_root,
                        overwrite=overwrite,
                        apply_owner=apply_owner,
                        root_mode=root_mode,
                        cancel_event=cancel_event,
                        pause_event=pause_event,
                        pause_callback=lambda paused: self.progress.update(
                            job_id,
                            phase="PAUSED" if paused else "RESTORING",
                            message="restore paused" if paused else "restoring",
                        ),
                        progress_callback=lambda done, total, message: self.progress.update(
                            job_id,
                            phase="RESTORING",
                            done=done,
                            total=total,
                            message=message,
                        ),
                    ).restore(
                        snapshot_id,
                        prefix=prefix.encode("utf-8", "surrogateescape"),
                    )
                result = {
                    "message": (
                        f"restored {report.restored_files} files, "
                        f"{report.restored_directories} dirs, "
                        f"{report.restored_symlinks} symlinks"
                    ),
                    "failures": list(report.failures),
                    "skipped": list(report.skipped),
                }
                if report.failures:
                    self.progress.update(job_id, metrics=result)
                    raise RestoreJobError(
                        f"{len(report.failures)} restore entries failed; "
                        f"{result['message']}; first error: {report.failures[0]}"
                    )
                return result
            finally:
                with self._active_lock:
                    self._restore_controls.pop(repo_id, None)

        with self._active_lock:
            if repo_id in self._active:
                raise ConflictError(
                    "the repository already has a running job: "
                    f"repo_id={repo_id!r}, active_kind={self._active.get(repo_id)!r}"
                )
            self._restore_controls[repo_id] = (cancel_event, pause_event)
            try:
                job_id = self.submit(repo_id, "restore", operation)
            except BaseException:
                self._restore_controls.pop(repo_id, None)
                raise
        self.audit.record(
            "restore.run",
            target=repo_id,
            details={
                "snapshot": snapshot_id,
                "target": target,
                "prefix": prefix,
                "root_mode": root_mode,
            },
        )
        return job_id

    def control_restore(self, repo_id: str, action: str) -> None:
        with self._active_lock:
            control = self._restore_controls.get(repo_id)
        if control is None:
            raise BlockedError(
                f"no restore is running for this repository: repo_id={repo_id!r}"
            )
        cancel_event, pause_event = control
        if action == "pause":
            pause_event.set()
        elif action == "resume":
            pause_event.clear()
        elif action == "cancel":
            cancel_event.set()
            pause_event.clear()
        else:
            raise ValidationError(
                f"unknown restore action: {action!r} for repo_id={repo_id!r}"
            )

    def reconcile_all(self) -> str:
        """Manually reconcile every repository after downtime."""

        def operation(job_id: str) -> dict[str, Any]:
            problems: list[str] = []
            records = self.registry.list()
            for number, record in enumerate(records, start=1):
                if record.status == "RETIRED":
                    continue
                self.progress.update(
                    job_id,
                    phase="RECONCILING",
                    done=number,
                    total=len(records),
                    message=f"{record.repo_id}: checking pending commits",
                )
                try:
                    handle = self.open_repo(record.repo_id)
                    handle.ledger.interrupt_running_tasks()
                    result = self.repo_remote(record.repo_id).recover_commits()
                    if result.get("problems"):
                        problems.append(
                            f"{record.repo_id}: {result['problems']}"
                        )
                    self.invalidate_repo(record.repo_id)
                except Exception as exc:  # noqa: BLE001 - continue other repos
                    problems.append(f"{record.repo_id}: {type(exc).__name__}: {exc}")
            return {
                "message": (
                    f"reconciled {len(records)} repositories"
                    if not problems
                    else f"reconciled with {len(problems)} problem(s)"
                ),
                "problems": problems,
            }

        job_id = self.submit("__all__", "reconcile-all", operation)
        self.audit.record("repository.reconcile_all")
        return job_id

    def db_maintenance(self, repo_id: str) -> str:
        def operation(job_id: str) -> dict[str, Any]:
            handle = self.open_repo(repo_id)
            self.progress.update(
                job_id, phase="VERIFYING_DB", message="SQLite integrity check"
            )
            main = handle.database.integrity_check(full=True)
            ledger = handle.ledger_db.integrity_check(full=True)
            if main != ["ok"] or ledger != ["ok"]:
                raise AppError(
                    f"database integrity check failed: main={main} ledger={ledger}"
                )
            handle.database.wal_checkpoint("TRUNCATE")
            handle.ledger_db.wal_checkpoint("TRUNCATE")
            try:
                pages = handle.database.connection.execute(
                    "PRAGMA page_count"
                ).fetchone()[0]
                free = handle.database.connection.execute(
                    "PRAGMA freelist_count"
                ).fetchone()[0]
            except Exception:  # noqa: BLE001
                pages = free = 0
            vacuumed = False
            if pages and free / pages >= 0.15:
                handle.database.vacuum()
                vacuumed = True
            handle.ledger.set_config(
                "last_db_maintenance_ns", time.time_ns()
            )
            return {
                "message": (
                    "SQLite integrity/checkpoint complete"
                    + (" + vacuum" if vacuumed else "")
                ),
                "free_pages": int(free),
                "pages": int(pages),
                "vacuumed": vacuumed,
            }

        job_id = self.submit(repo_id, "db-maintenance", operation)
        self.audit.record("database.maintenance", target=repo_id)
        return job_id

    def repair_index(self, repo_id: str) -> str:
        def operation(job_id: str) -> dict[str, Any]:
            self.progress.update(
                job_id, phase="DOWNLOADING", message="downloading SQLite copy"
            )
            path = self.repo_remote(repo_id).repair_index_from_catalog()
            self.invalidate_repo(repo_id)
            return {"message": f"index repaired from {path.name}"}

        job_id = self.submit(repo_id, "repair-index", operation)
        self.audit.record("index.repair", target=repo_id)
        return job_id

    def set_max_snapshots(self, repo_id: str, max_snapshots: int | None) -> str | None:
        handle = self.open_repo(repo_id)
        handle.ledger.set_max_remote_snapshots(max_snapshots)
        plan = self.repo_remote(repo_id).plan_retention(max_snapshots)
        if not plan.needs_compaction:
            return None
        return self.compact(repo_id, max_snapshots)

    def compact(self, repo_id: str, max_snapshots: int | None) -> str:
        def operation(job_id: str) -> dict[str, Any]:
            self.progress.update(job_id, phase="COMPACTING")
            result = self.repo_remote(repo_id).set_max_remote_snapshots(max_snapshots)
            if result is None:
                return {"message": "retention already satisfied"}
            return {
                "message": (
                    f"compaction generation {result.generation}; "
                    f"retained {len(result.retained_ids)}"
                ),
                "generation": result.generation,
            }

        job_id = self.submit(repo_id, "compact", operation)
        self.audit.record(
            "snapshot.compact", target=repo_id, details={"max": max_snapshots}
        )
        return job_id

    def collect_garbage(self, repo_id: str) -> str:
        def operation(job_id: str) -> dict[str, Any]:
            service = self.repo_remote(repo_id)
            total_deleted = 0
            for _ in range(8):
                self.progress.update(
                    job_id, phase="GC", message="checking references"
                )
                report = service.collect_garbage()
                total_deleted += report.deleted
                if report.blocked:
                    raise BlockedError(
                        f"GC is blocked; inspect conflicts: repo_id={repo_id!r}"
                    )
                if report.waiting == 0 and report.deleted == 0:
                    break
            self.invalidate_repo(repo_id)
            return {"message": f"GC deleted {total_deleted} objects"}

        job_id = self.submit(repo_id, "gc", operation)
        self.audit.record("snapshot.gc", target=repo_id)
        return job_id

    def cleanup_history(self, repo_id: str) -> str:
        def operation(job_id: str) -> dict[str, Any]:
            service = self.repo_remote(repo_id)
            self.progress.update(
                job_id, phase="CLEANING_HISTORY", message="scanning incomplete versions"
            )
            result = service.cleanup_incomplete_history()
            deleted = 0
            if result.get("performed") or result.get("invalid_catalogs"):
                for _ in range(8):
                    report = service.collect_garbage()
                    deleted += report.deleted
                    if report.blocked:
                        raise BlockedError(
                            f"GC blocked after history purge: repo_id={repo_id!r}"
                        )
                    if report.waiting == 0 and report.deleted == 0:
                        break
            self.invalidate_repo(repo_id)
            return {
                "message": (
                    f"purged incomplete snapshots {result.get('purged', [])}; "
                    f"GC deleted {deleted}"
                ),
                "purged": result.get("purged", []),
                "invalid_catalogs": result.get("invalid_catalogs", []),
                "gc_deleted": deleted,
            }

        job_id = self.submit(repo_id, "cleanup-history", operation)
        self.audit.record("snapshot.cleanup_history", target=repo_id)
        return job_id

    def verify_remote(self, repo_id: str) -> str:
        def operation(job_id: str) -> dict[str, Any]:
            self.progress.update(job_id, phase="VERIFYING")
            result = self.repo_remote(repo_id).scan_integrity()
            if result.get("missing") or result.get("corrupt"):
                self.alerts.emit(
                    "REMOTE_INTEGRITY",
                    severity="ERROR",
                    repo_id=repo_id,
                    message=(
                        f"missing={len(result.get('missing', []))} "
                        f"corrupt={len(result.get('corrupt', []))}"
                    ),
                )
            return {"message": "remote verification complete", **result}

        job_id = self.submit(repo_id, "verify", operation)
        self.audit.record("storage.verify", target=repo_id)
        return job_id

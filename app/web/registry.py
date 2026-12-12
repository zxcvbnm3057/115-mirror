"""Persistent repository/task registry.

This registry is deliberately independent of per-repository SQLite indexes so
the console can still show repositories when an index is damaged or missing
(requirement 7.6).  Source and target identity fields are immutable once a
repository is created; changing them requires a new task and repository.
"""

from __future__ import annotations

import re
import secrets
import threading
from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path
from typing import Any

from app.core.schedule import CronSchedule
from app.errors import ConflictError, NotFoundError, ValidationError
from app.utils.atomic import FileLock, read_json, write_json
from app.utils.time import utc_now_ns

REGISTRY_VERSION = 1
STATUSES = {"ACTIVE", "DISABLED", "RETIRED", "ERROR", "WAIT_AUTH", "BLOCKED"}

_DATASET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,254}$")
_CRON_RE = re.compile(r"^[0-9A-Za-z*/,\-?LW# ]{5,120}$")


@dataclass(frozen=True, slots=True)
class RepositoryRecord:
    repo_id: str
    task_id: str
    name: str
    dataset: str
    source_subdir: str
    source_dataset_guid: str
    remote_root_id: str
    remote_root_name: str
    db_path: str
    status: str = "ACTIVE"
    schedule_cron: str = ""
    schedule_utc_offset_minutes: int = 0
    max_remote_snapshots: int | None = None
    full_hash_interval_days: int = 30
    concurrency: int = 1
    created_at_ns: int = 0
    updated_at_ns: int = 0
    last_backup_at_ns: int | None = None
    last_status: str = ""
    last_error: str = ""
    notes: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> RepositoryRecord:
        known = {item.name for item in fields(cls)}
        values = {key: value for key, value in payload.items() if key in known}
        return cls(**values)

    def validate(self) -> None:
        if not _DATASET_RE.match(self.dataset or ""):
            raise ValidationError("dataset name is invalid")
        if self.source_subdir:
            if self.source_subdir.startswith("/") or "\x00" in self.source_subdir:
                raise ValidationError("source_subdir must be relative")
            parts = self.source_subdir.split("/")
            if any(part in {"", ".", ".."} for part in parts):
                raise ValidationError("source_subdir must not contain '.' or '..'")
        if not (self.remote_root_id or "").isdigit():
            raise ValidationError("remote_root_id must be a decimal 115 folder id")
        offset = int(self.schedule_utc_offset_minutes)
        if not -720 <= offset <= 840:
            raise ValidationError("schedule UTC offset is out of range")
        if self.schedule_cron:
            if not _CRON_RE.match(self.schedule_cron):
                raise ValidationError("schedule_cron is malformed")
            CronSchedule.parse(self.schedule_cron)
        if self.max_remote_snapshots is not None and int(self.max_remote_snapshots) < 1:
            raise ValidationError("max_remote_snapshots must be a positive integer")
        if int(self.full_hash_interval_days) < 0:
            raise ValidationError("full_hash_interval_days must be non-negative")
        if int(self.concurrency) < 1:
            raise ValidationError("concurrency must be positive")
        if self.status not in STATUSES:
            raise ValidationError("invalid repository status")


IMMUTABLE_FIELDS = frozenset(
    {
        "repo_id",
        "task_id",
        "dataset",
        "source_subdir",
        "source_dataset_guid",
        "remote_root_id",
    }
)


class RepositoryRegistry:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._lock_path = self.path.with_name(self.path.name + ".lock")

    def _load(self) -> dict[str, Any]:
        payload = read_json(self.path, default=None)
        if not isinstance(payload, dict):
            return {"version": REGISTRY_VERSION, "revision": 0, "repositories": []}
        repositories = payload.get("repositories")
        if not isinstance(repositories, list):
            repositories = []
        return {
            "version": int(payload.get("version", REGISTRY_VERSION)),
            "revision": int(payload.get("revision", 0)),
            "repositories": repositories,
        }

    def _write(self, payload: dict[str, Any]) -> None:
        payload["version"] = REGISTRY_VERSION
        payload["revision"] = int(payload.get("revision", 0)) + 1
        write_json(self.path, payload, mode=0o600)

    def list(self) -> list[RepositoryRecord]:
        with self._lock:
            payload = self._load()
        records = []
        for item in payload["repositories"]:
            try:
                records.append(RepositoryRecord.from_dict(item))
            except TypeError:
                continue
        return records

    def get(self, repo_id: str) -> RepositoryRecord:
        for record in self.list():
            if record.repo_id == repo_id:
                return record
        raise NotFoundError(f"repository {repo_id} not found")

    def find_by_dataset(self, dataset: str) -> RepositoryRecord | None:
        for record in self.list():
            if record.dataset == dataset and record.status not in {"RETIRED"}:
                return record
        return None

    def create(
        self,
        *,
        name: str,
        dataset: str,
        source_subdir: str,
        source_dataset_guid: str,
        remote_root_id: str,
        remote_root_name: str,
        db_path: str,
        schedule_cron: str = "",
        schedule_utc_offset_minutes: int = 0,
        max_remote_snapshots: int | None = None,
        full_hash_interval_days: int = 30,
        concurrency: int = 1,
        notes: str = "",
        repo_id: str | None = None,
        task_id: str | None = None,
    ) -> RepositoryRecord:
        with self._lock, FileLock(self._lock_path, timeout=15):
            payload = self._load()
            existing = [
                RepositoryRecord.from_dict(item)
                for item in payload["repositories"]
            ]
            for record in existing:
                if record.dataset == dataset and record.status != "RETIRED":
                    raise ConflictError(
                        f"dataset {dataset!r} already belongs to an active task"
                    )
            now = utc_now_ns()
            record = RepositoryRecord(
                repo_id=repo_id or secrets.token_hex(8),
                task_id=task_id or secrets.token_hex(8),
                name=(name or dataset).strip()[:200],
                dataset=dataset,
                source_subdir=source_subdir.strip("/"),
                source_dataset_guid=source_dataset_guid,
                remote_root_id=remote_root_id,
                remote_root_name=remote_root_name,
                db_path=db_path,
                schedule_cron=schedule_cron.strip(),
                schedule_utc_offset_minutes=int(schedule_utc_offset_minutes),
                max_remote_snapshots=max_remote_snapshots,
                full_hash_interval_days=int(full_hash_interval_days),
                concurrency=int(concurrency),
                created_at_ns=now,
                updated_at_ns=now,
                notes=notes[:2000],
            )
            record.validate()
            payload["repositories"].append(record.to_dict())
            self._write(payload)
            return record

    def update(self, repo_id: str, **changes: Any) -> RepositoryRecord:
        unknown = set(changes) - {item.name for item in fields(RepositoryRecord)}
        if unknown:
            raise ValidationError(f"unknown repository fields: {sorted(unknown)}")
        if IMMUTABLE_FIELDS & set(changes):
            raise ValidationError(
                "source/target identity fields are immutable; create a new task"
            )
        with self._lock, FileLock(self._lock_path, timeout=15):
            payload = self._load()
            for index, item in enumerate(payload["repositories"]):
                if item.get("repo_id") != repo_id:
                    continue
                record = RepositoryRecord.from_dict(item)
                updated = replace(
                    record, **changes, updated_at_ns=utc_now_ns()
                )
                updated.validate()
                payload["repositories"][index] = updated.to_dict()
                self._write(payload)
                return updated
        raise NotFoundError(f"repository {repo_id} not found")

    def set_status(
        self,
        repo_id: str,
        status: str,
        *,
        last_status: str | None = None,
        last_error: str | None = None,
    ) -> RepositoryRecord:
        changes: dict[str, Any] = {"status": status}
        if last_status is not None:
            changes["last_status"] = last_status
        if last_error is not None:
            changes["last_error"] = last_error[:2000]
        return self.update(repo_id, **changes)

    def record_backup_result(
        self, repo_id: str, *, status: str, error: str = ""
    ) -> RepositoryRecord:
        return self.update(
            repo_id,
            last_status=status,
            last_error=error[:2000],
            last_backup_at_ns=utc_now_ns(),
        )

    def retire(self, repo_id: str) -> RepositoryRecord:
        return self.set_status(repo_id, "RETIRED", last_status="RETIRED")

    def delete(self, repo_id: str) -> None:
        """Remove a RETIRED repository record after its data was deleted."""
        with self._lock, FileLock(self._lock_path, timeout=15):
            payload = self._load()
            for index, item in enumerate(payload["repositories"]):
                if item.get("repo_id") != repo_id:
                    continue
                record = RepositoryRecord.from_dict(item)
                if record.status != "RETIRED":
                    raise ValidationError("only a retired task can be deleted")
                payload["repositories"].pop(index)
                self._write(payload)
                return
        raise NotFoundError(f"repository {repo_id} not found")

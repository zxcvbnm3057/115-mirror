"""Background cron scheduler for repository backups."""

from __future__ import annotations

import logging
import threading
from typing import Any

from app.core.schedule import CronSchedule, next_occurrence
from app.utils.atomic import FileLock, read_json, write_json
from app.utils.time import utc_now_ns

logger = logging.getLogger(__name__)


class BackupScheduler:
    def __init__(self, context: Any, *, poll_seconds: float = 15.0) -> None:
        self.context = context
        self.poll_seconds = max(1.0, float(poll_seconds))
        self.path = context.settings.paths.state_dir / "scheduler.json"
        self.lock_path = self.path.with_name(self.path.name + ".lock")
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop, name="nasb-scheduler", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def _loop(self) -> None:
        while not self._stop.wait(self.poll_seconds):
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - scheduler must survive
                logger.exception("scheduler tick failed")

    def tick(self, now_ns: int | None = None) -> list[str]:
        now = int(now_ns if now_ns is not None else utc_now_ns())
        state = self._load()
        fired: list[str] = []
        changed = False
        for record in self.context.registry.list():
            if record.status != "ACTIVE":
                continue
            entry = state.get(record.repo_id)
            if not isinstance(entry, dict):
                entry = {"last_fired_ns": 0, "created_at_ns": record.created_at_ns}
                state[record.repo_id] = entry
                changed = True
            # Periodic SQLite maintenance is independent of cron backup
            # triggers and runs through the same per-repository job lock.
            try:
                interval_days = int(
                    self.context.effective_settings().resources.db_integrity_interval_days
                )
            except Exception:  # noqa: BLE001
                interval_days = 0
            last_db = int(entry.get("last_db_check_ns") or 0)
            if interval_days > 0 and last_db == 0:
                entry["last_db_check_ns"] = now
                changed = True
            elif (
                interval_days > 0
                and now - last_db >= interval_days * 86400 * 1_000_000_000
                and self.context.job_for_repo(record.repo_id) is None
                and hasattr(self.context, "db_maintenance")
            ):
                try:
                    self.context.db_maintenance(record.repo_id)
                    entry["last_db_check_ns"] = now
                    changed = True
                except Exception:  # noqa: BLE001
                    logger.exception("cannot schedule DB maintenance for %s", record.repo_id)
            if not record.schedule_cron.strip():
                continue
            try:
                schedule = CronSchedule.parse(record.schedule_cron)
            except Exception as exc:  # noqa: BLE001
                self.context.alerts.emit(
                    "SCHEDULE_INVALID",
                    repo_id=record.repo_id,
                    message=f"repository {record.repo_id}: {exc}",
                )
                continue
            last = max(
                int(entry.get("last_fired_ns") or 0),
                int(record.created_at_ns or 0),
            )
            if last == 0:
                last = now
            try:
                due = next_occurrence(
                    schedule,
                    after_ns=last,
                    utc_offset_minutes=record.schedule_utc_offset_minutes,
                )
            except Exception:  # noqa: BLE001
                continue
            if due > now:
                continue
            if self.context.job_for_repo(record.repo_id) is not None:
                # Previous upload is still running.  Preserve this schedule
                # point as a pinned ZFS snapshot; upload it after the current
                # job finishes instead of skipping the round.
                snapshotter = getattr(
                    self.context.backup_engine, "take_scheduled_snapshot", None
                )
                if snapshotter is None:
                    continue
                try:
                    task_id = snapshotter(record)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "cannot queue scheduled snapshot for %s: %s",
                        record.repo_id,
                        exc,
                    )
                    continue
                entry["last_fired_ns"] = now
                entry["last_due_ns"] = due
                fired.append(record.repo_id)
                changed = True
                self.context.alerts.emit(
                    "SNAPSHOT_QUEUED",
                    severity="INFO",
                    repo_id=record.repo_id,
                    message=(
                        f"scheduled snapshot queued while previous backup is "
                        f"running (task {task_id})"
                    ),
                )
                continue
            try:
                self.context.backup_engine.request_backup(record)
            except Exception as exc:  # noqa: BLE001
                logger.warning("scheduled backup rejected for %s: %s", record.repo_id, exc)
                continue
            entry["last_fired_ns"] = now
            entry["last_due_ns"] = due
            fired.append(record.repo_id)
            changed = True
        # Drain scheduled snapshots even when their cron time is not due; this
        # is how a queued round starts as soon as the previous upload ends.
        for record in self.context.registry.list():
            if record.status != "ACTIVE" or record.repo_id in fired:
                continue
            if self.context.job_for_repo(record.repo_id) is not None:
                continue
            if not self._has_queued(record.repo_id):
                continue
            try:
                self.context.backup_engine.request_backup(record)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "queued backup could not start for %s: %s",
                    record.repo_id,
                    exc,
                )
                continue
            fired.append(record.repo_id)
        if changed:
            self._save(state)
        return fired

    def _has_queued(self, repo_id: str) -> bool:
        checker = getattr(self.context, "has_queued_backup", None)
        if checker is None:
            return False
        try:
            return bool(checker(repo_id))
        except Exception:  # noqa: BLE001 - do not let a probe stop the scheduler
            return False

    def _load(self) -> dict[str, Any]:
        with FileLock(self.lock_path, timeout=10):
            payload = read_json(self.path, default=None)
        if not isinstance(payload, dict):
            return {}
        repositories = payload.get("repositories")
        return dict(repositories) if isinstance(repositories, dict) else {}

    def _save(self, repositories: dict[str, Any]) -> None:
        with FileLock(self.lock_path, timeout=10):
            write_json(
                self.path,
                {"version": 1, "repositories": repositories},
                mode=0o600,
            )

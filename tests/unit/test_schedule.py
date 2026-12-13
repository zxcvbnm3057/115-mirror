import datetime as dt
from types import SimpleNamespace

import pytest

from app.core.schedule import CronSchedule, next_occurrence
from app.errors import ValidationError
from app.web.registry import RepositoryRegistry
from app.web.scheduler import BackupScheduler


def _ns(text):
    value = dt.datetime.fromisoformat(text).replace(tzinfo=dt.UTC)
    return int(value.timestamp() * 1_000_000_000)


def test_next_occurrence_utc_and_fixed_offset():
    after = _ns("2026-12-04T12:00:00")
    assert next_occurrence("0 3 * * *", after_ns=after) == _ns("2026-12-05T03:00:00")
    # 03:00 at +08:00 is 19:00 UTC on the previous day.
    assert next_occurrence(
        "0 3 * * *", after_ns=after, utc_offset_minutes=480
    ) == _ns("2026-12-04T19:00:00")


def test_cron_validation_and_weekday():
    assert CronSchedule.parse("*/15 9-17 * * 1-5").matches(
        dt.datetime(2026, 12, 7, 9, 30)
    )
    with pytest.raises(ValidationError):
        CronSchedule.parse("0 3 * *")  # four fields
    with pytest.raises(ValidationError):
        CronSchedule.parse("61 * * * *")
    with pytest.raises(ValidationError):
        next_occurrence("0 3 * * *", after_ns=0, utc_offset_minutes=900)


class _Engine:
    def __init__(self):
        self.calls = []
        self.snapshot_calls = []

    def request_backup(self, record):
        self.calls.append(record.repo_id)
        return "job"

    def take_scheduled_snapshot(self, record):
        self.snapshot_calls.append(record.repo_id)
        return "snap"


class _Alerts:
    def __init__(self):
        self.events = []

    def emit(self, event, **kwargs):
        self.events.append((event, kwargs))


class _Context:
    def __init__(self, registry, engine, busy=False):
        self.registry = registry
        self.backup_engine = engine
        self.alerts = _Alerts()
        self.busy = busy
        self.queued = False
        self.settings = SimpleNamespace(
            paths=SimpleNamespace(state_dir=registry.path.parent)
        )

    def job_for_repo(self, repo_id):
        return object() if self.busy else None

    def has_queued_backup(self, repo_id):
        return self.queued


def test_scheduler_queues_snapshot_when_busy(tmp_path):
    registry = RepositoryRegistry(tmp_path / "repositories.json")
    record = registry.create(
        name="scheduled",
        dataset="tank/data",
        source_subdir="",
        source_dataset_guid="g",
        remote_root_id="1",
        remote_root_name="root",
        db_path=str(tmp_path / "index.sqlite"),
        schedule_cron="* * * * *",
    )
    engine = _Engine()
    context = _Context(registry, engine)
    scheduler = BackupScheduler(context, poll_seconds=1)
    now = record.created_at_ns + 120 * 1_000_000_000
    assert scheduler.tick(now) == [record.repo_id]
    assert engine.calls == [record.repo_id]
    assert scheduler.tick(now) == []
    context.busy = True
    later = now + 120 * 1_000_000_000
    assert scheduler.tick(later) == [record.repo_id]
    assert engine.snapshot_calls == [record.repo_id]
    assert engine.calls == [record.repo_id]
    # The queued snapshot starts as soon as the repository becomes idle.
    context.busy = False
    context.queued = True
    assert scheduler.tick(later + 1_000_000_000) == [record.repo_id]
    assert engine.calls == [record.repo_id, record.repo_id]


class _MaintContext(_Context):
    def __init__(self, registry, engine, tmp_path):
        super().__init__(registry, engine)
        self.settings = SimpleNamespace(paths=SimpleNamespace(state_dir=tmp_path))
        self.calls = []

    def effective_settings(self):
        return SimpleNamespace(
            resources=SimpleNamespace(db_integrity_interval_days=7)
        )

    def db_maintenance(self, repo_id):
        self.calls.append(repo_id)
        return "job"


def test_scheduler_schedules_periodic_db_maintenance(tmp_path):
    registry = RepositoryRegistry(tmp_path / "repositories.json")
    record = registry.create(
        name="maint", dataset="tank/data", source_subdir="",
        source_dataset_guid="g", remote_root_id="1", remote_root_name="root",
        db_path=str(tmp_path / "index.sqlite"), schedule_cron="",
    )
    engine = _Engine()
    context = _MaintContext(registry, engine, tmp_path)
    scheduler = BackupScheduler(context, poll_seconds=1)
    now = record.created_at_ns
    scheduler.tick(now)  # baseline, no maintenance on first observation
    assert context.calls == []
    later = now + 8 * 86400 * 1_000_000_000
    scheduler.tick(later)
    assert context.calls == [record.repo_id]

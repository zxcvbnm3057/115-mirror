"""Sensors for the NAS 115 Backup Monitor integration."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import UnitOfInformation, UnitOfTime
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.util import dt as dt_util

from .const import DOMAIN, TASK_SENSOR_PREFIX
from .coordinator import MonitorSnapshot, NasBackupCoordinator, task_key
from .entity import NasBackupEntity


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up monitor sensors and one entity per sync task."""
    coordinator: NasBackupCoordinator = entry.runtime_data
    async_add_entities(
        [
            NasBackupActiveJobsSensor(coordinator),
            NasBackupFailedTasksSensor(coordinator),
            NasBackupLastSuccessSensor(coordinator),
            NasBackupVersionSensor(coordinator),
            NasBackupQuotaStateSensor(coordinator),
            NasBackupRemainingSensor(coordinator),
            NasBackupCooldownSensor(coordinator),
        ]
    )

    known_tasks: set[str] = set()

    @callback
    def _async_add_new_tasks() -> None:
        data = coordinator.data
        if data is None:
            return
        new_entities: list[NasBackupTaskSensor] = []
        for task in data.tasks:
            key = task_key(task)
            if key in known_tasks:
                continue
            known_tasks.add(key)
            new_entities.append(NasBackupTaskSensor(coordinator, task))
        if new_entities:
            async_add_entities(new_entities)

    _async_add_new_tasks()
    entry.async_on_unload(coordinator.async_add_listener(_async_add_new_tasks))


def _upper(value: Any) -> str:
    return str(value or "").strip().upper()


def _number(value: Any) -> float:
    if isinstance(value, bool):
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _optional_number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _iso_from_epoch(value: Any) -> str | None:
    number = _optional_number(value)
    if number is None or number <= 0:
        return None
    return dt_util.utc_from_timestamp(number).isoformat()


def _iso_from_ns(value: Any) -> str | None:
    number = _optional_number(value)
    if number is None or number <= 0:
        return None
    return dt_util.utc_from_timestamp(number / 1_000_000_000).isoformat()


def _job_summary(job: Mapping[str, Any]) -> dict[str, Any]:
    summary = dict(job)
    done = _number(job.get("done"))
    total = _number(job.get("total"))
    summary["progress_percent"] = round(done * 100 / total, 1) if total > 0 else None
    summary["started_at_iso"] = _iso_from_epoch(job.get("started_at"))
    summary["updated_at_iso"] = _iso_from_epoch(job.get("updated_at"))
    summary["finished_at_iso"] = _iso_from_epoch(job.get("finished_at"))
    return summary


def _cloud_section(data: MonitorSnapshot | None, name: str) -> Mapping[str, Any]:
    if data is None:
        return {}
    cloud = data.cloud_115
    value = cloud.get(name) if isinstance(cloud, Mapping) else None
    return value if isinstance(value, Mapping) else {}


class NasBackupServiceSensor(NasBackupEntity, SensorEntity):
    """Base class for singleton sensors of one monitor endpoint."""

    _entity_key: str

    def __init__(self, coordinator: NasBackupCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{DOMAIN}_{coordinator.entry_id}_{self._entity_key}"


class NasBackupActiveJobsSensor(NasBackupServiceSensor):
    """Number of running, paused or blocked sync jobs."""

    _entity_key = "active_jobs"
    _attr_name = "NasBackup Active Jobs"
    _attr_icon = "mdi:cloud-sync"

    @property
    def native_value(self) -> int:
        return len(self.coordinator.active_jobs)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        data = self.coordinator.data
        return {
            "jobs": [_job_summary(job) for job in self.coordinator.active_jobs],
            "stale": data.stale if data else True,
            "last_success": (
                data.last_success.isoformat() if data and data.last_success else None
            ),
        }


class NasBackupFailedTasksSensor(NasBackupServiceSensor):
    """Number of tasks whose latest backup reported FAILED."""

    _entity_key = "failed_tasks"
    _attr_name = "NasBackup Failed Tasks"

    @property
    def native_value(self) -> int:
        return len(self.coordinator.failed_tasks)

    @property
    def icon(self) -> str:
        return "mdi:alert-circle" if self.coordinator.failed_tasks else "mdi:check-circle"

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        data = self.coordinator.data
        tasks = []
        for task in self.coordinator.failed_tasks:
            tasks.append(
                {
                    "name": task.get("name"),
                    "repo_id": task.get("repo_id"),
                    "task_id": task.get("task_id"),
                    "dataset": task.get("dataset"),
                    "last_error": task.get("last_error") or "",
                    "last_backup_at": _iso_from_ns(task.get("last_backup_at_ns")),
                }
            )
        return {
            "tasks": tasks,
            "stale": data.stale if data else True,
            "last_success": (
                data.last_success.isoformat() if data and data.last_success else None
            ),
        }


class NasBackupLastSuccessSensor(NasBackupServiceSensor):
    """Timestamp of the latest successful monitor poll."""

    _entity_key = "last_success"
    _attr_name = "NasBackup Last Success"
    _attr_device_class = SensorDeviceClass.TIMESTAMP
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    @property
    def native_value(self) -> datetime | None:
        data = self.coordinator.data
        return data.last_success if data else None

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        data = self.coordinator.data
        if data is None:
            return {}
        return {
            "last_attempt": data.fetched_at.isoformat(),
            "online": data.online,
            "stale": data.stale,
            "monitor_error": data.error,
        }


class NasBackupVersionSensor(NasBackupServiceSensor):
    """Version reported by the monitor API."""

    _entity_key = "api_version"
    _attr_name = "NasBackup API Version"
    _attr_icon = "mdi:information-outline"
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    @property
    def native_value(self) -> str | None:
        data = self.coordinator.data
        return data.version if data else None


class NasBackupQuotaStateSensor(NasBackupServiceSensor):
    """115 quota cache state and account details."""

    _entity_key = "115_quota"
    _attr_name = "NasBackup 115 Quota"
    _attr_icon = "mdi:account-cloud-outline"

    @property
    def native_value(self) -> str | None:
        state = _cloud_section(self.coordinator.data, "quota").get("state")
        return str(state) if state else None

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        quota = _cloud_section(self.coordinator.data, "quota")
        account = quota.get("account")
        return {
            "account": account if isinstance(account, Mapping) else None,
            "checked_at": _iso_from_epoch(quota.get("checked_at")),
            "updated_at": _iso_from_epoch(quota.get("updated_at")),
        }


class NasBackupRemainingSensor(NasBackupServiceSensor):
    """Remaining bytes reported by the 115 quota cache."""

    _entity_key = "115_remaining"
    _attr_name = "NasBackup 115 Remaining"
    _attr_icon = "mdi:cloud-outline"
    _attr_device_class = SensorDeviceClass.DATA_SIZE
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = UnitOfInformation.BYTES
    _attr_suggested_display_precision = 1

    @property
    def native_value(self) -> float | None:
        account = _cloud_section(self.coordinator.data, "quota").get("account")
        if not isinstance(account, Mapping):
            return None
        return _optional_number(account.get("remain_bytes"))

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        account = _cloud_section(self.coordinator.data, "quota").get("account")
        if not isinstance(account, Mapping):
            return {}
        return {
            "total_bytes": account.get("total_bytes"),
            "used_bytes": account.get("used_bytes"),
            "vip_level": account.get("vip_level"),
            "vip_expire": account.get("vip_expire"),
        }


class NasBackupCooldownSensor(NasBackupServiceSensor):
    """Current 115 account cooldown in seconds."""

    _entity_key = "115_cooldown"
    _attr_name = "NasBackup 115 Cooldown"
    _attr_icon = "mdi:timer-sand"
    _attr_device_class = SensorDeviceClass.DURATION
    _attr_state_class = SensorStateClass.MEASUREMENT
    _attr_native_unit_of_measurement = UnitOfTime.SECONDS

    @property
    def native_value(self) -> float:
        requests = _cloud_section(self.coordinator.data, "requests")
        return _number(requests.get("cooldown_remaining_seconds"))

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        requests = _cloud_section(self.coordinator.data, "requests")
        return {
            "rate_limit_events": requests.get("rate_limit_events"),
            "retry_events": requests.get("retry_events"),
            "queued_tickets": requests.get("queued_tickets"),
            "last_rate_limit": requests.get("last_rate_limit"),
        }


class NasBackupTaskSensor(NasBackupEntity, SensorEntity):
    """Latest status for one sync task."""

    def __init__(
        self,
        coordinator: NasBackupCoordinator,
        task: Mapping[str, Any],
    ) -> None:
        super().__init__(coordinator)
        self._key = task_key(task)
        self._attr_unique_id = f"{DOMAIN}_{coordinator.entry_id}_task_{self._key}"
        self._attr_name = self._display_name(task)

    @property
    def _task(self) -> dict[str, Any] | None:
        return self.coordinator.task(self._key)

    @property
    def available(self) -> bool:
        return self._task is not None

    @property
    def native_value(self) -> str:
        task = self._task
        if task is None:
            return "UNKNOWN"
        status = _upper(task.get("last_status"))
        return status or "UNKNOWN"

    @property
    def icon(self) -> str:
        status = self.native_value
        icons = {
            "FAILED": "mdi:cloud-alert",
            "COMPLETED": "mdi:cloud-check",
            "RUNNING": "mdi:cloud-sync",
            "PAUSED": "mdi:cloud-pause",
            "BLOCKED": "mdi:cloud-lock",
            "CANCELLED": "mdi:cloud-cancel",
            "RETIRED": "mdi:archive",
            "DISABLED": "mdi:cloud-off-outline",
        }
        return icons.get(status, "mdi:cloud-question")

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        task = self._task
        data = self.coordinator.data
        if task is None:
            return {
                "stale": True,
                "monitor_error": data.error if data else None,
            }
        latest_job = self.coordinator.latest_job(str(task.get("repo_id") or ""))
        attributes: dict[str, Any] = {
            "task_name": task.get("name"),
            "repo_id": task.get("repo_id"),
            "task_id": task.get("task_id"),
            "dataset": task.get("dataset"),
            "source_subdir": task.get("source_subdir"),
            "task_status": task.get("status"),
            "last_status": task.get("last_status"),
            "last_error": task.get("last_error") or "",
            "last_backup_at": _iso_from_ns(task.get("last_backup_at_ns")),
            "last_backup_at_ns": task.get("last_backup_at_ns"),
            "stats": task.get("stats"),
            "latest_snapshot": task.get("latest_snapshot"),
            "remote": task.get("remote"),
            "task_error": task.get("error") or "",
            "online": data.online if data else False,
            "stale": data.stale if data else True,
            "monitor_error": data.error if data else None,
            "last_success": (
                data.last_success.isoformat() if data and data.last_success else None
            ),
        }
        if latest_job is not None:
            attributes["latest_job"] = _job_summary(latest_job)
        return attributes

    def _handle_coordinator_update(self) -> None:
        task = self._task
        if task is not None:
            self._attr_name = self._display_name(task)
        super()._handle_coordinator_update()

    @staticmethod
    def _display_name(task: Mapping[str, Any]) -> str:
        name = str(task.get("name") or "").strip()
        return f"{TASK_SENSOR_PREFIX} {name or task_key(task)}"

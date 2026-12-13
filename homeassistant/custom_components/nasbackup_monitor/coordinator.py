"""Data update coordinator for the NAS 115 Backup Monitor integration."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from homeassistant.util import dt as dt_util

from .api import MonitorApiError, fetch_monitor, normalize_urlbase
from .const import (
    ACTIVE_JOB_STATUSES,
    CONF_TOKEN,
    CONF_URLBASE,
    DEFAULT_SCAN_INTERVAL,
    DOMAIN,
    FAILED_STATUS,
)

_LOGGER = logging.getLogger(__name__)


def task_key(task: Mapping[str, Any]) -> str:
    """Return a stable key for a task across polls."""
    repo_id = str(task.get("repo_id") or "").strip()
    task_id = str(task.get("task_id") or "").strip()
    if repo_id or task_id:
        return f"{repo_id}:{task_id}"
    return str(task.get("name") or "unknown").strip() or "unknown"


@dataclass(frozen=True, slots=True)
class MonitorSnapshot:
    """Normalized monitor payload with offline/stale information."""

    online: bool
    error: str | None
    fetched_at: datetime
    last_success: datetime | None
    stale: bool
    version: str | None = None
    generated_at: str | None = None
    generated_at_epoch: float | None = None
    jobs: list[dict[str, Any]] = field(default_factory=list)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    cloud_115: dict[str, Any] = field(default_factory=dict)
    alerts: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_payload(
        cls,
        payload: Mapping[str, Any],
        *,
        fetched_at: datetime,
    ) -> MonitorSnapshot:
        """Build a snapshot from a successful API response."""
        version = payload.get("version")
        generated_at = payload.get("generated_at")
        generated_at_epoch = _optional_float(payload.get("generated_at_epoch"))
        cloud_115 = payload.get("cloud_115")
        return cls(
            online=True,
            error=None,
            fetched_at=fetched_at,
            last_success=fetched_at,
            stale=False,
            version=version if isinstance(version, str) else None,
            generated_at=generated_at if isinstance(generated_at, str) else None,
            generated_at_epoch=generated_at_epoch,
            jobs=_dict_list(payload.get("jobs")),
            tasks=_dict_list(payload.get("tasks")),
            cloud_115=dict(cloud_115) if isinstance(cloud_115, Mapping) else {},
            alerts=_dict_list(payload.get("alerts")),
        )

    @classmethod
    def offline(
        cls,
        error: str,
        *,
        fetched_at: datetime,
        previous: MonitorSnapshot | None = None,
    ) -> MonitorSnapshot:
        """Keep the last successful data while marking the API offline."""
        if previous is None:
            return cls(
                online=False,
                error=error,
                fetched_at=fetched_at,
                last_success=None,
                stale=True,
            )
        return replace(
            previous,
            online=False,
            error=error,
            fetched_at=fetched_at,
            stale=True,
        )


class NasBackupCoordinator(DataUpdateCoordinator[MonitorSnapshot]):
    """Poll the monitor API and keep entities available when it is offline."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        values = {**entry.data, **entry.options}
        self.entry_id = entry.entry_id
        self.urlbase = normalize_urlbase(str(values.get(CONF_URLBASE, "")))
        self._token = str(values.get(CONF_TOKEN, "") or "")
        self._session = async_get_clientsession(hass)
        self._last_snapshot: MonitorSnapshot | None = None
        self._last_error: str | None = None
        super().__init__(
            hass,
            _LOGGER,
            name=f"{DOMAIN} ({self.urlbase})",
            update_interval=timedelta(seconds=DEFAULT_SCAN_INTERVAL),
        )

    async def _async_update_data(self) -> MonitorSnapshot:
        """Fetch one payload; failures become an offline snapshot."""
        now = dt_util.utcnow()
        try:
            payload = await fetch_monitor(self._session, self.urlbase, self._token)
        except asyncio.CancelledError:
            raise
        except MonitorApiError as exc:
            message = str(exc)
            self._log_failure(message)
            return MonitorSnapshot.offline(
                message,
                fetched_at=now,
                previous=self._last_snapshot,
            )
        except Exception as exc:  # noqa: BLE001 - keep the offline sensor available
            message = f"{type(exc).__name__}: {exc}"
            if message != self._last_error:
                _LOGGER.exception("Unexpected error polling the monitor API")
            self._last_error = message
            return MonitorSnapshot.offline(
                message,
                fetched_at=now,
                previous=self._last_snapshot,
            )

        if self._last_snapshot is not None and not self._last_snapshot.online:
            _LOGGER.info("Monitor API is reachable again at %s", self.urlbase)
        self._last_error = None
        snapshot = MonitorSnapshot.from_payload(payload, fetched_at=now)
        self._last_snapshot = snapshot
        return snapshot

    def _log_failure(self, message: str) -> None:
        """Avoid writing the same warning to the log every few seconds."""
        if message != self._last_error:
            _LOGGER.warning("Monitor API unavailable: %s", message)
        else:
            _LOGGER.debug("Monitor API still unavailable: %s", message)
        self._last_error = message

    def task(self, key: str) -> dict[str, Any] | None:
        """Find a task by its stable key."""
        if self.data is None:
            return None
        for task in self.data.tasks:
            if task_key(task) == key:
                return task
        return None

    def latest_job(self, repo_id: str) -> dict[str, Any] | None:
        """Return the active job for a repository, or its latest job."""
        if self.data is None:
            return None
        jobs = [
            job
            for job in self.data.jobs
            if str(job.get("repo_id") or "") == repo_id
        ]
        if not jobs:
            return None
        active = [
            job
            for job in jobs
            if str(job.get("status") or "").strip().upper() in ACTIVE_JOB_STATUSES
        ]
        candidates = active or jobs
        return max(candidates, key=_updated_at)

    @property
    def active_jobs(self) -> list[dict[str, Any]]:
        """Return jobs that are currently running or blocked."""
        if self.data is None:
            return []
        return [
            job
            for job in self.data.jobs
            if str(job.get("status") or "").strip().upper() in ACTIVE_JOB_STATUSES
        ]

    @property
    def failed_tasks(self) -> list[dict[str, Any]]:
        """Return tasks whose most recent backup failed."""
        if self.data is None:
            return []
        return [
            task
            for task in self.data.tasks
            if str(task.get("last_status") or "").strip().upper() == FAILED_STATUS
        ]


def _dict_list(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [dict(item) for item in value if isinstance(item, Mapping)]


def _optional_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _updated_at(job: Mapping[str, Any]) -> float:
    value = job.get("updated_at")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    return float(value)

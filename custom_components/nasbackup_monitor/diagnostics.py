"""Diagnostics for the NAS 115 Backup Monitor integration."""

from __future__ import annotations

from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant

from .coordinator import NasBackupCoordinator


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant,
    entry: ConfigEntry,
) -> dict[str, Any]:
    """Return monitor data without exposing the bearer token."""
    coordinator: NasBackupCoordinator = entry.runtime_data
    data = coordinator.data
    if data is None:
        return {
            "entry": {"urlbase": coordinator.urlbase},
            "online": False,
            "error": "no poll completed yet",
        }
    return {
        "entry": {
            "urlbase": coordinator.urlbase,
            "token": "**REDACTED**",
        },
        "online": data.online,
        "stale": data.stale,
        "error": data.error,
        "version": data.version,
        "generated_at": data.generated_at,
        "fetched_at": data.fetched_at.isoformat(),
        "last_success": data.last_success.isoformat() if data.last_success else None,
        "tasks": data.tasks,
        "jobs": data.jobs,
        "cloud_115": data.cloud_115,
        "alerts": data.alerts,
    }

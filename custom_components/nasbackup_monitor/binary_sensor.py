"""Binary sensors for the NAS 115 Backup Monitor integration."""

from __future__ import annotations

from typing import Any

from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN
from .coordinator import NasBackupCoordinator
from .entity import NasBackupEntity


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the monitor connectivity binary sensor."""
    coordinator: NasBackupCoordinator = entry.runtime_data
    async_add_entities([NasBackupOnlineBinarySensor(coordinator)])


class NasBackupOnlineBinarySensor(NasBackupEntity, BinarySensorEntity):
    """Whether the monitor API is currently reachable and authorized."""

    _attr_name = "NasBackup Monitor Online"
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_icon = "mdi:server-network"

    def __init__(self, coordinator: NasBackupCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{DOMAIN}_{coordinator.entry_id}_monitor_online"

    @property
    def is_on(self) -> bool:
        """Return True when the latest poll succeeded."""
        data = self.coordinator.data
        return bool(data and data.online)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Expose poll diagnostics useful for dashboard alerts."""
        data = self.coordinator.data
        if data is None:
            return {}
        return {
            "urlbase": self.coordinator.urlbase,
            "last_attempt": data.fetched_at.isoformat(),
            "last_success": (
                data.last_success.isoformat() if data.last_success else None
            ),
            "stale": data.stale,
            "monitor_error": data.error,
            "api_version": data.version,
            "generated_at": data.generated_at,
        }

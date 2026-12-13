"""Shared entity helpers for the NAS 115 Backup Monitor integration."""

from __future__ import annotations

from urllib.parse import urlsplit

from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN, MANUFACTURER, MODEL, NAME, VERSION
from .coordinator import NasBackupCoordinator


class NasBackupEntity(CoordinatorEntity[NasBackupCoordinator]):
    """Base entity attached to the monitor service device."""

    _attr_has_entity_name = False

    @property
    def device_info(self) -> DeviceInfo:
        """Return a single device for the monitor API connection."""
        host = urlsplit(self.coordinator.urlbase).netloc
        return DeviceInfo(
            identifiers={(DOMAIN, f"service_{self.coordinator.entry_id}")},
            name=f"{NAME} ({host})" if host else NAME,
            manufacturer=MANUFACTURER,
            model=MODEL,
            sw_version=VERSION,
            configuration_url=self.coordinator.urlbase,
            entry_type=DeviceEntryType.SERVICE,
        )

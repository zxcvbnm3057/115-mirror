"""Config flow for the NAS 115 Backup Monitor integration."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

import voluptuous as vol
from homeassistant.config_entries import ConfigFlow, ConfigFlowResult
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.selector import (
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)

from .api import (
    MonitorApiError,
    MonitorAuthError,
    MonitorDisabledError,
    MonitorUnavailableError,
    fetch_monitor,
    normalize_urlbase,
)
from .const import CONF_TOKEN, CONF_URLBASE, DOMAIN, NAME


def _entry_title(urlbase: str) -> str:
    host = urlsplit(urlbase).netloc
    return f"{NAME} ({host})" if host else NAME


def _url_field(default: str | None = None) -> Any:
    if default is None:
        return vol.Required(CONF_URLBASE)
    return vol.Required(CONF_URLBASE, default=default)


def _url_selector() -> TextSelector:
    # Use a plain text field so a bare "host:port" is accepted as well.
    return TextSelector(TextSelectorConfig(type=TextSelectorType.TEXT))


def _token_selector() -> TextSelector:
    return TextSelector(TextSelectorConfig(type=TextSelectorType.PASSWORD))


async def _async_validate_connection(
    hass: HomeAssistant,
    urlbase: str,
    token: str,
) -> str | None:
    """Return a translation error key, or None when the API accepts us."""
    try:
        await fetch_monitor(async_get_clientsession(hass), urlbase, token)
    except MonitorAuthError:
        return "invalid_auth"
    except MonitorDisabledError:
        return "monitor_disabled"
    except MonitorUnavailableError:
        return "cannot_connect"
    except MonitorApiError:
        return "unknown"
    return None


class NasBackupConfigFlow(ConfigFlow, domain=DOMAIN):
    """Handle adding and reconfiguring a monitor endpoint."""

    VERSION = 1

    async def async_step_user(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Handle the initial setup form."""
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                urlbase = normalize_urlbase(str(user_input.get(CONF_URLBASE, "")))
            except ValueError:
                errors["base"] = "invalid_url"
            else:
                token = str(user_input.get(CONF_TOKEN, "") or "").strip()
                if not token:
                    errors["base"] = "invalid_auth"
                else:
                    await self.async_set_unique_id(urlbase)
                    self._abort_if_unique_id_configured()
                    error = await _async_validate_connection(
                        self.hass,
                        urlbase,
                        token,
                    )
                    if error:
                        errors["base"] = error
                    else:
                        return self.async_create_entry(
                            title=_entry_title(urlbase),
                            data={CONF_URLBASE: urlbase, CONF_TOKEN: token},
                        )

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    _url_field(): _url_selector(),
                    vol.Required(CONF_TOKEN): _token_selector(),
                }
            ),
            errors=errors,
        )

    async def async_step_reconfigure(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Allow changing the endpoint or rotating the bearer token."""
        entry = self._get_reconfigure_entry()
        current = {**entry.data, **entry.options}
        errors: dict[str, str] = {}

        if user_input is not None:
            try:
                urlbase = normalize_urlbase(
                    str(user_input.get(CONF_URLBASE, current.get(CONF_URLBASE, "")))
                )
            except ValueError:
                errors["base"] = "invalid_url"
            else:
                token = str(user_input.get(CONF_TOKEN, "") or "").strip()
                if not token:
                    token = str(current.get(CONF_TOKEN, "") or "")
                if not token:
                    errors["base"] = "invalid_auth"
                else:
                    for other in self.hass.config_entries.async_entries(DOMAIN):
                        if (
                            other.entry_id != entry.entry_id
                            and other.unique_id == urlbase
                        ):
                            return self.async_abort(reason="already_configured")
                    error = await _async_validate_connection(
                        self.hass,
                        urlbase,
                        token,
                    )
                    if error:
                        errors["base"] = error
                    else:
                        self.hass.config_entries.async_update_entry(
                            entry,
                            unique_id=urlbase,
                            title=_entry_title(urlbase),
                            data={CONF_URLBASE: urlbase, CONF_TOKEN: token},
                        )
                        await self.hass.config_entries.async_reload(entry.entry_id)
                        return self.async_abort(reason="reconfigure_successful")

        return self.async_show_form(
            step_id="reconfigure",
            data_schema=vol.Schema(
                {
                    _url_field(str(current.get(CONF_URLBASE, ""))): _url_selector(),
                    vol.Optional(CONF_TOKEN): _token_selector(),
                }
            ),
            errors=errors,
        )

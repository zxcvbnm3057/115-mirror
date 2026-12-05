"""Mutable runtime overrides edited from the Web console.

The TOML file remains the deployment baseline; runtime overrides are stored in
a 0600 JSON file so the UI can update 115 credentials, retention defaults and
alert settings without rewriting comments or requiring a container restart.
Sensitive values are never returned to templates unmasked.
"""

from __future__ import annotations

import base64
import os
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.config import Settings
from app.errors import IntegrityError, ValidationError
from app.utils.atomic import FileLock, read_json, write_json

RUNTIME_VERSION = 1


class RuntimeStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._lock_path = self.path.with_name(self.path.name + ".lock")

    def load_raw(self) -> dict[str, Any]:
        payload = read_json(self.path, default=None)
        if not isinstance(payload, dict):
            return {"version": RUNTIME_VERSION}
        return payload

    def apply(self, settings: Settings) -> Settings:
        raw = self.load_raw()
        cloud_raw = raw.get("115") if isinstance(raw.get("115"), dict) else {}
        retention_raw = (
            raw.get("retention") if isinstance(raw.get("retention"), dict) else {}
        )
        alert_raw = raw.get("alerts") if isinstance(raw.get("alerts"), dict) else {}
        resource_raw = (
            raw.get("resources") if isinstance(raw.get("resources"), dict) else {}
        )
        logging_raw = (
            raw.get("logging") if isinstance(raw.get("logging"), dict) else {}
        )
        web_raw = raw.get("web") if isinstance(raw.get("web"), dict) else {}
        cloud = settings.cloud115
        if cloud_raw.get("app_id"):
            cloud = replace(cloud, app_id=str(cloud_raw["app_id"]))
        if cloud_raw.get("app_secret"):
            cloud = replace(cloud, app_secret=str(cloud_raw["app_secret"]))
        if cloud_raw.get("redirect_uri"):
            cloud = replace(cloud, redirect_uri=str(cloud_raw["redirect_uri"]))
        retention = settings.retention
        if "max_remote_snapshots" in retention_raw:
            value = retention_raw["max_remote_snapshots"]
            retention = replace(
                retention,
                max_remote_snapshots=None if value in (None, "", 0) else int(value),
            )
        if "rollback_window_seconds" in retention_raw:
            retention = replace(
                retention,
                rollback_window_seconds=int(retention_raw["rollback_window_seconds"]),
            )
        if "gc_isolation_seconds" in retention_raw:
            retention = replace(
                retention,
                gc_isolation_seconds=int(retention_raw["gc_isolation_seconds"]),
            )
        alerts = settings.alerts
        if "webhook_url" in alert_raw:
            alerts = replace(alerts, webhook_url=str(alert_raw["webhook_url"] or ""))
        for key in (
            "smtp_enabled",
            "smtp_host",
            "smtp_port",
            "smtp_security",
            "smtp_username",
            "smtp_from",
            "smtp_to",
            "smtp_timeout_seconds",
            "smtp_subject_prefix",
        ):
            if key in alert_raw:
                value = alert_raw[key]
                if key == "smtp_enabled":
                    value = bool(value)
                elif key == "smtp_port":
                    value = int(value)
                elif key == "smtp_timeout_seconds":
                    value = float(value)
                else:
                    value = str(value or "")
                alerts = replace(alerts, **{key: value})
        sealed_smtp = str(alert_raw.get("smtp_password_sealed", "") or "").strip()
        if sealed_smtp:
            alerts = replace(alerts, smtp_password=self._unseal_secret(
                sealed_smtp, b"nasbackup-smtp-password-v1"
            ))
        elif "smtp_password" in alert_raw:
            alerts = replace(alerts, smtp_password=str(alert_raw["smtp_password"] or ""))
        resources = settings.resources
        for key in (
            "buffer_bytes",
            "upload_queue_max_items",
            "download_concurrency",
            "task_memory_limit_bytes",
            "hash_interval_days",
            "db_integrity_interval_days",
            "logical_block_max_bytes",
            "small_file_max_bytes",
        ):
            if key in resource_raw:
                resources = replace(resources, **{key: int(resource_raw[key])})
        for key in ("split_enabled", "pack_small_files_enabled"):
            if key in resource_raw:
                resources = replace(resources, **{key: bool(resource_raw[key])})
        logging_settings = settings.logging
        if "level" in logging_raw:
            logging_settings = replace(
                logging_settings,
                level=str(logging_raw["level"]).upper(),
            )
        web = settings.web
        for key in (
            "session_cookie",
            "session_ttl_seconds",
            "login_max_attempts",
            "login_window_seconds",
            "lockout_seconds",
            "secure_cookies",
            "trust_proxy_headers",
            "max_request_bytes",
        ):
            if key not in web_raw:
                continue
            value = web_raw[key]
            if key in {"secure_cookies", "trust_proxy_headers"}:
                value = bool(value)
            elif key in {
                "session_ttl_seconds",
                "login_max_attempts",
                "login_window_seconds",
                "lockout_seconds",
                "max_request_bytes",
            }:
                value = int(value)
            else:
                value = str(value or "")
            web = replace(web, **{key: value})
        return replace(
            settings,
            cloud115=cloud,
            retention=retention,
            alerts=alerts,
            resources=resources,
            logging=logging_settings,
            web=web,
        )

    def save_115(
        self,
        *,
        app_id: str,
        app_secret: str | None,
        redirect_uri: str,
    ) -> None:
        if not app_id.strip():
            raise ValidationError("115 app_id is required")
        values: dict[str, Any] = {
            "app_id": app_id.strip(),
            "redirect_uri": redirect_uri.strip(),
        }
        if app_secret is not None and app_secret.strip():
            values["app_secret"] = app_secret.strip()
        self._patch("115", values)

    def save_retention(
        self,
        *,
        max_remote_snapshots: int | None,
        rollback_window_seconds: int,
        gc_isolation_seconds: int,
    ) -> None:
        if max_remote_snapshots is not None and int(max_remote_snapshots) < 1:
            raise ValidationError("max_remote_snapshots must be a positive integer")
        if int(rollback_window_seconds) < 0 or int(gc_isolation_seconds) < 0:
            raise ValidationError("retention windows must be non-negative")
        self._patch(
            "retention",
            {
                "max_remote_snapshots": max_remote_snapshots,
                "rollback_window_seconds": int(rollback_window_seconds),
                "gc_isolation_seconds": int(gc_isolation_seconds),
            },
        )

    def save_alerts(self, *, webhook_url: str) -> None:
        self._patch("alerts", {"webhook_url": webhook_url.strip()})

    def save_smtp(self, **values: Any) -> None:
        allowed = {
            "smtp_enabled",
            "smtp_host",
            "smtp_port",
            "smtp_security",
            "smtp_username",
            "smtp_password",
            "smtp_from",
            "smtp_to",
            "smtp_timeout_seconds",
            "smtp_subject_prefix",
        }
        unknown = set(values) - allowed
        if unknown:
            raise ValidationError(f"unknown SMTP settings: {sorted(unknown)}")
        security = str(values.get("smtp_security", "starttls")).lower()
        if security not in {"starttls", "ssl", "none"}:
            raise ValidationError("SMTP security must be starttls, ssl or none")
        values["smtp_security"] = security
        values["smtp_enabled"] = bool(values.get("smtp_enabled", False))
        values["smtp_port"] = int(values.get("smtp_port", 587))
        values["smtp_timeout_seconds"] = float(values.get("smtp_timeout_seconds", 15.0))
        password = str(values.pop("smtp_password", "") or "")
        if password:
            values["smtp_password_sealed"] = self._seal_secret(
                password, b"nasbackup-smtp-password-v1"
            )
            values["smtp_password"] = ""
        self._patch("alerts", values)

    def _seal_secret(self, value: str, aad: bytes) -> str:
        nonce = os.urandom(12)
        sealed = AESGCM(self._local_secret()).encrypt(
            nonce, value.encode("utf-8"), aad
        )
        return base64.b64encode(nonce + sealed).decode("ascii")

    def _unseal_secret(self, value: str, aad: bytes) -> str:
        try:
            envelope = base64.b64decode(value, validate=True)
            nonce, ciphertext = envelope[:12], envelope[12:]
            raw = AESGCM(self._local_secret()).decrypt(nonce, ciphertext, aad)
            return raw.decode("utf-8")
        except Exception as exc:  # noqa: BLE001
            raise IntegrityError("sealed SMTP password cannot be unsealed") from exc

    def save_resources(self, **values: Any) -> None:
        allowed = {
            "buffer_bytes",
            "upload_queue_max_items",
            "download_concurrency",
            "task_memory_limit_bytes",
            "hash_interval_days",
            "db_integrity_interval_days",
            "logical_block_max_bytes",
            "small_file_max_bytes",
            "split_enabled",
            "pack_small_files_enabled",
        }
        unknown = set(values) - allowed
        if unknown:
            raise ValidationError(f"unknown resource settings: {sorted(unknown)}")
        for key in (
            "buffer_bytes",
            "upload_queue_max_items",
            "download_concurrency",
            "task_memory_limit_bytes",
            "hash_interval_days",
            "db_integrity_interval_days",
            "logical_block_max_bytes",
            "small_file_max_bytes",
        ):
            if key in values and int(values[key]) < 1:
                raise ValidationError(f"{key} must be positive")
        self._patch("resources", dict(values))

    def save_web(self, **values: Any) -> None:
        allowed = {
            "session_cookie",
            "session_ttl_seconds",
            "login_max_attempts",
            "login_window_seconds",
            "lockout_seconds",
            "secure_cookies",
            "trust_proxy_headers",
            "max_request_bytes",
        }
        unknown = set(values) - allowed
        if unknown:
            raise ValidationError(f"unknown web settings: {sorted(unknown)}")
        cookie = str(values.get("session_cookie", "") or "").strip()
        if cookie:
            values["session_cookie"] = cookie
        else:
            values.pop("session_cookie", None)
        for key in (
            "session_ttl_seconds",
            "login_max_attempts",
            "login_window_seconds",
            "lockout_seconds",
            "max_request_bytes",
        ):
            if key in values and int(values[key]) < 1:
                raise ValidationError(f"{key} must be positive")
        self._patch("web", dict(values))

    def save_logging(self, *, level: str) -> None:
        normalized = (level or "INFO").upper()
        if normalized not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValidationError("invalid log level")
        self._patch("logging", {"level": normalized})

    def repo_key(self) -> bytes | None:
        raw = self.load_raw()
        security = raw.get("security") if isinstance(raw.get("security"), dict) else {}
        sealed = str(security.get("repo_key_sealed", "")).strip()
        if sealed:
            try:
                envelope = base64.b64decode(sealed, validate=True)
            except Exception as exc:  # noqa: BLE001
                raise IntegrityError("sealed repository key is malformed") from exc
            if len(envelope) < 12 + 32 + 16:
                raise IntegrityError("sealed repository key is truncated")
            nonce, ciphertext = envelope[:12], envelope[12:]
            try:
                key = AESGCM(self._local_secret()).decrypt(
                    nonce, ciphertext, b"nasbackup-repo-key-v1"
                )
            except Exception as exc:  # noqa: BLE001
                raise IntegrityError("repository key cannot be unsealed") from exc
            if len(key) != 32:
                raise IntegrityError("repository key must be 32 bytes")
            return key
        # Backward-compatible plaintext field from older builds; new writes use
        # the sealed field.  The next save migrates it.
        value = str(security.get("repo_key_hex", "")).strip()
        if not value:
            return None
        try:
            key = bytes.fromhex(value)
        except ValueError as exc:
            raise ValidationError("repository key must be hexadecimal") from exc
        if len(key) != 32:
            raise ValidationError("repository key must be 32 bytes")
        return key

    def save_repo_key(self, key_hex: str | None) -> None:
        value = (key_hex or "").strip()
        existing = self.repo_key()
        if existing is not None:
            if not value:
                raise ValidationError(
                    "the repository key is immutable and cannot be cleared"
                )
            try:
                candidate = bytes.fromhex(value)
            except ValueError as exc:
                raise ValidationError("repository key must be hexadecimal") from exc
            if len(candidate) != 32:
                raise ValidationError("repository key must be 32 bytes")
            if candidate != existing:
                raise ValidationError(
                    "the repository key is immutable; a recovery pack can only "
                    "be imported on a blank instance"
                )
        if value:
            try:
                key = bytes.fromhex(value)
            except ValueError as exc:
                raise ValidationError("repository key must be hexadecimal") from exc
            if len(key) != 32:
                raise ValidationError("repository key must be 32 bytes")
            nonce = os.urandom(12)
            sealed = AESGCM(self._local_secret()).encrypt(
                nonce, key, b"nasbackup-repo-key-v1"
            )
            self._patch(
                "security",
                {
                    "repo_key_hex": "",
                    "repo_key_sealed": base64.b64encode(
                        nonce + sealed
                    ).decode("ascii"),
                },
            )
        else:
            self._patch(
                "security", {"repo_key_hex": "", "repo_key_sealed": ""}
            )

    def _local_secret(self) -> bytes:
        path = self.path.parent / "local-key"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                os.write(fd, os.urandom(32))
                os.fsync(fd)
            finally:
                os.close(fd)
        data = path.read_bytes()
        if len(data) != 32:
            raise IntegrityError("local key secret is malformed")
        return data

    def _patch(self, section: str, values: dict[str, Any]) -> None:
        with self._lock, FileLock(self._lock_path, timeout=10):
            payload = self.load_raw()
            payload["version"] = RUNTIME_VERSION
            current = payload.get(section)
            if not isinstance(current, dict):
                current = {}
            current.update(values)
            payload[section] = current
            write_json(self.path, payload, mode=0o600)

    def masked(self) -> dict[str, Any]:
        raw = self.load_raw()
        cloud = raw.get("115") if isinstance(raw.get("115"), dict) else {}
        alerts = raw.get("alerts") if isinstance(raw.get("alerts"), dict) else {}
        return {
            "115": {
                "app_id": cloud.get("app_id", ""),
                "app_secret_configured": bool(cloud.get("app_secret")),
                "redirect_uri": cloud.get("redirect_uri", ""),
            },
            "retention": raw.get("retention", {}),
            "web": {
                "session_cookie": raw.get("web", {}).get("session_cookie", "nasb_session")
                if isinstance(raw.get("web"), dict)
                else "nasb_session",
                "session_ttl_seconds": raw.get("web", {}).get("session_ttl_seconds", 43200)
                if isinstance(raw.get("web"), dict)
                else 43200,
                "login_max_attempts": raw.get("web", {}).get("login_max_attempts", 5)
                if isinstance(raw.get("web"), dict)
                else 5,
                "login_window_seconds": raw.get("web", {}).get("login_window_seconds", 900)
                if isinstance(raw.get("web"), dict)
                else 900,
                "lockout_seconds": raw.get("web", {}).get("lockout_seconds", 900)
                if isinstance(raw.get("web"), dict)
                else 900,
                "secure_cookies": raw.get("web", {}).get("secure_cookies", False)
                if isinstance(raw.get("web"), dict)
                else False,
                "trust_proxy_headers": raw.get("web", {}).get("trust_proxy_headers", False)
                if isinstance(raw.get("web"), dict)
                else False,
                "max_request_bytes": raw.get("web", {}).get("max_request_bytes", 2097152)
                if isinstance(raw.get("web"), dict)
                else 2097152,
            },
            "alerts": {
                "webhook_url": alerts.get("webhook_url", ""),
                "smtp_enabled": bool(alerts.get("smtp_enabled", False)),
                "smtp_host": alerts.get("smtp_host", ""),
                "smtp_port": alerts.get("smtp_port", 587),
                "smtp_security": alerts.get("smtp_security", "starttls"),
                "smtp_username": alerts.get("smtp_username", ""),
                "smtp_password_configured": bool(
                    alerts.get("smtp_password_sealed")
                    or alerts.get("smtp_password")
                ),
                "smtp_from": alerts.get("smtp_from", ""),
                "smtp_to": alerts.get("smtp_to", ""),
                "smtp_timeout_seconds": alerts.get("smtp_timeout_seconds", 15),
                "smtp_subject_prefix": alerts.get("smtp_subject_prefix", "[NASB]"),
            },
            "security": {
                "repo_key_configured": self.repo_key() is not None
            },
        }

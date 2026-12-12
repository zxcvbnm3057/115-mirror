"""Configuration loading and validation.

Configuration is intentionally boring and explicit: a TOML file, optional
environment overrides and immutable dataclasses.  Secrets are never printed by
``describe()``.
"""

from __future__ import annotations

import os
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from app.errors import ConfigError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.toml"

MIB = 1024 * 1024
GIB = 1024 * MIB
DAY = 24 * 60 * 60


def _get(section: Mapping[str, Any], key: str, default: Any) -> Any:
    value = section.get(key, default)
    if value is None:
        return default
    return value


def _int(value: Any, name: str, minimum: int | None = None) -> int:
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be an integer") from exc
    if minimum is not None and result < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return result


def _float(value: Any, name: str, minimum: float | None = None) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number") from exc
    if minimum is not None and result < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return result


def _ratio(value: Any, name: str) -> float:
    result = _float(value, name, 0.0)
    if result >= 1.0:
        raise ConfigError(f"{name} must be < 1")
    return result


def _bool(value: Any, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"1", "true", "yes", "on"}:
            return True
        if lowered in {"0", "false", "no", "off"}:
            return False
    raise ConfigError(f"{name} must be a boolean")


def _path(value: Any, base: Path) -> Path:
    path = Path(str(value)).expanduser()
    if not path.is_absolute():
        path = base / path
    return path


@dataclass(frozen=True, slots=True)
class PathSettings:
    data_dir: Path
    database_dir: Path
    log_dir: Path
    temp_dir: Path
    state_dir: Path
    secret_dir: Path

    def ensure(self) -> None:
        for directory in (
            self.data_dir,
            self.database_dir,
            self.log_dir,
            self.temp_dir,
            self.state_dir,
            self.secret_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True, slots=True)
class WebSettings:
    host: str = "127.0.0.1"
    port: int = 8787
    session_cookie: str = "nasb_session"
    session_ttl_seconds: int = 12 * 3600
    login_max_attempts: int = 5
    login_window_seconds: int = 900
    lockout_seconds: int = 900
    secure_cookies: bool = False
    trust_proxy_headers: bool = False
    max_request_bytes: int = 2 * MIB
    scheduler_enabled: bool = True
    scheduler_poll_seconds: float = 15.0
    restore_root: Path = Path("/restore")
    monitor_token: str = ""
    monitor_cors_origin: str = "*"
    display_timezone: str = "Asia/Shanghai"

    def __post_init__(self) -> None:
        root = self.restore_root
        if root.anchor != "/" or root == Path("/") or ".." in root.parts or "\x00" in str(root):
            raise ConfigError("web.restore_root must be an absolute directory other than /")


@dataclass(frozen=True, slots=True)
class Cloud115Settings:
    app_id: str = ""
    app_secret: str = ""
    redirect_uri: str = ""
    api_base: str = "https://proapi.115.com"
    passport_base: str = "https://passportapi.115.com"
    token_file: Path = Path("115-tokens.json")
    request_timeout_seconds: float = 30.0
    connect_timeout_seconds: float = 10.0
    max_retries: int = 4
    backoff_base_seconds: float = 0.5
    backoff_max_seconds: float = 30.0
    account_concurrency: int = 2
    download_concurrency: int = 2
    multipart_threshold_bytes: int = 64 * MIB
    multipart_part_size_bytes: int = 16 * MIB
    max_parts: int = 10_000
    min_part_size_bytes: int = 100 * 1024
    max_object_size_bytes: int = 15 * GIB
    upload_visibility_attempts: int = 8
    upload_visibility_delay_seconds: float = 1.5
    api_min_interval_seconds: float = 0.0
    rate_limit_max_attempts: int = 8
    rate_limit_base_delay_seconds: float = 1.0
    rate_limit_max_delay_seconds: float = 60.0
    rate_limit_jitter_seconds: float = 0.25
    oss_signature_version: str = "v1"
    user_agent: str = "nasbackup/0.1.0"


@dataclass(frozen=True, slots=True)
class ZfsSettings:
    enabled: bool = True
    binary: str = "/sbin/zfs"
    dataset: str = ""
    snapshot_prefix: str = "s115"
    hold_tag: str = "nasbackup"
    command_timeout_seconds: float = 60.0
    snapdir_required: bool = True
    mount_root: Path | None = None
    mock: bool = False


@dataclass(frozen=True, slots=True)
class RetentionSettings:
    max_remote_snapshots: int | None = None
    rollback_window_seconds: int = 7 * DAY
    gc_isolation_seconds: int = DAY
    gc_batch_size: int = 100
    delete_confirm_interval_seconds: float = 2.0
    delete_confirm_budget_seconds: float = 600.0


@dataclass(frozen=True, slots=True)
class ResourceSettings:
    buffer_bytes: int = 4 * MIB
    upload_queue_max_items: int = 64
    upload_buffer_min_bytes: int = 8 * MIB
    upload_buffer_max_bytes: int = 512 * MIB
    download_concurrency: int = 2
    task_memory_limit_bytes: int = 512 * MIB
    split_enabled: bool = False
    pack_small_files_enabled: bool = False
    logical_block_max_bytes: int = 256 * MIB
    block_size_jitter_ratio: float = 0.2
    small_file_max_bytes: int = 1 * MIB
    hash_interval_days: int = 30
    db_integrity_interval_days: int = 7


@dataclass(frozen=True, slots=True)
class LoggingSettings:
    level: str = "INFO"
    json: bool = False
    file_name: str = "nasbackup.log"
    audit_file_name: str = "audit.jsonl"
    max_bytes: int = 10 * MIB
    backups: int = 5


@dataclass(frozen=True, slots=True)
class AlertSettings:
    webhook_url: str = ""
    timeout_seconds: float = 10.0
    smtp_enabled: bool = False
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_security: str = "starttls"
    smtp_username: str = ""
    smtp_password: str = ""
    smtp_from: str = ""
    smtp_to: str = ""
    smtp_timeout_seconds: float = 15.0
    smtp_subject_prefix: str = "[NASB]"


@dataclass(frozen=True, slots=True)
class Settings:
    base_dir: Path
    paths: PathSettings
    web: WebSettings
    cloud115: Cloud115Settings
    zfs: ZfsSettings
    retention: RetentionSettings
    resources: ResourceSettings
    logging: LoggingSettings
    alerts: AlertSettings
    source_path: Path | None = None

    def describe(self) -> dict[str, Any]:
        """Return a redacted, JSON-friendly view for the settings page."""
        return {
            "base_dir": str(self.base_dir),
            "paths": {
                "data_dir": str(self.paths.data_dir),
                "database_dir": str(self.paths.database_dir),
                "log_dir": str(self.paths.log_dir),
                "temp_dir": str(self.paths.temp_dir),
                "state_dir": str(self.paths.state_dir),
            },
            "web": {
                "host": self.web.host,
                "port": self.web.port,
                "session_ttl_seconds": self.web.session_ttl_seconds,
                "login_max_attempts": self.web.login_max_attempts,
                "lockout_seconds": self.web.lockout_seconds,
                "secure_cookies": self.web.secure_cookies,
                "scheduler_enabled": self.web.scheduler_enabled,
                "scheduler_poll_seconds": self.web.scheduler_poll_seconds,
                "restore_root": str(self.web.restore_root),
            },
            "cloud115": {
                "app_id": self.cloud115.app_id,
                "app_secret": "***" if self.cloud115.app_secret else "",
                "redirect_uri": self.cloud115.redirect_uri,
                "api_base": self.cloud115.api_base,
                "account_concurrency": self.cloud115.account_concurrency,
                "multipart_threshold_bytes": self.cloud115.multipart_threshold_bytes,
                "multipart_part_size_bytes": self.cloud115.multipart_part_size_bytes,
            },
            "zfs": {
                "enabled": self.zfs.enabled,
                "binary": self.zfs.binary,
                "dataset": self.zfs.dataset,
                "snapshot_prefix": self.zfs.snapshot_prefix,
                "hold_tag": self.zfs.hold_tag,
                "mock": self.zfs.mock,
                "mount_root": str(self.zfs.mount_root) if self.zfs.mount_root else "",
                "ssh_port": self.zfs.ssh_port,
            },
            "retention": {
                "max_remote_snapshots": self.retention.max_remote_snapshots,
                "rollback_window_seconds": self.retention.rollback_window_seconds,
                "gc_isolation_seconds": self.retention.gc_isolation_seconds,
                "gc_batch_size": self.retention.gc_batch_size,
            },
            "resources": {
                "buffer_bytes": self.resources.buffer_bytes,
                "upload_queue_max_items": self.resources.upload_queue_max_items,
                "upload_buffer_min_bytes": self.resources.upload_buffer_min_bytes,
                "upload_buffer_max_bytes": self.resources.upload_buffer_max_bytes,
                "split_enabled": self.resources.split_enabled,
                "pack_small_files_enabled": self.resources.pack_small_files_enabled,
                "logical_block_max_bytes": self.resources.logical_block_max_bytes,
                "block_size_jitter_ratio": self.resources.block_size_jitter_ratio,
                "small_file_max_bytes": self.resources.small_file_max_bytes,
                "hash_interval_days": self.resources.hash_interval_days,
            },
            "logging": {"level": self.logging.level, "json": self.logging.json},
            "alerts": {
                "webhook_configured": bool(self.alerts.webhook_url),
                "smtp_enabled": self.alerts.smtp_enabled,
                "smtp_host": self.alerts.smtp_host,
                "smtp_port": self.alerts.smtp_port,
                "smtp_security": self.alerts.smtp_security,
                "smtp_username": self.alerts.smtp_username,
                "smtp_password_configured": bool(self.alerts.smtp_password),
                "smtp_from": self.alerts.smtp_from,
                "smtp_to": self.alerts.smtp_to,
            },
        }

    def with_retention(self, **changes: Any) -> Settings:
        return replace(self, retention=replace(self.retention, **changes))


_ENV_OVERRIDES: dict[str, tuple[str, str]] = {
    "NASB_DATA_DIR": ("paths", "data_dir"),
    "NASB_DB_DIR": ("paths", "database_dir"),
    "NASB_LOG_DIR": ("paths", "log_dir"),
    "NASB_TEMP_DIR": ("paths", "temp_dir"),
    "NASB_STATE_DIR": ("paths", "state_dir"),
    "NASB_SECRET_DIR": ("paths", "secret_dir"),
    "NASB_WEB_HOST": ("web", "host"),
    "NASB_WEB_PORT": ("web", "port"),
    "NASB_WEB_SESSION_COOKIE": ("web", "session_cookie"),
    "NASB_WEB_SESSION_TTL_SECONDS": ("web", "session_ttl_seconds"),
    "NASB_WEB_LOGIN_MAX_ATTEMPTS": ("web", "login_max_attempts"),
    "NASB_WEB_LOGIN_WINDOW_SECONDS": ("web", "login_window_seconds"),
    "NASB_WEB_LOCKOUT_SECONDS": ("web", "lockout_seconds"),
    "NASB_WEB_SECURE_COOKIES": ("web", "secure_cookies"),
    "NASB_WEB_TRUST_PROXY_HEADERS": ("web", "trust_proxy_headers"),
    "NASB_WEB_MAX_REQUEST_BYTES": ("web", "max_request_bytes"),
    "NASB_WEB_SCHEDULER_ENABLED": ("web", "scheduler_enabled"),
    "NASB_WEB_SCHEDULER_POLL_SECONDS": ("web", "scheduler_poll_seconds"),
    "NASB_WEB_RESTORE_ROOT": ("web", "restore_root"),
    "NASB_WEB_MONITOR_TOKEN": ("web", "monitor_token"),
    "NASB_WEB_MONITOR_CORS_ORIGIN": ("web", "monitor_cors_origin"),
    "NASB_WEB_DISPLAY_TIMEZONE": ("web", "display_timezone"),
    "NASB_115_APP_ID": ("cloud115", "app_id"),
    "NASB_115_APP_SECRET": ("cloud115", "app_secret"),
    "NASB_115_REDIRECT_URI": ("cloud115", "redirect_uri"),
    "NASB_115_API_BASE": ("cloud115", "api_base"),
    "NASB_115_PASSPORT_BASE": ("cloud115", "passport_base"),
    "NASB_ZFS_BINARY": ("zfs", "binary"),
    "NASB_ZFS_DATASET": ("zfs", "dataset"),
    "NASB_ZFS_HOLD_TAG": ("zfs", "hold_tag"),
    "NASB_ZFS_MOCK": ("zfs", "mock"),
    "NASB_LOG_LEVEL": ("logging", "level"),
}


def _apply_env(raw: dict[str, dict[str, Any]]) -> None:
    for env_name, (section, key) in _ENV_OVERRIDES.items():
        value = os.environ.get(env_name)
        if value is None or value == "":
            continue
        raw.setdefault(section, {})[key] = value


def load_settings(path: str | Path | None = None) -> Settings:
    """Load TOML configuration (missing file means defaults) and env overrides."""
    source = Path(path) if path is not None else DEFAULT_CONFIG_PATH
    raw: dict[str, dict[str, Any]] = {}
    if source.exists():
        try:
            with source.open("rb") as handle:
                parsed = tomllib.load(handle)
        except (OSError, tomllib.TOMLDecodeError) as exc:
            raise ConfigError(f"cannot read config {source}: {exc}") from exc
        for section, values in parsed.items():
            if section.startswith("_"):
                continue
            if not isinstance(values, dict):
                raise ConfigError(f"config section {section!r} must be a table")
            raw[section] = dict(values)
    _apply_env(raw)
    base = source.parent if source.exists() else PROJECT_ROOT

    paths_raw = raw.get("paths", {})
    data_dir = _path(_get(paths_raw, "data_dir", "data"), base)
    paths = PathSettings(
        data_dir=data_dir,
        database_dir=_path(_get(paths_raw, "database_dir", data_dir / "db"), base),
        log_dir=_path(_get(paths_raw, "log_dir", data_dir / "logs"), base),
        temp_dir=_path(_get(paths_raw, "temp_dir", data_dir / "tmp"), base),
        state_dir=_path(_get(paths_raw, "state_dir", data_dir / "state"), base),
        secret_dir=_path(_get(paths_raw, "secret_dir", data_dir / "secrets"), base),
    )

    web_raw = raw.get("web", {})
    web = WebSettings(
        host=str(_get(web_raw, "host", "127.0.0.1")),
        port=_int(_get(web_raw, "port", 8787), "web.port", 1),
        session_cookie=str(_get(web_raw, "session_cookie", "nasb_session")),
        session_ttl_seconds=_int(
            _get(web_raw, "session_ttl_seconds", 12 * 3600), "web.session_ttl_seconds", 60
        ),
        login_max_attempts=_int(
            _get(web_raw, "login_max_attempts", 5), "web.login_max_attempts", 1
        ),
        login_window_seconds=_int(
            _get(web_raw, "login_window_seconds", 900), "web.login_window_seconds", 1
        ),
        lockout_seconds=_int(_get(web_raw, "lockout_seconds", 900), "web.lockout_seconds", 0),
        secure_cookies=_bool(_get(web_raw, "secure_cookies", False), "web.secure_cookies"),
        trust_proxy_headers=_bool(
            _get(web_raw, "trust_proxy_headers", False), "web.trust_proxy_headers"
        ),
        scheduler_enabled=_bool(
            _get(web_raw, "scheduler_enabled", True), "web.scheduler_enabled"
        ),
        scheduler_poll_seconds=_float(
            _get(web_raw, "scheduler_poll_seconds", 15.0),
            "web.scheduler_poll_seconds",
            1.0,
        ),
        max_request_bytes=_int(
            _get(web_raw, "max_request_bytes", 2 * MIB), "web.max_request_bytes", 1024
        ),
        restore_root=Path(str(_get(web_raw, "restore_root", "/restore"))),
        monitor_token=str(_get(web_raw, "monitor_token", "")),
        monitor_cors_origin=str(_get(web_raw, "monitor_cors_origin", "*")),
        display_timezone=str(_get(web_raw, "display_timezone", "Asia/Shanghai")),
    )

    cloud_raw = raw.get("115", {})
    token_file = _path(_get(cloud_raw, "token_file", "115-tokens.json"), paths.secret_dir)
    cloud115 = Cloud115Settings(
        app_id=str(_get(cloud_raw, "app_id", "")),
        app_secret=str(_get(cloud_raw, "app_secret", "")),
        redirect_uri=str(_get(cloud_raw, "redirect_uri", "")),
        api_base=str(_get(cloud_raw, "api_base", "https://proapi.115.com")).rstrip("/"),
        passport_base=str(
            _get(cloud_raw, "passport_base", "https://passportapi.115.com")
        ).rstrip("/"),
        token_file=token_file,
        request_timeout_seconds=_float(
            _get(cloud_raw, "request_timeout_seconds", 30.0),
            "115.request_timeout_seconds",
            0.1,
        ),
        connect_timeout_seconds=_float(
            _get(cloud_raw, "connect_timeout_seconds", 10.0),
            "115.connect_timeout_seconds",
            0.1,
        ),
        max_retries=_int(_get(cloud_raw, "max_retries", 4), "115.max_retries", 0),
        backoff_base_seconds=_float(
            _get(cloud_raw, "backoff_base_seconds", 0.5), "115.backoff_base_seconds", 0
        ),
        backoff_max_seconds=_float(
            _get(cloud_raw, "backoff_max_seconds", 30.0), "115.backoff_max_seconds", 0
        ),
        account_concurrency=_int(
            _get(cloud_raw, "account_concurrency", 2), "115.account_concurrency", 1
        ),
        download_concurrency=_int(
            _get(cloud_raw, "download_concurrency", 2), "115.download_concurrency", 1
        ),
        multipart_threshold_bytes=_int(
            _get(cloud_raw, "multipart_threshold_bytes", 64 * MIB),
            "115.multipart_threshold_bytes",
            0,
        ),
        multipart_part_size_bytes=_int(
            _get(cloud_raw, "multipart_part_size_bytes", 16 * MIB),
            "115.multipart_part_size_bytes",
            100 * 1024,
        ),
        max_parts=_int(_get(cloud_raw, "max_parts", 10_000), "115.max_parts", 1),
        min_part_size_bytes=_int(
            _get(cloud_raw, "min_part_size_bytes", 100 * 1024),
            "115.min_part_size_bytes",
            1,
        ),
        max_object_size_bytes=_int(
            _get(cloud_raw, "max_object_size_bytes", 15 * GIB),
            "115.max_object_size_bytes",
            1,
        ),
        upload_visibility_attempts=_int(
            _get(cloud_raw, "upload_visibility_attempts", 8),
            "115.upload_visibility_attempts",
            1,
        ),
        upload_visibility_delay_seconds=_float(
            _get(cloud_raw, "upload_visibility_delay_seconds", 1.5),
            "115.upload_visibility_delay_seconds",
            0,
        ),
        api_min_interval_seconds=_float(
            _get(cloud_raw, "api_min_interval_seconds", 0.0),
            "115.api_min_interval_seconds",
            0,
        ),
        rate_limit_max_attempts=_int(
            _get(cloud_raw, "rate_limit_max_attempts", 8),
            "115.rate_limit_max_attempts",
            1,
        ),
        rate_limit_base_delay_seconds=_float(
            _get(cloud_raw, "rate_limit_base_delay_seconds", 1.0),
            "115.rate_limit_base_delay_seconds",
            0,
        ),
        rate_limit_max_delay_seconds=_float(
            _get(cloud_raw, "rate_limit_max_delay_seconds", 60.0),
            "115.rate_limit_max_delay_seconds",
            0,
        ),
        rate_limit_jitter_seconds=_float(
            _get(cloud_raw, "rate_limit_jitter_seconds", 0.25),
            "115.rate_limit_jitter_seconds",
            0,
        ),
        oss_signature_version=str(_get(cloud_raw, "oss_signature_version", "v1")).lower(),
        user_agent=str(_get(cloud_raw, "user_agent", "nasbackup/0.1.0")),
    )
    if cloud115.oss_signature_version != "v1":
        raise ConfigError(
            "115.oss_signature_version: only 'v1' header signing is supported"
        )

    zfs_raw = raw.get("zfs", {})
    mount_root_raw = zfs_raw.get("mount_root")
    zfs = ZfsSettings(
        enabled=_bool(_get(zfs_raw, "enabled", True), "zfs.enabled"),
        binary=str(_get(zfs_raw, "binary", "/sbin/zfs")),
        dataset=str(_get(zfs_raw, "dataset", "")),
        snapshot_prefix=str(_get(zfs_raw, "snapshot_prefix", "s115")),
        hold_tag=str(_get(zfs_raw, "hold_tag", "nasbackup")),
        command_timeout_seconds=_float(
            _get(zfs_raw, "command_timeout_seconds", 60.0), "zfs.command_timeout_seconds", 1
        ),
        snapdir_required=_bool(_get(zfs_raw, "snapdir_required", True), "zfs.snapdir_required"),
        mount_root=_path(mount_root_raw, base) if mount_root_raw else None,
        mock=_bool(_get(zfs_raw, "mock", False), "zfs.mock"),
    )
    retention_raw = raw.get("retention", {})
    max_remote = retention_raw.get("max_remote_snapshots")
    if max_remote is not None and str(max_remote).strip().lower() in {"", "none", "null"}:
        max_remote = None
    retention = RetentionSettings(
        max_remote_snapshots=(
            None if max_remote is None else _int(max_remote, "retention.max_remote_snapshots", 1)
        ),
        rollback_window_seconds=_int(
            _get(retention_raw, "rollback_window_seconds", 7 * DAY),
            "retention.rollback_window_seconds",
            0,
        ),
        gc_isolation_seconds=_int(
            _get(retention_raw, "gc_isolation_seconds", DAY), "retention.gc_isolation_seconds", 0
        ),
        gc_batch_size=_int(
            _get(retention_raw, "gc_batch_size", 100), "retention.gc_batch_size", 1
        ),
        delete_confirm_interval_seconds=_float(
            _get(retention_raw, "delete_confirm_interval_seconds", 2.0),
            "retention.delete_confirm_interval_seconds",
            0.01,
        ),
        delete_confirm_budget_seconds=_float(
            _get(retention_raw, "delete_confirm_budget_seconds", 600.0),
            "retention.delete_confirm_budget_seconds",
            1,
        ),
    )

    res_raw = raw.get("resources", {})
    resources = ResourceSettings(
        buffer_bytes=_int(
            _get(res_raw, "buffer_bytes", 4 * MIB), "resources.buffer_bytes", 64 * 1024
        ),
        upload_queue_max_items=_int(
            _get(res_raw, "upload_queue_max_items", 64), "resources.upload_queue_max_items", 1
        ),
        upload_buffer_min_bytes=_int(
            _get(res_raw, "upload_buffer_min_bytes", 8 * MIB),
            "resources.upload_buffer_min_bytes",
            1024,
        ),
        upload_buffer_max_bytes=_int(
            _get(res_raw, "upload_buffer_max_bytes", 512 * MIB),
            "resources.upload_buffer_max_bytes",
            1024,
        ),
        download_concurrency=_int(
            _get(res_raw, "download_concurrency", 2), "resources.download_concurrency", 1
        ),
        task_memory_limit_bytes=_int(
            _get(res_raw, "task_memory_limit_bytes", 512 * MIB),
            "resources.task_memory_limit_bytes",
            8 * MIB,
        ),
        split_enabled=_bool(
            _get(res_raw, "split_enabled", False), "resources.split_enabled"
        ),
        pack_small_files_enabled=_bool(
            _get(res_raw, "pack_small_files_enabled", False),
            "resources.pack_small_files_enabled",
        ),
        logical_block_max_bytes=_int(
            _get(res_raw, "logical_block_max_bytes", 256 * MIB),
            "resources.logical_block_max_bytes",
            MIB,
        ),
        block_size_jitter_ratio=_ratio(
            _get(res_raw, "block_size_jitter_ratio", 0.2),
            "resources.block_size_jitter_ratio",
        ),
        small_file_max_bytes=_int(
            _get(res_raw, "small_file_max_bytes", 1 * MIB),
            "resources.small_file_max_bytes",
            1,
        ),
        hash_interval_days=_int(
            _get(res_raw, "hash_interval_days", 30), "resources.hash_interval_days", 0
        ),
        db_integrity_interval_days=_int(
            _get(res_raw, "db_integrity_interval_days", 7),
            "resources.db_integrity_interval_days",
            0,
        ),
    )

    log_raw = raw.get("logging", {})
    logging_settings = LoggingSettings(
        level=str(_get(log_raw, "level", "INFO")).upper(),
        json=_bool(_get(log_raw, "json", False), "logging.json"),
        file_name=str(_get(log_raw, "file_name", "nasbackup.log")),
        audit_file_name=str(_get(log_raw, "audit_file_name", "audit.jsonl")),
        max_bytes=_int(_get(log_raw, "max_bytes", 10 * MIB), "logging.max_bytes", 1024),
        backups=_int(_get(log_raw, "backups", 5), "logging.backups", 1),
    )
    if logging_settings.level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ConfigError("logging.level is invalid")

    alert_raw = raw.get("alerts", {})
    smtp_security = str(_get(alert_raw, "smtp_security", "starttls")).lower()
    if smtp_security not in {"starttls", "ssl", "none"}:
        raise ConfigError("alerts.smtp_security must be starttls, ssl or none")
    alerts = AlertSettings(
        webhook_url=str(_get(alert_raw, "webhook_url", "")),
        timeout_seconds=_float(
            _get(alert_raw, "timeout_seconds", 10.0), "alerts.timeout_seconds", 0.1
        ),
        smtp_enabled=_bool(
            _get(alert_raw, "smtp_enabled", False), "alerts.smtp_enabled"
        ),
        smtp_host=str(_get(alert_raw, "smtp_host", "")),
        smtp_port=_int(_get(alert_raw, "smtp_port", 587), "alerts.smtp_port", 1),
        smtp_security=smtp_security,
        smtp_username=str(_get(alert_raw, "smtp_username", "")),
        smtp_password=str(_get(alert_raw, "smtp_password", "")),
        smtp_from=str(_get(alert_raw, "smtp_from", "")),
        smtp_to=str(_get(alert_raw, "smtp_to", "")),
        smtp_timeout_seconds=_float(
            _get(alert_raw, "smtp_timeout_seconds", 15.0),
            "alerts.smtp_timeout_seconds",
            0.5,
        ),
        smtp_subject_prefix=str(_get(alert_raw, "smtp_subject_prefix", "[NASB]")),
    )

    return Settings(
        base_dir=base,
        paths=paths,
        web=web,
        cloud115=cloud115,
        zfs=zfs,
        retention=retention,
        resources=resources,
        logging=logging_settings,
        alerts=alerts,
        source_path=source if source.exists() else None,
    )


def ensure_runtime_directories(settings: Settings) -> None:
    settings.paths.ensure()

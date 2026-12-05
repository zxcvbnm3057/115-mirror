"""Local alert log and optional external webhook delivery."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import smtplib
import ssl
import threading
from email.message import EmailMessage
from email.utils import formataddr, parseaddr
from pathlib import Path
from typing import Any

import httpx

from app.config import AlertSettings
from app.utils.atomic import fsync_directory, locked
from app.utils.redact import redact
from app.utils.time import utc_now_ns

logger = logging.getLogger(__name__)


class AlertService:
    def __init__(
        self,
        path: str | Path,
        *,
        webhook_url: str = "",
        timeout_seconds: float = 10.0,
        settings: AlertSettings | None = None,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.webhook_url = webhook_url.strip()
        self.timeout_seconds = max(0.5, float(timeout_seconds))
        self.smtp = settings or AlertSettings()
        self._lock = threading.RLock()

    def update_webhook(self, url: str) -> None:
        self.webhook_url = (url or "").strip()

    def update_settings(self, settings: AlertSettings) -> None:
        self.webhook_url = (settings.webhook_url or "").strip()
        self.timeout_seconds = max(0.5, float(settings.timeout_seconds))
        self.smtp = settings

    def emit(
        self,
        event: str,
        *,
        severity: str = "WARNING",
        repo_id: str = "",
        message: str = "",
        details: dict[str, Any] | None = None,
        sync: bool = False,
    ) -> None:
        entry = {
            "ts_ns": utc_now_ns(),
            "event": str(event)[:80],
            "severity": str(severity)[:20],
            "repo_id": str(repo_id)[:80],
            "message": str(message)[:2000],
            "details": redact(details or {}),
        }
        self._append(entry)
        webhook = self.webhook_url
        if webhook:
            if sync:
                self._post(webhook, entry)
            else:
                threading.Thread(
                    target=self._post,
                    args=(webhook, entry),
                    name="nasb-alert-webhook",
                    daemon=True,
                ).start()
        if self.smtp.smtp_enabled and self.smtp.smtp_host and self.smtp.smtp_to:
            if sync:
                self._send_smtp(entry)
            else:
                threading.Thread(
                    target=self._send_smtp,
                    args=(entry,),
                    name="nasb-alert-smtp",
                    daemon=True,
                ).start()

    def _append(self, entry: dict[str, Any]) -> None:
        line = (json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n").encode(
            "utf-8"
        )
        with self._lock, locked(self.path.with_name(self.path.name + ".lock"), timeout=10):
            created = not self.path.exists()
            fd = os.open(
                self.path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600
            )
            try:
                os.write(fd, line)
                os.fsync(fd)
            finally:
                os.close(fd)
            if created:
                fsync_directory(self.path.parent)

    def send_test(self) -> bool:
        entry = {
            "ts_ns": utc_now_ns(),
            "event": "SMTP_TEST",
            "severity": "INFO",
            "repo_id": "",
            "message": "SMTP gateway test notification",
            "details": {},
        }
        return self._send_smtp(entry)

    def _send_smtp(self, entry: dict[str, Any]) -> bool:
        settings = self.smtp
        if not (settings.smtp_enabled and settings.smtp_host and settings.smtp_to):
            return False
        recipient_values = [
            item.strip()
            for item in settings.smtp_to.replace(";", ",").split(",")
            if item.strip()
        ]
        recipients: list[str] = []
        recipient_headers: list[str] = []
        for item in recipient_values:
            name, address = parseaddr(item)
            if address:
                recipients.append(address)
                recipient_headers.append(formataddr((name, address)) if name else address)
        if not recipients:
            return False
        from_name, from_address = parseaddr(
            settings.smtp_from.strip() or settings.smtp_username.strip()
        )
        if not from_address:
            from_address = "nasbackup@localhost"
        sender = formataddr((from_name, from_address)) if from_name else from_address
        subject = (
            f"{settings.smtp_subject_prefix} {entry.get('severity', 'INFO')} "
            f"{entry.get('event', 'ALERT')} {entry.get('repo_id', '')}"
        ).strip()
        body = (
            f"event: {entry.get('event', '')}\n"
            f"severity: {entry.get('severity', '')}\n"
            f"repo_id: {entry.get('repo_id', '')}\n"
            f"time_ns: {entry.get('ts_ns', '')}\n"
            f"message: {entry.get('message', '')}\n\n"
            + json.dumps(entry.get("details", {}), ensure_ascii=False, indent=2)
            + "\n"
        )
        message = EmailMessage()
        message["Subject"] = subject[:300]
        message["From"] = sender
        message["To"] = ", ".join(recipient_headers)
        message.set_content(body)
        context = ssl.create_default_context()
        try:
            if settings.smtp_security == "ssl":
                server = smtplib.SMTP_SSL(
                    settings.smtp_host,
                    int(settings.smtp_port),
                    timeout=float(settings.smtp_timeout_seconds),
                    context=context,
                )
            else:
                server = smtplib.SMTP(
                    settings.smtp_host,
                    int(settings.smtp_port),
                    timeout=float(settings.smtp_timeout_seconds),
                )
            try:
                if settings.smtp_security == "starttls":
                    server.ehlo()
                    server.starttls(context=context)
                    server.ehlo()
                if settings.smtp_username:
                    server.login(settings.smtp_username, settings.smtp_password)
                server.send_message(
                    message, from_addr=from_address, to_addrs=recipients
                )
            finally:
                with contextlib.suppress(Exception):
                    server.quit()
            return True
        except Exception as exc:  # noqa: BLE001 - alerting is best effort
            logger.warning("SMTP alert delivery failed: %s", type(exc).__name__)
            return False

    def _post(self, url: str, entry: dict[str, Any]) -> None:
        try:
            response = httpx.post(
                url, json=entry, timeout=self.timeout_seconds, follow_redirects=False
            )
            if response.status_code >= 400:
                logger.warning(
                    "alert webhook returned HTTP %s", response.status_code
                )
        except Exception as exc:  # noqa: BLE001 - alerting is best effort
            logger.warning("alert webhook delivery failed: %s", type(exc).__name__)

    def tail(self, limit: int = 100) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self.path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            position = max(0, size - 128 * 1024)
            handle.seek(position)
            raw = handle.read()
        if position > 0:
            newline = raw.find(b"\n")
            raw = raw[newline + 1 :] if newline >= 0 else b""
        entries: list[dict[str, Any]] = []
        for line in raw.splitlines()[-max(1, min(limit, 1000)) :]:
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                entries.append(value)
        return entries

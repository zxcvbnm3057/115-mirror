"""Local alert log and optional external webhook delivery."""

from __future__ import annotations

import contextlib
import json
import logging
import math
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

SEVERITY_ORDER = ("CRITICAL", "ERROR", "WARNING", "INFO")
ATTENTION_SEVERITIES = frozenset({"CRITICAL", "ERROR", "WARNING"})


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
            logger.warning(
                "SMTP alert delivery failed: %s: %s", type(exc).__name__, exc
            )
            return False

    def _post(self, url: str, entry: dict[str, Any]) -> None:
        try:
            response = httpx.post(
                url, json=entry, timeout=self.timeout_seconds, follow_redirects=False
            )
            if response.status_code >= 400:
                logger.warning(
                    "alert webhook returned HTTP %s: %s",
                    response.status_code,
                    response.text[:300],
                )
        except Exception as exc:  # noqa: BLE001 - alerting is best effort
            logger.warning(
                "alert webhook delivery failed: %s: %s", type(exc).__name__, exc
            )

    def _read_recent(
        self, *, max_bytes: int = 4 * 1024 * 1024, max_entries: int = 5000
    ) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self._lock, self.path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            position = max(0, size - max_bytes)
            handle.seek(position)
            raw = handle.read()
        if position > 0:
            newline = raw.find(b"\n")
            raw = raw[newline + 1 :] if newline >= 0 else b""
        entries: list[dict[str, Any]] = []
        for line in raw.splitlines()[-max_entries:]:
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                entries.append(value)
        return entries

    def tail(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._read_recent(max_bytes=128 * 1024, max_entries=max(1, min(limit, 1000)))

    def search(
        self,
        *,
        severity: str = "attention",
        event: str = "",
        repo_id: str = "",
        since_ns: int = 0,
        q: str = "",
        page: int = 1,
        per_page: int = 50,
    ) -> dict[str, Any]:
        """Return grouped, filtered alert groups for the console page."""
        per_page = max(1, min(int(per_page), 200))
        entries = self._read_recent()
        if since_ns:
            entries = [
                item
                for item in entries
                if int(item.get("ts_ns") or 0) >= int(since_ns)
            ]

        summary: dict[str, int] = {key: 0 for key in SEVERITY_ORDER}
        event_counts: dict[str, int] = {}
        repo_counts: dict[str, int] = {}
        for item in entries:
            level = str(item.get("severity") or "INFO").upper()
            if level not in summary:
                level = "INFO"
            summary[level] += 1
            event_name = str(item.get("event") or "-")
            event_counts[event_name] = event_counts.get(event_name, 0) + 1
            repo = str(item.get("repo_id") or "")
            if repo:
                repo_counts[repo] = repo_counts.get(repo, 0) + 1
        summary["attention"] = sum(summary[key] for key in ATTENTION_SEVERITIES)
        summary["total"] = len(entries)

        event_filter = (event or "").strip()
        repo_filter = (repo_id or "").strip()
        query = (q or "").strip().casefold()
        severity_filter = (severity or "attention").strip().upper()

        filtered: list[dict[str, Any]] = []
        for item in entries:
            level = str(item.get("severity") or "INFO").upper()
            if level not in summary:
                level = "INFO"
            if severity_filter not in {"", "ALL"}:
                if severity_filter == "ATTENTION" and level not in ATTENTION_SEVERITIES:
                    continue
                if severity_filter not in {"ATTENTION"} and level != severity_filter:
                    continue
            if event_filter and str(item.get("event") or "") != event_filter:
                continue
            if repo_filter and str(item.get("repo_id") or "") != repo_filter:
                continue
            if query:
                haystack = " ".join(
                    [
                        str(item.get("event") or ""),
                        str(item.get("message") or ""),
                        str(item.get("repo_id") or ""),
                        json.dumps(item.get("details") or {}, ensure_ascii=False),
                    ]
                ).casefold()
                if query not in haystack:
                    continue
            filtered.append(item)

        groups: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        for item in filtered:
            level = str(item.get("severity") or "INFO").upper()
            if level not in summary:
                level = "INFO"
            key = (
                str(item.get("event") or "-"),
                str(item.get("repo_id") or ""),
                level,
                str(item.get("message") or ""),
            )
            ts_ns = int(item.get("ts_ns") or 0)
            group = groups.get(key)
            if group is None:
                group = {
                    "event": key[0],
                    "repo_id": key[1],
                    "severity": key[2],
                    "message": key[3],
                    "count": 0,
                    "first_ts_ns": ts_ns,
                    "last_ts_ns": ts_ns,
                    "details": item.get("details") or {},
                }
                groups[key] = group
            group["count"] += 1
            group["first_ts_ns"] = min(group["first_ts_ns"], ts_ns)
            if ts_ns >= group["last_ts_ns"]:
                group["last_ts_ns"] = ts_ns
                group["details"] = item.get("details") or {}

        ordered = sorted(
            groups.values(),
            key=lambda item: (item["last_ts_ns"], item["first_ts_ns"]),
            reverse=True,
        )
        total_groups = len(ordered)
        pages = max(1, math.ceil(total_groups / per_page))
        page = max(1, min(int(page), pages))
        start = (page - 1) * per_page
        return {
            "items": ordered[start : start + per_page],
            "summary": summary,
            "event_options": sorted(
                event_counts.items(), key=lambda item: (-item[1], item[0])
            ),
            "repo_options": sorted(
                repo_counts.items(), key=lambda item: (-item[1], item[0])
            ),
            "total_groups": total_groups,
            "total_entries": len(filtered),
            "page": page,
            "pages": pages,
            "per_page": per_page,
        }

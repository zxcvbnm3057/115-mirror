"""Append-only audit log for sensitive management operations.

The audit log is a separate JSON-lines file (not the application log) and each
entry is fsynced.  Secrets are redacted before writing.
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any

from app.utils.atomic import fsync_directory, locked
from app.utils.redact import redact
from app.utils.time import utc_now_ns


class AuditLog:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()

    def record(
        self,
        action: str,
        *,
        actor: str = "admin",
        target: str = "",
        result: str = "ok",
        details: dict[str, Any] | None = None,
        client_ip: str = "",
    ) -> None:
        entry = {
            "ts_ns": utc_now_ns(),
            "action": str(action)[:120],
            "actor": str(actor)[:120],
            "target": str(target)[:500],
            "result": str(result)[:40],
            "client_ip": str(client_ip)[:200],
            "details": redact(details or {}),
        }
        line = (json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n").encode(
            "utf-8"
        )
        with self._lock:
            lock_path = self.path.with_name(self.path.name + ".lock")
            with locked(lock_path, timeout=10):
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

    def tail(self, limit: int = 200) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 5000))
        if not self.path.exists():
            return []
        entries: list[dict[str, Any]] = []
        # The audit log is small in this build.  Read the final bounded window
        # and parse complete lines only.
        with self.path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            position = max(0, size - 256 * 1024)
            handle.seek(position)
            raw = handle.read()
        if position > 0:
            newline = raw.find(b"\n")
            raw = raw[newline + 1 :] if newline >= 0 else b""
        for line in raw.splitlines()[-limit:]:
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                entries.append(value)
        return entries

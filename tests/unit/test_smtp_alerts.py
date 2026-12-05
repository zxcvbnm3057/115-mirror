from __future__ import annotations

import smtplib

from app.config import load_settings
from app.web.alerts import AlertService
from app.web.runtime import RuntimeStore


class _FakeSMTP:
    sent: list[tuple] = []

    def __init__(self, host, port, timeout=None, context=None):
        self.host = host
        self.port = port

    def ehlo(self):
        return None

    def starttls(self, context=None):
        return None

    def login(self, username, password):
        return None

    def send_message(self, message, from_addr=None, to_addrs=None):
        self.__class__.sent.append((message, from_addr, to_addrs))

    def quit(self):
        return None


def test_smtp_message_and_runtime_sealing(tmp_path, monkeypatch):
    monkeypatch.setattr(smtplib, "SMTP", _FakeSMTP)
    store = RuntimeStore(tmp_path / "runtime.json")
    store.save_smtp(
        smtp_enabled=True,
        smtp_host="smtp.example.lan",
        smtp_port=2525,
        smtp_security="none",
        smtp_username="user",
        smtp_password="smtp-secret",
        smtp_from="nasb@example.lan",
        smtp_to="ops@example.lan",
        smtp_timeout_seconds=5,
        smtp_subject_prefix="[T]",
    )
    raw = (tmp_path / "runtime.json").read_text()
    assert "smtp-secret" not in raw
    effective = store.apply(load_settings())
    assert effective.alerts.smtp_password == "smtp-secret"
    assert effective.alerts.smtp_host == "smtp.example.lan"
    assert store.masked()["alerts"]["smtp_password_configured"] is True
    service = AlertService(tmp_path / "alerts.jsonl", settings=effective.alerts)
    service._send_smtp(
        {
            "ts_ns": 1,
            "event": "BACKUP_COMPLETED",
            "severity": "INFO",
            "repo_id": "repo1",
            "message": "ok",
            "details": {"files": 1},
        }
    )
    assert _FakeSMTP.sent
    message, sender, recipients = _FakeSMTP.sent[-1]
    assert sender == "nasb@example.lan"
    assert recipients == ["ops@example.lan"]
    assert "BACKUP_COMPLETED" in message["Subject"]
    assert "files" in message.get_content()

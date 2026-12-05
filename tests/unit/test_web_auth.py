
import pytest

from app.config import load_settings
from app.errors import ConflictError, ValidationError
from app.web.audit import AuditLog
from app.web.auth import AuthStore, hash_password, verify_password
from app.web.registry import RepositoryRegistry
from app.web.runtime import RuntimeStore


def store(tmp_path, **kwargs):
    return AuthStore(tmp_path / "auth.db", session_ttl_seconds=60, max_login_attempts=3, lockout_seconds=30, **kwargs)


def test_password_hash_and_verify():
    encoded = hash_password("correct horse battery")
    assert encoded.startswith("pbkdf2_sha256$")
    assert verify_password("correct horse battery", encoded)
    assert not verify_password("wrong password", encoded)
    assert hash_password("same password", salt=b"x" * 16) == hash_password("same password", salt=b"x" * 16)


def test_single_admin_and_password_change(tmp_path):
    s = store(tmp_path)
    assert not s.has_admin()
    s.create_admin("admin", "password123")
    assert s.has_admin() and s.admin_username() == "admin"
    with pytest.raises(ConflictError):
        s.create_admin("other", "password123")
    s.change_password("admin", "password123", "newpassword123")
    assert s.login("admin", "newpassword123", client_ip="1.2.3.4").ok
    with pytest.raises(ValidationError):
        s.change_password("admin", "bad", "anotherpassword")


def test_login_lockout_and_sessions(tmp_path):
    s = store(tmp_path)
    s.create_admin("admin", "password123")
    for _ in range(3):
        result = s.login("admin", "nope", client_ip="9.9.9.9")
        assert not result.ok
    assert result.locked_until is not None
    locked = s.login("admin", "password123", client_ip="9.9.9.9")
    assert not locked.ok and locked.reason == "locked"
    ok = s.login("admin", "password123", client_ip="10.0.0.1")
    assert ok.ok and ok.session
    session = s.get_session(ok.session.token)
    assert session and session.username == "admin"
    assert s.active_session_count() == 1
    s.delete_session(ok.session.token)
    assert s.get_session(ok.session.token) is None


def test_session_expiry(tmp_path):
    now = [1000.0]
    s = AuthStore(tmp_path / "auth.db", session_ttl_seconds=60, clock=lambda: now[0])
    s.create_admin("admin", "password123")
    session = s.create_session("admin")
    now[0] += 61
    assert s.get_session(session.token) is None


def test_audit_log(tmp_path):
    log = AuditLog(tmp_path / "audit.jsonl")
    log.record("retention.lower", target="repo1", details={"access_token": "secret", "max": 3}, client_ip="1.2.3.4")
    entries = log.tail()
    assert len(entries) == 1
    assert entries[0]["details"]["access_token"] == "***"
    assert entries[0]["details"]["max"] == 3
    assert oct((tmp_path / "audit.jsonl").stat().st_mode & 0o777) == "0o600"


def test_repository_registry(tmp_path):
    reg = RepositoryRegistry(tmp_path / "repos.json")
    record = reg.create(
        name="main", dataset="tank/data", source_subdir="sub",
        source_dataset_guid="123", remote_root_id="0", remote_root_name="/backup",
        db_path=str(tmp_path / "index.db"), schedule_cron="0 3 * * *",
    )
    assert reg.get(record.repo_id).dataset == "tank/data"
    with pytest.raises(ConflictError):
        reg.create(
            name="dup", dataset="tank/data", source_subdir="", source_dataset_guid="1",
            remote_root_id="0", remote_root_name="/backup", db_path=str(tmp_path / "x.db"),
        )
    with pytest.raises(ValidationError):
        reg.update(record.repo_id, dataset="tank/other")
    updated = reg.update(record.repo_id, max_remote_snapshots=3, status="DISABLED")
    assert updated.max_remote_snapshots == 3 and updated.status == "DISABLED"
    reg.retire(record.repo_id)
    assert reg.get(record.repo_id).status == "RETIRED"


def test_runtime_store(tmp_path):
    base = load_settings()
    runtime = RuntimeStore(tmp_path / "runtime.json")
    runtime.save_115(app_id="app", app_secret="secret", redirect_uri="http://localhost/cb")
    runtime.save_retention(max_remote_snapshots=5, rollback_window_seconds=10, gc_isolation_seconds=2)
    runtime.save_alerts(webhook_url="https://example.invalid/hook")
    merged = runtime.apply(base)
    assert merged.cloud115.app_id == "app"
    assert merged.cloud115.app_secret == "secret"
    assert merged.retention.max_remote_snapshots == 5
    assert merged.alerts.webhook_url.startswith("https://")
    masked = runtime.masked()
    assert "app_secret" not in masked["115"]
    assert masked["115"]["app_secret_configured"] is True

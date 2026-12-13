from __future__ import annotations

import io
import re
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.config import load_settings
from app.database.ledger import TaskRecord
from app.database.schema import TaskStatus
from app.errors import RateLimitedError
from app.web.app import create_app
from app.web.registry import RepositoryRegistry
from tests.support import FakeContentReader, InMemoryObjectStorage, seed_repo


def settings_for(tmp_path, *, zfs=False):
    base = load_settings()
    paths = replace(
        base.paths,
        data_dir=tmp_path / "data",
        database_dir=tmp_path / "data" / "db",
        log_dir=tmp_path / "data" / "logs",
        temp_dir=tmp_path / "data" / "tmp",
        state_dir=tmp_path / "data" / "state",
        secret_dir=tmp_path / "data" / "secrets",
    )
    zfs_settings = replace(base.zfs, mock=True, dataset="tank/web") if zfs else base.zfs
    cloud = replace(
        base.cloud115,
        api_base="http://127.0.0.1:1",
        passport_base="http://127.0.0.1:1",
        token_file=paths.secret_dir / "test-115-tokens.json",
    )
    return replace(base, paths=paths, zfs=zfs_settings, cloud115=cloud)


def extract_csrf(text: str) -> str:
    match = re.search(r'name="csrf_token" value="([^"]+)"', text)
    assert match, "csrf token missing"
    return match.group(1)


def test_pages_remain_responsive_during_blocked_quota_refresh(tmp_path, monkeypatch):
    from app.web.services import AppContext

    started = threading.Event()
    release = threading.Event()
    called = []

    def blocked_quota(ctx):
        called.append(threading.current_thread().name)
        started.set()
        assert release.wait(10)
        raise RateLimitedError("simulated provider cooldown")

    monkeypatch.setattr(AppContext, "_fetch_quota", blocked_quota)
    app = create_app(settings=settings_for(tmp_path), storage_override=InMemoryObjectStorage())
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=1) as pool:
        try:
            assert started.wait(3)
            setup_admin(client)

            def read_pages():
                for path in ("/", "/storage", "/tasks", "/api/running", "/healthz", "/api/cloud-status"):
                    assert client.get(path).status_code == 200, path

            pool.submit(read_pages).result(timeout=3)
            assert called == ["nasb-quota"]
        finally:
            release.set()


def test_quota_cache_keeps_last_good_value_without_polling_on_read():
    from app.web.quota import QuotaMonitor

    value = SimpleNamespace(total_bytes=10, used_bytes=2, remain_bytes=8)
    attempts = iter((value, RateLimitedError("blocked")))

    def fetch():
        result = next(attempts)
        if isinstance(result, Exception):
            raise result
        return result

    monitor = QuotaMonitor(fetch)
    assert monitor.snapshot().state == "pending"
    monitor.refresh_once()
    first = monitor.snapshot()
    assert first.value is value and first.state == "ready"
    monitor.refresh_once()
    for _ in range(3):
        state = monitor.snapshot()
        assert state.state == "rate_limited"
        assert state.value is value and state.updated_at == first.updated_at
    monitor.invalidate()
    assert monitor.snapshot().value is None


def setup_admin(client: TestClient, username="admin", password="password123"):
    page = client.get("/setup")
    assert page.status_code == 200
    csrf = extract_csrf(page.text)
    response = client.post(
        "/setup",
        data={
            "username": username,
            "password": password,
            "confirm": password,
            "csrf_token": csrf,
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    return password


@pytest.fixture()
def web(tmp_path):
    storage = InMemoryObjectStorage()
    root_id = storage.add_folder("remote-root")
    registry = RepositoryRegistry(tmp_path / "data" / "state" / "repositories.json")
    reader = FakeContentReader()
    settings = settings_for(tmp_path)
    restore_root = tmp_path / "trusted-restore"
    restore_root.mkdir()
    settings = replace(settings, web=replace(settings.web, restore_root=restore_root))
    app = create_app(settings=settings, storage_override=storage, content_reader=reader)
    with TestClient(app) as client:
        password = setup_admin(client)
        yield {
            "client": client,
            "app": app,
            "storage": storage,
            "registry": registry,
            "root_id": root_id,
            "reader": reader,
            "settings": settings,
            "password": password,
            "tmp": tmp_path,
        }


def test_setup_login_and_guard(web):
    client = web["client"]
    assert client.get("/").status_code == 200
    # Setup is no longer reachable and redirects to the dashboard.
    response = client.get("/setup", follow_redirects=False)
    assert response.status_code == 303
    # Logout requires CSRF.
    response = client.post("/logout", follow_redirects=False, data={})
    assert response.status_code == 303
    assert client.get("/", follow_redirects=False).status_code == 200
    # Proper logout ends the session.
    page = client.get("/settings")
    csrf = extract_csrf(page.text)
    response = client.post(
        "/logout", data={"csrf_token": csrf}, follow_redirects=False
    )
    assert response.status_code == 303
    response = client.get("/", follow_redirects=False)
    assert response.status_code == 303 and "/login" in response.headers["location"]
    # API is JSON 401 rather than an HTML redirect.
    response = client.get("/api/running", follow_redirects=False)
    assert response.status_code == 401
    # Login fails with a wrong password and succeeds with the right one.
    login_page = client.get("/login")
    csrf = extract_csrf(login_page.text)
    bad = client.post(
        "/login",
        data={
            "username": "admin",
            "password": "nope",
            "csrf_token": csrf,
            "next": "/",
        },
    )
    assert "invalid username or password" in bad.text
    token = csrf
    good = client.post(
        "/login",
        data={
            "username": "admin",
            "password": web["password"],
            "csrf_token": token,
            "next": "/tasks",
        },
        follow_redirects=False,
    )
    assert good.status_code == 303 and good.headers["location"] == "/tasks"


def test_repo_pages_browse_compare_restore(web):
    record, db, index, ledger, layout = seed_repo(
        web["tmp"], web["storage"], web["registry"], repo_id="repo1", task_id="task1"
    )
    client = web["client"]
    for path in ("/", "/tasks", f"/tasks/{record.repo_id}", "/snapshots?repo=repo1", "/alerts"):
        response = client.get(path)
        assert response.status_code == 200, (path, response.status_code)
    browse = client.get("/snapshots/repo1/browse?snapshot_id=s1")
    assert browse.status_code == 200 and "data-snapshot-tree" in browse.text
    tree = client.get("/api/snapshots/repo1/tree?snapshot_id=s1&path=/")
    assert tree.status_code == 200
    assert {item["name"] for item in tree.json()["items"]} == {"a.txt", "dir", "link"}
    compare = client.get("/snapshots/repo1/compare?left=s1&right=s2")
    assert compare.status_code == 200
    assert "CONTENT_CHANGED" in compare.text or "CONTENT_CHANGED" in compare.text
    restore = client.get("/restore?repo=repo1&snapshot=s1&path=/a.txt")
    assert restore.status_code == 200 and "a.txt" in restore.text
    download = client.get("/restore/download?repo=repo1&snapshot=s1&path=/a.txt")
    assert download.status_code == 200
    assert download.content.startswith(b"plaintext:")
    assert web["reader"].calls
    # Snapshot retention can be updated even before remote publication.
    page = client.get("/snapshots?repo=repo1")
    csrf = extract_csrf(page.text)
    response = client.post(
        "/snapshots/repo1/retention",
        data={"max_remote_snapshots": "1", "confirm": "yes", "csrf_token": csrf},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert web["registry"].get("repo1").max_remote_snapshots == 1


def test_web_restore_validates_target_and_blocks_without_dataset_key(web):
    seed_repo(web["tmp"], web["storage"], web["registry"], repo_id="repo1")
    client = web["client"]
    root = web["settings"].web.restore_root
    page = client.get("/restore?repo=repo1&snapshot=s1")
    assert str(root) in page.text
    form = {
        "repo": "repo1", "snapshot": "s1", "path": "/a.txt",
        "confirm": "yes", "csrf_token": extract_csrf(page.text),
    }
    outside = web["tmp"] / "not-a-restore-target"
    for target in (root, outside, root / ".." / outside.name):
        response = client.post(
            "/restore/run", data={**form, "target": str(target)}, follow_redirects=False,
        )
        assert response.status_code == 303
        assert "err=" in response.headers["location"]
    assert not outside.exists()
    assert not any(job["kind"] == "restore" for job in client.get("/api/running").json()["jobs"])

    target = root / "test-restore"
    response = client.post(
        "/restore/run", data={**form, "target": str(target)}, follow_redirects=False,
    )
    assert response.status_code == 303
    assert "scheduled" in response.headers["location"]
    # The seeded fixture advertises nonempty data but the Web runtime has no decryption key.
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        jobs = client.get("/api/running").json()["jobs"]
        job = next(job for job in jobs if job["kind"] == "restore")
        if job["status"] != "RUNNING":
            break
        time.sleep(0.01)
    assert job["status"] == "BLOCKED"
    assert "no key is configured for this dataset" in job["error"]
    assert not target.exists()


def test_csrf_rejection_and_settings_audit(web):
    client = web["client"]
    # Missing CSRF must not change settings.
    response = client.post(
        "/settings/alerts",
        data={"webhook_url": "https://example.invalid/hook"},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert "err=" in response.headers["location"]
    settings_page = client.get("/settings")
    assert settings_page.status_code == 200
    csrf = extract_csrf(settings_page.text)
    response = client.post(
        "/settings/alerts",
        data={"webhook_url": "https://example.invalid/hook", "csrf_token": csrf},
        follow_redirects=False,
    )
    assert response.status_code == 303
    audit_path = web["settings"].paths.log_dir / "audit.jsonl"
    text = audit_path.read_text()
    assert "settings.alerts" in text
    # Password change logs out all sessions.
    response = client.post(
        "/settings/password",
        data={
            "current_password": web["password"],
            "new_password": "newpassword456",
            "confirm_password": "newpassword456",
            "csrf_token": csrf,
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert client.get("/", follow_redirects=False).status_code == 303


def test_create_task_with_mock_zfs(tmp_path):
    storage = InMemoryObjectStorage()
    root_id = storage.add_folder("task-root")
    settings = settings_for(tmp_path, zfs=True)
    app = create_app(settings=settings, storage_override=storage)
    key = "ab" * 32
    with TestClient(app) as client:
        setup_admin(client)
        page = client.get("/tasks/new")
        assert page.status_code == 200
        assert '<select name="dataset"' in page.text
        assert "tank/web" in page.text
        assert "subdir-breadcrumb" in page.text
        assert "logical_block_max_unit" in page.text
        csrf = extract_csrf(page.text)
        response = client.post(
            "/tasks/new",
            data={
                "name": "web task",
                "dataset": "tank/web",
                "source_subdir": "photos",
                "remote_root_id": root_id,
                "schedule_cron": "0 3 * * *",
                "schedule_utc_offset_minutes": "480",
                "max_remote_snapshots": "3",
                "full_hash_interval_days": "14",
                "concurrency": "2",
                "logical_block_max_bytes": "128",
                "logical_block_max_unit": "MiB",
                "split_jitter_ratio": "0.15",
                "small_file_max_bytes": "512",
                "small_file_max_unit": "KiB",
                "pack_jitter_ratio": "0.25",
                "dataset_key": key,
                "dataset_key_confirm": "yes",
                "csrf_token": csrf,
            },
            follow_redirects=False,
        )
        assert response.status_code == 303, response.text
        location = response.headers["location"]
        assert location.startswith("/tasks/")
        repo_id = location.split("?")[0].rsplit("/", 1)[1]
        record = app.state.registry.get(repo_id)
        assert record.dataset == "tank/web"
        assert record.source_dataset_guid
        assert record.max_remote_snapshots == 3
        assert record.schedule_utc_offset_minutes == 480
        assert record.full_hash_interval_days == 14
        runtime = app.state.context.runtime
        assert runtime.dataset_key("tank/web") == bytes.fromhex(key)
        handle = app.state.context.open_repo(repo_id)
        assert handle.ledger.get_config("logical_block_max_bytes") == 128 * 1024 * 1024
        assert handle.ledger.get_config("small_file_max_bytes") == 512 * 1024
        assert handle.ledger.get_config("split_jitter_ratio") == 0.15
        assert handle.ledger.get_config("pack_jitter_ratio") == 0.25
        detail = client.get(location)
        assert detail.status_code == 200 and "web task" in detail.text
        settings_page = client.get("/settings")
        assert "数据集加密密钥</h2>" not in settings_page.text
        audit = (settings.paths.log_dir / "audit.jsonl").read_text()
        assert "task.create" in audit
        assert key not in audit


def test_task_detail_syncs_split_and_pack_state(tmp_path):
    storage = InMemoryObjectStorage()
    root_id = storage.add_folder("task-root")
    settings = settings_for(tmp_path, zfs=True)
    app = create_app(settings=settings, storage_override=storage)
    key = "ef" * 32
    with TestClient(app) as client:
        setup_admin(client)
        page = client.get("/tasks/new")
        csrf = extract_csrf(page.text)
        created = client.post(
            "/tasks/new",
            data={
                "name": "split task",
                "dataset": "tank/web",
                "remote_root_id": root_id,
                "dataset_key": key,
                "dataset_key_confirm": "yes",
                "split_enabled": "yes",
                "pack_small_files_enabled": "yes",
                "csrf_token": csrf,
            },
            follow_redirects=False,
        )
        assert created.status_code == 303
        location = created.headers["location"]
        detail = client.get(location)
        assert 'name="split_enabled" value="yes" checked' in detail.text
        assert 'name="pack_small_files_enabled" value="yes" checked' in detail.text
        csrf = extract_csrf(detail.text)
        saved = client.post(
            location.split("?")[0] + "/settings",
            data={
                "schedule_cron": "",
                "schedule_utc_offset_minutes": "0",
                "max_remote_snapshots": "",
                "full_hash_interval_days": "30",
                "csrf_token": csrf,
            },
            follow_redirects=False,
        )
        assert saved.status_code == 303
        detail = client.get(location.split("?")[0])
        assert 'name="split_enabled" value="yes" checked' not in detail.text
        assert 'name="pack_small_files_enabled" value="yes" checked' not in detail.text


def test_task_subdir_browser_api(tmp_path):
    storage = InMemoryObjectStorage()
    settings = settings_for(tmp_path, zfs=True)
    app = create_app(settings=settings, storage_override=storage)
    with TestClient(app) as client:
        setup_admin(client)
        page = client.get("/api/zfs/subdirs", params={"dataset": "tank/web", "path": ""})
        assert page.status_code == 200, page.text
        payload = page.json()
        assert payload["dataset"] == "tank/web"
        assert payload["path"] == ""
        assert isinstance(payload["entries"], list)
        bad = client.get("/api/zfs/subdirs", params={"dataset": "tank/web", "path": "../escape"})
        assert bad.status_code >= 400


def test_task_creation_requires_key_for_new_dataset(tmp_path):
    storage = InMemoryObjectStorage()
    root_id = storage.add_folder("task-root")
    settings = settings_for(tmp_path, zfs=True)
    app = create_app(settings=settings, storage_override=storage)
    with TestClient(app) as client:
        setup_admin(client)
        page = client.get("/tasks/new")
        csrf = extract_csrf(page.text)
        response = client.post(
            "/tasks/new",
            data={
                "dataset": "tank/web",
                "remote_root_id": root_id,
                "csrf_token": csrf,
            },
            follow_redirects=False,
        )
        assert response.status_code == 200
        assert "加密密钥" in response.text
        assert app.state.registry.list() == []


def test_deleting_task_removes_saved_dataset_key(tmp_path):
    storage = InMemoryObjectStorage()
    root_id = storage.add_folder("task-root")
    settings = settings_for(tmp_path, zfs=True)
    app = create_app(settings=settings, storage_override=storage)
    key = "cd" * 32
    with TestClient(app) as client:
        setup_admin(client)
        page = client.get("/tasks/new")
        csrf = extract_csrf(page.text)
        created = client.post(
            "/tasks/new",
            data={
                "name": "delete-key task",
                "dataset": "tank/web",
                "remote_root_id": root_id,
                "dataset_key": key,
                "dataset_key_confirm": "yes",
                "csrf_token": csrf,
            },
            follow_redirects=False,
        )
        assert created.status_code == 303
        repo_id = created.headers["location"].split("?")[0].rsplit("/", 1)[1]
        runtime = app.state.context.runtime
        assert runtime.dataset_key("tank/web") == bytes.fromhex(key)
        retired = client.post(
            f"/tasks/{repo_id}/action",
            data={"action": "retire", "confirm": "yes", "csrf_token": csrf},
            follow_redirects=False,
        )
        assert retired.status_code == 303
        detail = client.get(f"/tasks/{repo_id}")
        csrf = extract_csrf(detail.text)
        deleted = client.post(
            f"/tasks/{repo_id}/delete",
            data={"confirm": "yes", "csrf_token": csrf},
            follow_redirects=False,
        )
        assert deleted.status_code == 303
        assert runtime.dataset_key("tank/web") is None
        assert app.state.registry.list() == []


def test_web_backup_trigger_runs_executable_engine(tmp_path):
    import time

    from app.web.runtime import RuntimeStore

    storage = InMemoryObjectStorage()
    root_id = storage.add_folder("backup-target")
    settings = settings_for(tmp_path, zfs=True)
    app = create_app(settings=settings, storage_override=storage)
    RuntimeStore(settings.paths.state_dir / "runtime.json").save_dataset_key("tank/web", "a" * 64)
    with TestClient(app) as client:
        setup_admin(client)
        page = client.get("/tasks/new")
        csrf = extract_csrf(page.text)
        response = client.post(
            "/tasks/new",
            data={
                "name": "executor task",
                "dataset": "tank/web",
                "source_subdir": "",
                "remote_root_id": root_id,
                "schedule_cron": "",
                "schedule_utc_offset_minutes": 0,
                "max_remote_snapshots": "",
                "full_hash_interval_days": 30,
                "concurrency": 1,
                "csrf_token": csrf,
            },
            follow_redirects=False,
        )
        assert response.status_code == 303
        repo_id = response.headers["location"].split("?")[0].rsplit("/", 1)[1]
        detail = client.get(f"/tasks/{repo_id}")
        csrf = extract_csrf(detail.text)
        response = client.post(
            f"/tasks/{repo_id}/action",
            data={"action": "backup", "csrf_token": csrf},
            follow_redirects=False,
        )
        assert response.status_code == 303
        deadline = time.time() + 30
        completed = False
        while time.time() < deadline:
            payload = client.get("/api/running").json()["jobs"]
            matching = [job for job in payload if job["repo_id"] == repo_id]
            if matching and matching[0]["status"] != "RUNNING":
                completed = matching[0]["status"] == "COMPLETED"
                break
            time.sleep(0.2)
        assert completed, matching if "matching" in dir() else payload
        record = app.state.registry.get(repo_id)
        assert record.last_status == "COMPLETED"


def test_runtime_settings_are_editable_in_console(web):
    client = web["client"]
    page = client.get("/settings")
    csrf = extract_csrf(page.text)
    response = client.post(
        "/settings/runtime",
        data={
            "buffer_bytes": 2 * 1024 * 1024,
            "upload_queue_max_items": 32,
            "upload_buffer_min_bytes": 4 * 1024 * 1024,
            "upload_buffer_max_bytes": 64 * 1024 * 1024,
            "download_concurrency": 3,
            "task_memory_limit_bytes": 256 * 1024 * 1024,
            "hash_interval_days": 14,
            "db_integrity_interval_days": 3,
            "log_level": "DEBUG",
            "csrf_token": csrf,
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    settings = web["app"].state.context.effective_settings()
    assert settings.resources.buffer_bytes == 2 * 1024 * 1024
    assert settings.resources.upload_buffer_min_bytes == 4 * 1024 * 1024
    assert settings.resources.upload_buffer_max_bytes == 64 * 1024 * 1024
    assert settings.resources.hash_interval_days == 14
    assert settings.logging.level == "DEBUG"
    response = client.post(
        "/settings/web",
        data={
            "session_cookie": "nasb_session",
            "session_ttl_seconds": 3600,
            "login_max_attempts": 4,
            "login_window_seconds": 600,
            "lockout_seconds": 120,
            "secure_cookies": "",
            "trust_proxy_headers": "",
            "max_request_bytes": 1048576,
            "csrf_token": csrf,
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    settings = web["app"].state.context.effective_settings()
    assert settings.web.session_ttl_seconds == 3600
    assert settings.web.login_max_attempts == 4
    assert settings.web.lockout_seconds == 120
    assert web["app"].state.auth.session_ttl_seconds == 3600
    response = client.post(
        "/settings/115/import",
        data={
            "access_token": "external-access",
            "refresh_token": "external-refresh",
            "csrf_token": csrf,
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    from app.cloud115.token import TokenStore
    imported = TokenStore(settings.cloud115.token_file).load()
    assert imported is not None
    assert imported.access_token == "external-access"
    assert imported.refresh_token == "external-refresh"
    assert imported.expires_at > 0


def test_dataset_key_setup_moved_to_new_task_page(web):
    client = web["client"]
    settings_page = client.get("/settings")
    assert "/settings/dataset-key" not in settings_page.text
    assert "数据集加密密钥</h2>" not in settings_page.text
    page = client.get("/tasks/new")
    assert 'name="dataset_key"' in page.text
    key = "ab" * 32
    assert key not in page.text


def test_monitor_api_bearer_token_and_readonly_payload(tmp_path):
    base = settings_for(tmp_path)
    settings = replace(
        base,
        web=replace(
            base.web,
            monitor_token="test-monitor-token",
            monitor_cors_origin="*",
        ),
    )
    app = create_app(settings=settings, storage_override=InMemoryObjectStorage())
    with TestClient(app) as client:
        assert client.get("/api/monitor").status_code == 401
        assert client.get(
            "/api/monitor", headers={"Authorization": "Bearer wrong"}
        ).status_code == 401
        response = client.get(
            "/api/monitor",
            headers={"Authorization": "Bearer test-monitor-token"},
        )
        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "*"
        payload = response.json()
        assert {"generated_at", "jobs", "tasks", "cloud_115", "alerts"} <= set(payload)
        assert isinstance(payload["jobs"], list)
        assert isinstance(payload["tasks"], list)
        assert "quota" in payload["cloud_115"]
        preflight = client.options(
            "/api/monitor", headers={"Origin": "https://monitor.example"}
        )
        assert preflight.status_code == 204
        assert preflight.headers["access-control-allow-methods"] == "GET, OPTIONS"
        assert client.post(
            "/api/monitor",
            headers={"Authorization": "Bearer test-monitor-token"},
        ).status_code == 405


def test_running_websocket_streams_progress(web):
    client = web["client"]
    with client.websocket_connect("/ws/running") as websocket:
        payload = websocket.receive_json()
    assert "jobs" in payload
    assert "sent_at" in payload


def test_alerts_page_groups_and_defaults_to_attention(web):
    client = web["client"]
    alerts = web["app"].state.context.alerts
    alerts.emit("BACKUP_FAILED", severity="ERROR", repo_id="repo-a", message="disk full")
    alerts.emit("BACKUP_FAILED", severity="ERROR", repo_id="repo-a", message="disk full")
    alerts.emit("SCHEDULE_INVALID", severity="WARNING", repo_id="repo-b", message="bad cron")
    alerts.emit("BACKUP_COMPLETED", severity="INFO", repo_id="repo-a", message="backup completed")

    page = client.get("/alerts")
    assert page.status_code == 200
    assert "disk full" in page.text
    assert "bad cron" in page.text
    assert "backup completed" not in page.text.lower()
    assert "×2" in page.text
    assert "需要关注" in page.text

    all_page = client.get("/alerts", params={"severity": "all", "range": "all"})
    assert all_page.status_code == 200
    assert "backup completed" in all_page.text.lower()


def test_snapshot_tree_downloads_and_key_reveal(web):
    record, db, index, ledger, layout = seed_repo(
        web["tmp"], web["storage"], web["registry"], repo_id="repo1", task_id="task1"
    )
    client = web["client"]
    directory = client.get("/snapshots/repo1/download?snapshot_id=s2&path=/dir")
    assert directory.status_code == 200
    assert directory.headers["content-type"] == "application/zip"
    with zipfile.ZipFile(io.BytesIO(directory.content)) as archive:
        assert "dir/b.txt" in archive.namelist()
        assert archive.read("dir/b.txt") == b"plaintext:/dir/b.txt"
    file_redirect = client.get(
        "/snapshots/repo1/download?snapshot_id=s1&path=/a.txt",
        follow_redirects=False,
    )
    assert file_redirect.status_code == 303
    assert file_redirect.headers["location"].startswith("/restore/download?")

    runtime = web["app"].state.context.runtime
    key = "ab" * 32
    runtime.save_dataset_key("tank/web", key)
    payload = client.get("/api/dataset-key?dataset=tank/web")
    assert payload.status_code == 200
    assert payload.json()["key_hex"] == key
    audit = (web["settings"].paths.log_dir / "audit.jsonl").read_text()
    assert "dataset_key.revealed" in audit


def test_stale_running_task_marked_abandoned_and_resumable(web):
    record, db, index, ledger, layout = seed_repo(
        web["tmp"], web["storage"], web["registry"], repo_id="repo1", task_id="task1"
    )
    candidate = web["tmp"] / "candidate.sqlite"
    candidate.write_bytes(b"checkpoint")
    ledger.create_task(
        TaskRecord(
            task_id="interrupted",
            task_type="BACKUP",
            phase="PACKING",
            status=TaskStatus.RUNNING,
            temporary_index_path=str(candidate),
        )
    )
    client = web["client"]
    listed = client.get("/tasks")
    assert listed.status_code == 200
    assert "已放弃" in listed.text
    assert "可续传" in listed.text
    detail = client.get("/tasks/repo1")
    assert detail.status_code == 200
    assert "继续上次备份" in detail.text
    assert "检查点仍然保留" in detail.text
    assert ledger.get_task("interrupted").status == TaskStatus.ABANDONED

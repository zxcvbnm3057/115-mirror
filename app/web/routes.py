"""HTTP routes for the single-administrator management console."""

from __future__ import annotations

import contextlib
import os
import secrets
import shutil
import stat
import subprocess
import tempfile
import time
import zipfile
from collections.abc import Iterator
from dataclasses import asdict, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Form, Request
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    StreamingResponse,
)
from starlette.background import BackgroundTask

from app import __version__
from app.cloud115.errors import RemoteNotFoundError
from app.database.schema import PublishState, SwitchState
from app.errors import (
    AppError,
    NotFoundError,
    ValidationError,
    describe_error,
)
from app.web.auth import MIN_PASSWORD_LENGTH
from app.web.routes_helpers import (
    SIZE_UNITS,
    check_csrf,
    client_ip,
    display_path_bytes,
    normalize_ui_path,
    parse_int_or_default,
    parse_ratio,
    parse_size_bytes,
    render,
    safe_next,
    size_parts,
)
from app.web.services import AppContext, UnavailableContentReader

router = APIRouter()

# Blocking handlers use FastAPI's worker pool. Only the small liveness/progress
# handlers below run on the event loop.

def context(request: Request) -> AppContext:
    return request.app.state.context


def build_router() -> APIRouter:
    return router


def _local_commit(handle):
    meta = handle.index.meta()
    if not meta.generation:
        return None
    commit = handle.ledger.commit_by_generation(meta.generation)
    if (commit is None or commit.commit_id != meta.commit_id
            or commit.publish_state != PublishState.PUBLISHED
            or commit.index_switch_state != SwitchState.SWITCHED):
        return None
    maximum = handle.ledger.max_remote_snapshots()
    return SimpleNamespace(
        generation=commit.generation,
        commit_id=commit.commit_id,
        catalog_sha1=commit.catalog_sha1 or "",
        recovery_points=handle.index.stats().snapshot_count,
        max_remote_snapshots=maximum,
    )


# ---------------------------------------------------------------------------
# Public: setup, login, health
# ---------------------------------------------------------------------------


@router.get("/healthz")
async def healthz() -> JSONResponse:
    return JSONResponse({"ok": True})


@router.get("/setup", response_class=HTMLResponse)
def setup_page(request: Request):
    auth = request.app.state.auth
    if auth.has_admin():
        return RedirectResponse("/", status_code=303)
    return render(request, "setup.html", error=None)


@router.post("/setup", response_class=HTMLResponse)
def setup_submit(
    request: Request,
    username: str = Form(...),
    password: str = Form(...),
    confirm: str = Form(...),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    auth = request.app.state.auth
    if auth.has_admin():
        return RedirectResponse("/login", status_code=303)
    if password != confirm:
        return render(request, "setup.html", error="passwords do not match")
    if len(password) < MIN_PASSWORD_LENGTH:
        return render(
            request, "setup.html", error=f"password must be at least {MIN_PASSWORD_LENGTH} characters"
        )
    try:
        auth.create_admin(username, password)
    except AppError as exc:
        return render(request, "setup.html", error=describe_error(exc))
    session = auth.create_session(
        username, client_ip=client_ip(request), user_agent=request.headers.get("user-agent", "")
    )
    request.app.state.audit.record(
        "auth.setup", target=username, client_ip=client_ip(request)
    )
    response = RedirectResponse("/", status_code=303)
    _set_session_cookies(request, response, session)
    return response


@router.get("/login", response_class=HTMLResponse)
def login_page(request: Request, next: str = "/"):
    return render(request, "login.html", next_path=safe_next(next), error=None)


@router.post("/login", response_class=HTMLResponse)
def login_submit(
    request: Request,
    username: str = Form(...),
    password: str = Form(...),
    next: str = Form("/"),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    auth = request.app.state.auth
    result = auth.login(
        username,
        password,
        client_ip=client_ip(request),
        user_agent=request.headers.get("user-agent", ""),
    )
    if not result.ok:
        request.app.state.audit.record(
            "auth.login_failed",
            target=username,
            result="failed",
            client_ip=client_ip(request),
            details={"reason": result.reason},
        )
        if result.reason == "locked":
            error = "too many failed attempts; try again later"
        else:
            error = "invalid username or password"
        return render(
            request,
            "login.html",
            next_path=safe_next(next),
            error=error,
        )
    assert result.session is not None
    request.app.state.audit.record(
        "auth.login", target=username, client_ip=client_ip(request)
    )
    response = RedirectResponse(safe_next(next), status_code=303)
    _set_session_cookies(request, response, result.session)
    return response


@router.post("/logout")
def logout(request: Request, csrf_token: str = Form("")):
    check_csrf(request, csrf_token)
    session = request.state.session
    if session is not None:
        request.app.state.auth.delete_session(session.token)
        request.app.state.audit.record(
            "auth.logout", target=session.username, client_ip=client_ip(request)
        )
    response = RedirectResponse("/login", status_code=303)
    _clear_session_cookies(request, response)
    return response


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------


@router.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    ctx = context(request)
    cards = []
    totals = {
        "repos": 0,
        "snapshots": 0,
        "objects": 0,
        "bytes": 0,
        "pending_gc": 0,
        "index_bytes": 0,
    }
    latest = None
    for record in ctx.registry.list():
        totals["repos"] += 1
        card: dict[str, Any] = {
            "record": record,
            "error": "",
            "snapshots": 0,
            "objects": 0,
            "bytes": 0,
            "generation": None,
            "points": [],
        }
        try:
            handle = ctx.open_repo(record.repo_id)
            stats = handle.index.stats()
            card.update(
                snapshots=stats.snapshot_count,
                objects=stats.object_count,
                bytes=stats.object_bytes,
            )
            totals["snapshots"] += stats.snapshot_count
            totals["objects"] += stats.object_count
            totals["bytes"] += stats.object_bytes
            totals["index_bytes"] += _db_size(handle.database.path)
            totals["pending_gc"] += _pending_gc(handle.ledger)
            snapshots = handle.index.list_snapshots()
            if snapshots:
                last = snapshots[-1]
                last_time = last.source_created_at_ns
                if latest is None or last_time > latest[0]:
                    latest = (last_time, record.name, record.last_status)
                card["points"] = snapshots[-3:]
            status = _local_commit(handle)
            if status is not None:
                card["generation"] = status.generation
        except Exception as exc:  # noqa: BLE001
            card["error"] = f"{type(exc).__name__}: {exc}"
        cards.append(card)
    quota_state = ctx.quota.snapshot()
    return render(
        request,
        "dashboard.html",
        cards=cards,
        totals=totals,
        latest=latest,
        quota=quota_state.value,
        quota_state=quota_state,
        active_jobs=ctx.progress.list(active_only=True),
    )


@router.get("/api/running")
async def api_running(request: Request):
    ctx = context(request)
    return JSONResponse({"jobs": [job.to_dict() for job in ctx.progress.list()]})


@router.get("/api/cloud-status")
def api_cloud_status(request: Request):
    ctx = context(request)
    quota = ctx.quota.snapshot()
    cloud = ctx.settings.cloud115
    return JSONResponse({
        "quota": {"state": quota.state, "checked_at": quota.checked_at, "updated_at": quota.updated_at},
        "requests": ctx.cloud_status(),
        "limits": {"account_concurrency": cloud.account_concurrency,
                   "download_concurrency": cloud.download_concurrency,
                   "api_oss_fifo_concurrency": 1},
    })


@router.get("/api/monitor")
def api_monitor(request: Request):
    """Read-only aggregate for external dashboards (Bearer token required)."""
    ctx = context(request)
    now = time.time()
    tasks: list[dict[str, Any]] = []
    for record in ctx.registry.list():
        item: dict[str, Any] = {
            "repo_id": record.repo_id,
            "task_id": record.task_id,
            "name": record.name,
            "dataset": record.dataset,
            "source_subdir": record.source_subdir,
            "status": record.status,
            "last_status": record.last_status,
            "last_error": record.last_error,
            "last_backup_at_ns": record.last_backup_at_ns,
            "remote_root_id": record.remote_root_id,
            "remote_root_name": record.remote_root_name,
            "max_remote_snapshots": record.max_remote_snapshots,
            "source_dataset_guid": record.source_dataset_guid,
            "stats": None,
            "latest_snapshot": None,
            "remote": None,
            "error": "",
        }
        try:
            handle = ctx.open_repo(record.repo_id)
            item["stats"] = asdict(handle.index.stats())
            snapshots = handle.index.list_snapshots()
            if snapshots:
                last = snapshots[-1]
                item["latest_snapshot"] = {
                    "snapshot_id": last.snapshot_id,
                    "commit_order": last.commit_order,
                    "type": last.snapshot_type,
                    "source_created_at_ns": last.source_created_at_ns,
                }
            remote = _local_commit(handle)
            if remote is not None:
                item["remote"] = {
                    "generation": remote.generation,
                    "commit_id": remote.commit_id,
                    "catalog_sha1": remote.catalog_sha1,
                    "recovery_points": remote.recovery_points,
                    "max_remote_snapshots": remote.max_remote_snapshots,
                }
        except Exception as exc:  # noqa: BLE001 - one broken repo must not break the feed
            item["error"] = f"{type(exc).__name__}: {exc}"
        tasks.append(item)

    quota = ctx.quota.snapshot()
    account = None
    if quota.value is not None:
        value = quota.value
        account = {
            "user_id": value.user_id,
            "user_name": value.user_name,
            "total_bytes": value.total_bytes,
            "used_bytes": value.used_bytes,
            "remain_bytes": value.remain_bytes,
            "vip_level": value.vip_level,
            "vip_expire": value.vip_expire,
            "has_tp_rights": value.has_tp_rights,
        }
    cloud = ctx.settings.cloud115
    return JSONResponse({
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "generated_at_epoch": now,
        "version": __version__,
        "jobs": [job.to_dict() for job in ctx.progress.list()],
        "tasks": tasks,
        "cloud_115": {
            "quota": {
                "state": quota.state,
                "checked_at": quota.checked_at,
                "updated_at": quota.updated_at,
                "account": account,
            },
            "requests": ctx.cloud_status(),
            "limits": {
                "account_concurrency": cloud.account_concurrency,
                "download_concurrency": cloud.download_concurrency,
                "api_oss_fifo_concurrency": 1,
            },
        },
        "alerts": ctx.alerts.tail(20),
    })


@router.get("/api/repos/{repo_id}/status")
def api_repo_status(request: Request, repo_id: str):
    ctx = context(request)
    try:
        handle = ctx.open_repo(repo_id)
        stats = handle.index.stats()
        return JSONResponse(
            {
                "repo_id": repo_id,
                "stats": asdict(stats),
                "snapshots": [
                    {
                        "snapshot_id": item.snapshot_id,
                        "commit_order": item.commit_order,
                        "type": item.snapshot_type,
                    }
                    for item in handle.index.list_snapshots()
                ],
            }
        )
    except AppError as exc:
        return JSONResponse(exc.to_dict(), status_code=exc.http_status)


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


def _reconcile_stale_tasks(ctx: AppContext, handle: Any, repo_id: str) -> None:
    """Mark interrupted ledger tasks ABANDONED once no live job owns the repo."""
    if ctx.job_for_repo(repo_id) is not None:
        return
    with contextlib.suppress(Exception):
        handle.ledger.interrupt_running_tasks()


@router.get("/tasks", response_class=HTMLResponse)
def tasks_page(request: Request):
    ctx = context(request)
    rows = []
    for record in ctx.registry.list():
        row: dict[str, Any] = {"record": record, "error": "", "snapshots": 0, "last_task": None, "remote_points": 0}
        try:
            handle = ctx.open_repo(record.repo_id)
            _reconcile_stale_tasks(ctx, handle, record.repo_id)
            row["snapshots"] = handle.index.stats().snapshot_count
            recent = handle.ledger.list_tasks(limit=1)
            row["last_task"] = recent[0] if recent else None
            status = _local_commit(handle)
            row["remote_points"] = status.recovery_points if status else 0
        except Exception as exc:  # noqa: BLE001
            row["error"] = f"{type(exc).__name__}: {exc}"
        rows.append(row)
    return render(request, "tasks.html", rows=rows)


def _task_new_context(ctx: AppContext, request: Request, *, form: dict[str, Any]) -> dict[str, Any]:
    datasets: list[str] = []
    dataset_error = ""
    try:
        datasets = _zfs(request).list_datasets()
        configured = ctx.effective_settings().zfs.dataset
        if configured and configured not in datasets:
            datasets.append(configured)
        requested = str(form.get("dataset") or "").strip()
        if requested and requested not in datasets:
            datasets.append(requested)
        datasets = sorted(dict.fromkeys(datasets))
    except Exception as exc:  # noqa: BLE001
        dataset_error = f"{type(exc).__name__}: {exc}"
    resources = ctx.effective_settings().resources
    block_value, block_unit = size_parts(resources.logical_block_max_bytes)
    small_value, small_unit = size_parts(resources.small_file_max_bytes)
    jitter = resources.block_size_jitter_ratio
    return {
        "datasets": datasets,
        "dataset_error": dataset_error,
        "dataset_keys": sorted(ctx.runtime.configured_datasets()),
        "size_units": list(SIZE_UNITS),
        "default_block_value": block_value,
        "default_block_unit": block_unit,
        "default_small_value": small_value,
        "default_small_unit": small_unit,
        "default_split_jitter": f"{jitter:.2f}",
        "default_pack_jitter": f"{jitter:.2f}",
        "default_hash_days": resources.hash_interval_days,
    }


@router.get("/tasks/new", response_class=HTMLResponse)
def task_new_page(request: Request):
    ctx = context(request)
    zfs_problem = ""
    try:
        env = _zfs(request).check_environment()
        if not env.ok:
            zfs_problem = "; ".join(env.problems)
    except Exception as exc:  # noqa: BLE001
        zfs_problem = f"{type(exc).__name__}: {exc}"
    return render(
        request,
        "task_new.html",
        zfs_problem=zfs_problem,
        defaults=ctx.effective_settings(),
        error=None,
        form={},
        **_task_new_context(ctx, request, form={}),
    )


@router.get("/api/snapshots/{repo_id}/tree")
def snapshot_tree_api(
    request: Request,
    repo_id: str,
    snapshot_id: str = "",
    path: str = "/",
):
    ctx = context(request)
    handle = ctx.open_repo(repo_id)
    snapshots = handle.index.list_snapshots()
    ids = {item.snapshot_id for item in snapshots}
    snapshot_id = snapshot_id or (snapshots[-1].snapshot_id if snapshots else "")
    if snapshot_id not in ids:
        raise NotFoundError(
            f"snapshot not found: repo={repo_id!r}, snapshot_id={snapshot_id!r}"
        )
    prefix = normalize_ui_path(path)
    if not prefix.endswith(b"/"):
        prefix += b"/"
    items: list[dict[str, Any]] = []
    with contextlib.closing(handle.index.view_entries(snapshot_id, prefix=prefix)) as iterator:
        for entry in iterator:
            parent = entry.path.rsplit(b"/", 1)[0] + b"/"
            if parent != prefix:
                continue
            content = (
                handle.index.get_content(entry.version.content_id)
                if entry.version.content_id
                else None
            )
            items.append(
                {
                    "name": display_path_bytes(entry.path.rsplit(b"/", 1)[-1]),
                    "path": display_path_bytes(entry.path),
                    "type": entry.version.entry_type,
                    "size": content.plaintext_size if content is not None else None,
                    "mtime_ns": entry.version.mtime_ns,
                    "link_target": (
                        display_path_bytes(entry.version.link_target)
                        if entry.version.link_target is not None
                        else None
                    ),
                }
            )
    items.sort(key=lambda item: (item["type"] != "DIRECTORY", item["name"].casefold()))
    return JSONResponse({"repo_id": repo_id, "snapshot_id": snapshot_id, "path": path, "items": items})


@router.get("/api/dataset-key")
def api_dataset_key(request: Request, dataset: str = ""):
    ctx = context(request)
    dataset = dataset.strip()
    if not dataset:
        raise ValidationError("dataset is required to read its encryption key")
    key = ctx.runtime.dataset_key(dataset)
    if key is None:
        raise NotFoundError(
            f"no encryption key is configured for dataset {dataset!r}"
        )
    ctx.audit.record(
        "dataset_key.revealed", target=dataset, client_ip=client_ip(request)
    )
    return JSONResponse({"dataset": dataset, "key_hex": key.hex()})


@router.get("/api/zfs/subdirs")
def zfs_subdirs(request: Request, dataset: str = "", path: str = ""):
    dataset = dataset.strip()
    if not dataset:
        raise ValidationError("dataset is required to browse subdirectories")
    normalized = (path or "").strip().strip("/")
    try:
        adapter = _zfs(request, dataset=dataset)
        names = adapter.list_subdirectories(subdir=normalized or None)
    except AppError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ValidationError(f"cannot browse dataset {dataset!r}: {exc}") from exc
    entries = [
        {
            "name": name,
            "path": f"{normalized}/{name}" if normalized else name,
        }
        for name in names
    ]
    return JSONResponse(
        {"dataset": dataset, "path": normalized, "entries": entries}
    )


@router.post("/tasks/new", response_class=HTMLResponse)
def task_new_submit(
    request: Request,
    name: str = Form(""),
    dataset: str = Form(...),
    source_subdir: str = Form(""),
    remote_root_id: str = Form(""),
    schedule_cron: str = Form(""),
    schedule_utc_offset_minutes: str = Form(""),
    max_remote_snapshots: str = Form(""),
    full_hash_interval_days: str = Form(""),
    concurrency: int = Form(1),
    split_enabled: str = Form(""),
    pack_small_files_enabled: str = Form(""),
    logical_block_max_bytes: str = Form(""),
    logical_block_max_unit: str = Form("B"),
    split_jitter_ratio: str = Form(""),
    small_file_max_bytes: str = Form(""),
    small_file_max_unit: str = Form("B"),
    pack_jitter_ratio: str = Form(""),
    dataset_key: str = Form(""),
    dataset_key_confirm: str = Form(""),
    notes: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    form = {
        "name": name,
        "dataset": dataset,
        "source_subdir": source_subdir,
        "remote_root_id": remote_root_id,
        "schedule_cron": schedule_cron,
        "schedule_utc_offset_minutes": schedule_utc_offset_minutes,
        "max_remote_snapshots": max_remote_snapshots,
        "full_hash_interval_days": full_hash_interval_days,
        "concurrency": concurrency,
        "split_enabled": split_enabled,
        "pack_small_files_enabled": pack_small_files_enabled,
        "logical_block_max_bytes": logical_block_max_bytes,
        "logical_block_max_unit": logical_block_max_unit,
        "split_jitter_ratio": split_jitter_ratio,
        "small_file_max_bytes": small_file_max_bytes,
        "small_file_max_unit": small_file_max_unit,
        "pack_jitter_ratio": pack_jitter_ratio,
        "notes": notes,
    }
    try:
        settings = ctx.effective_settings()
        default_jitter = settings.resources.block_size_jitter_ratio
        max_snapshots = (
            int(max_remote_snapshots) if max_remote_snapshots.strip() else None
        )
        if max_snapshots is not None and max_snapshots < 1:
            raise ValidationError("max remote snapshots must be positive")
        utc_offset = parse_int_or_default(
            schedule_utc_offset_minutes, 0, field="计划时区 UTC 偏移"
        )
        hash_days = parse_int_or_default(
            full_hash_interval_days,
            settings.resources.hash_interval_days,
            field="全量哈希校验周期",
        )
        if hash_days < 0:
            raise ValidationError("全量哈希校验周期不能为负数")
        logical_bytes = parse_size_bytes(
            logical_block_max_bytes, logical_block_max_unit, field="分片大小上限"
        )
        small_bytes = parse_size_bytes(
            small_file_max_bytes, small_file_max_unit, field="合包的小文件大小上限"
        )
        split_jitter = parse_ratio(
            split_jitter_ratio, default_jitter, field="分片字节浮动比例"
        )
        pack_jitter = parse_ratio(
            pack_jitter_ratio, default_jitter, field="合包字节浮动比例"
        )
        dataset = dataset.strip()
        adapter = _zfs(request, dataset=dataset)
        environment = adapter.check_environment()
        if not environment.ok:
            raise ValidationError(
                "ZFS is not ready: " + "; ".join(environment.problems)
            )
        dataset_guid = adapter.dataset_guid()
        key_text = dataset_key.strip()
        existing_key = ctx.runtime.dataset_key(dataset)
        if key_text:
            if dataset_key_confirm != "yes":
                raise ValidationError("填写新加密密钥时必须勾选已备份确认")
            ctx.runtime.save_dataset_key(dataset, key_text)
        elif existing_key is None:
            raise ValidationError("请为该数据集填写加密密钥，并勾选已备份确认")
        remote_root_id = remote_root_id.strip()
        if remote_root_id:
            remote = ctx.storage().get_info(remote_root_id)
            if not remote.is_folder:
                raise ValidationError(
                    f"remote root id must be a 115 folder: {remote_root_id!r}"
                )
        else:
            safe_name = "".join(
                ch for ch in (name or dataset.split("/")[-1] or "nasbackup")
                if ch.isalnum() or ch in "-_"
            )[:40] or "nasbackup"
            folder_name = f"{safe_name}-{secrets.token_hex(3)}"
            remote = ctx.storage().ensure_folder("0", folder_name)
            remote_root_id = remote.file_id

        repo_id = secrets.token_hex(8)
        task_id = secrets.token_hex(8)
        db_dir = request.state.settings.paths.database_dir / "repos" / repo_id
        db_dir.mkdir(parents=True, exist_ok=True)
        db_path = db_dir / "index.sqlite"
        from app.database.index import IndexStore
        from app.database.ledger import LedgerStore
        from app.database.manager import Database
        from app.snapshot.layout import RemoteLayout

        database = Database(db_path)
        database.ensure_schema()
        index = IndexStore(database, repo_id)
        index.initialize(source_dataset_guid=dataset_guid)
        ledger_path = db_dir / "index.ledger.sqlite"
        ledger_db = Database(ledger_path)
        ledger_db.ensure_schema()
        ledger = LedgerStore(ledger_db, repo_id)
        ledger.set_max_remote_snapshots(max_snapshots)
        if schedule_cron.strip():
            ledger.set_schedule_cron(schedule_cron.strip())
        ledger.set_schedule_utc_offset_minutes(utc_offset)
        ledger.set_config("split_enabled", split_enabled == "yes")
        ledger.set_config("pack_small_files_enabled", pack_small_files_enabled == "yes")
        if logical_bytes > 0:
            ledger.set_config("logical_block_max_bytes", logical_bytes)
        if small_bytes > 0:
            ledger.set_config("small_file_max_bytes", small_bytes)
        ledger.set_config("split_jitter_ratio", split_jitter)
        ledger.set_config("pack_jitter_ratio", pack_jitter)
        # Keep the legacy shared key in sync for older tools and repositories.
        ledger.set_config("block_size_jitter_ratio", split_jitter)
        RemoteLayout.ensure(
            storage=ctx.storage(),
            ledger=ledger,
            repo_id=repo_id,
            root_id=remote_root_id,
        )
        record = ctx.registry.create(
            name=name or dataset.split("/")[-1],
            dataset=dataset,
            source_subdir=source_subdir,
            source_dataset_guid=dataset_guid,
            remote_root_id=remote_root_id,
            remote_root_name=remote.name,
            db_path=str(db_path),
            schedule_cron=schedule_cron,
            schedule_utc_offset_minutes=utc_offset,
            max_remote_snapshots=max_snapshots,
            full_hash_interval_days=hash_days,
            concurrency=settings.cloud115.account_concurrency,
            notes=notes,
            repo_id=repo_id,
            task_id=task_id,
        )
        request.app.state.audit.record(
            "task.create",
            target=repo_id,
            details={
                "dataset": dataset,
                "remote_root_id": remote_root_id,
                "schedule_cron": schedule_cron,
                "dataset_key_configured": bool(key_text),
            },
            client_ip=client_ip(request),
        )
        response = RedirectResponse(f"/tasks/{record.repo_id}?msg=task+created", status_code=303)
        return response
    except AppError as exc:
        return render(
            request,
            "task_new.html",
            zfs_problem="",
            defaults=ctx.effective_settings(),
            error=describe_error(exc),
            form=form,
            **_task_new_context(ctx, request, form=form),
        )


@router.get("/tasks/{repo_id}", response_class=HTMLResponse)
def task_detail(request: Request, repo_id: str):
    ctx = context(request)
    record = ctx.registry.get(repo_id)
    handle = ctx.open_repo(repo_id)
    job = ctx.job_for_repo(repo_id)
    _reconcile_stale_tasks(ctx, handle, repo_id)
    remote_status = None
    remote_error = ""
    try:
        remote_status = _local_commit(handle)
    except Exception as exc:  # noqa: BLE001
        remote_error = f"{type(exc).__name__}: {exc}"
    zfs_environment = None
    try:
        zfs_environment = _zfs(request).check_environment()
    except Exception:  # noqa: BLE001
        zfs_environment = None
    legacy_jitter = handle.ledger.get_config(
        "block_size_jitter_ratio",
        ctx.settings.resources.block_size_jitter_ratio,
    )
    block_bytes = handle.ledger.get_config(
        "logical_block_max_bytes",
        ctx.settings.resources.logical_block_max_bytes,
    )
    small_bytes = handle.ledger.get_config(
        "small_file_max_bytes",
        ctx.settings.resources.small_file_max_bytes,
    )
    block_value, block_unit = size_parts(int(block_bytes))
    small_value, small_unit = size_parts(int(small_bytes))
    split_enabled = bool(
        handle.ledger.get_config(
            "split_enabled", ctx.settings.resources.split_enabled
        )
    )
    pack_enabled = bool(
        handle.ledger.get_config(
            "pack_small_files_enabled",
            ctx.settings.resources.pack_small_files_enabled,
        )
    )
    return render(
        request,
        "task_detail.html",
        record=record,
        stats=handle.index.stats(),
        snapshots=handle.index.list_snapshots(),
        commits=handle.ledger.list_commits(10),
        ledger_tasks=handle.ledger.list_tasks(20),
        remote_status=remote_status,
        remote_error=remote_error,
        zfs_environment=zfs_environment,
        size_units=list(SIZE_UNITS),
        block_size=(block_value, block_unit),
        small_size=(small_value, small_unit),
        split_enabled=split_enabled,
        pack_small_files_enabled=pack_enabled,
        split_jitter=handle.ledger.get_config(
            "split_jitter_ratio", legacy_jitter
        ),
        pack_jitter=handle.ledger.get_config(
            "pack_jitter_ratio", legacy_jitter
        ),
        job=job,
    )


@router.post("/tasks/{repo_id}/action")
def task_action(
    request: Request,
    repo_id: str,
    action: str = Form(...),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.registry.get(repo_id)
    if action in {"disable", "enable"}:
        status = "DISABLED" if action == "disable" else "ACTIVE"
        ctx.registry.set_status(repo_id, status)
        ctx.audit.record(f"task.{action}", target=repo_id, client_ip=client_ip(request))
        return RedirectResponse(f"/tasks/{repo_id}?msg=status+updated", status_code=303)
    if action == "retire":
        if confirm != "yes":
            raise ValidationError("retiring a task requires explicit confirmation")
        ctx.registry.retire(repo_id)
        ctx.audit.record("task.retire", target=repo_id, client_ip=client_ip(request))
        return RedirectResponse(f"/tasks/{repo_id}?msg=task+retired", status_code=303)
    if action == "backup":
        task_id = ctx.request_backup(repo_id)
        return RedirectResponse(
            f"/tasks/{repo_id}?msg=backup+queued+({task_id})", status_code=303
        )
    if action in {"pause", "resume", "cancel"}:
        getattr(ctx.backup_engine, action)(repo_id)
        return RedirectResponse(f"/tasks/{repo_id}?msg=request+sent", status_code=303)
    raise ValidationError(f"unknown action: {action}")


@router.post("/tasks/{repo_id}/settings")
def task_settings(
    request: Request,
    repo_id: str,
    schedule_cron: str = Form(""),
    schedule_utc_offset_minutes: str = Form(""),
    max_remote_snapshots: str = Form(""),
    full_hash_interval_days: str = Form(""),
    concurrency: int = Form(1),
    split_enabled: str = Form(""),
    pack_small_files_enabled: str = Form(""),
    logical_block_max_bytes: str = Form(""),
    logical_block_max_unit: str = Form("B"),
    split_jitter_ratio: str = Form(""),
    small_file_max_bytes: str = Form(""),
    small_file_max_unit: str = Form("B"),
    pack_jitter_ratio: str = Form(""),
    block_size_jitter_ratio: str = Form(""),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    settings = ctx.effective_settings()
    record = ctx.registry.get(repo_id)
    handle = ctx.open_repo(repo_id)
    max_snapshots = int(max_remote_snapshots) if max_remote_snapshots.strip() else None
    current_max = record.max_remote_snapshots
    lowering = (
        max_snapshots is not None
        and current_max is not None
        and max_snapshots < current_max
    ) or (
        max_snapshots is not None and current_max is None
    )
    if lowering and confirm != "yes":
        raise ValidationError(
            "lowering the remote retention limit requires explicit confirmation"
        )
    utc_offset = parse_int_or_default(
        schedule_utc_offset_minutes, 0, field="计划时区 UTC 偏移"
    )
    hash_days = parse_int_or_default(
        full_hash_interval_days,
        settings.resources.hash_interval_days,
        field="全量哈希校验周期",
    )
    if hash_days < 0:
        raise ValidationError("全量哈希校验周期不能为负数")
    logical_bytes = parse_size_bytes(
        logical_block_max_bytes, logical_block_max_unit, field="分片大小上限"
    )
    small_bytes = parse_size_bytes(
        small_file_max_bytes, small_file_max_unit, field="合包的小文件大小上限"
    )
    legacy_jitter = handle.ledger.get_config(
        "block_size_jitter_ratio", settings.resources.block_size_jitter_ratio
    )
    # The old single "block_size_jitter_ratio" field remains accepted so
    # existing bookmarks and scripts keep working.
    if not split_jitter_ratio.strip() and block_size_jitter_ratio.strip():
        split_jitter_ratio = block_size_jitter_ratio
    if not pack_jitter_ratio.strip() and block_size_jitter_ratio.strip():
        pack_jitter_ratio = block_size_jitter_ratio
    split_jitter = parse_ratio(
        split_jitter_ratio,
        float(handle.ledger.get_config("split_jitter_ratio", legacy_jitter)),
        field="分片字节浮动比例",
    )
    pack_jitter = parse_ratio(
        pack_jitter_ratio,
        float(handle.ledger.get_config("pack_jitter_ratio", legacy_jitter)),
        field="合包字节浮动比例",
    )
    ctx.registry.update(
        repo_id,
        schedule_cron=schedule_cron.strip(),
        schedule_utc_offset_minutes=utc_offset,
        max_remote_snapshots=max_snapshots,
        full_hash_interval_days=hash_days,
        concurrency=settings.cloud115.account_concurrency,
    )
    handle.ledger.set_max_remote_snapshots(max_snapshots)
    if schedule_cron.strip():
        handle.ledger.set_schedule_cron(schedule_cron.strip())
    handle.ledger.set_schedule_utc_offset_minutes(utc_offset)
    handle.ledger.set_config("split_enabled", split_enabled == "yes")
    handle.ledger.set_config("pack_small_files_enabled", pack_small_files_enabled == "yes")
    if logical_bytes > 0:
        handle.ledger.set_config("logical_block_max_bytes", logical_bytes)
    if small_bytes > 0:
        handle.ledger.set_config("small_file_max_bytes", small_bytes)
    handle.ledger.set_config("split_jitter_ratio", split_jitter)
    handle.ledger.set_config("pack_jitter_ratio", pack_jitter)
    handle.ledger.set_config("block_size_jitter_ratio", split_jitter)
    message = "settings updated"
    if lowering:
        job_id = ctx.compact(repo_id, max_snapshots)
        message = f"settings updated; compaction scheduled ({job_id})"
    ctx.audit.record(
        "task.settings", target=repo_id, details={"max_remote_snapshots": max_snapshots}
    )
    return RedirectResponse(
        f"/tasks/{repo_id}?msg={quote(message, safe='')}", status_code=303
    )


@router.post("/tasks/{repo_id}/delete")
def task_delete(
    request: Request,
    repo_id: str,
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if confirm != "yes":
        raise ValidationError(
            f"deleting a task requires explicit confirmation: repo_id={repo_id!r}"
        )
    ctx = context(request)
    record = ctx.registry.get(repo_id)
    if record.status != "RETIRED":
        raise ValidationError(
            f"retire the task before deleting it: repo_id={repo_id!r}"
        )
    storage = ctx.storage()
    try:
        root = storage.get_info(record.remote_root_id)
    except RemoteNotFoundError:
        root = None
    if root is not None:
        if not root.parent_id:
            raise ValidationError(
                "cannot resolve the remote root parent; refusing deletion: "
                f"repo_id={repo_id!r}, remote_root_id={record.remote_root_id!r}"
            )
        # Delete the dedicated remote folder first.  If this fails, keep local data
        # so the operator can retry instead of leaving an unreferenced remote tree.
        storage.delete_files(root.parent_id, [record.remote_root_id])
    ctx.invalidate_repo(repo_id)
    db_dir = Path(record.db_path).parent
    if db_dir.exists():
        shutil.rmtree(db_dir)
    # Release task-owned local ZFS snapshots.  The task id is part of the name.
    prefix = f"{ctx.effective_settings().zfs.snapshot_prefix}-{record.task_id}-"
    try:
        listing = subprocess.run(
            [str(ctx.effective_settings().zfs.binary), "list", "-H", "-o", "name", "-t", "snapshot"],
            capture_output=True, text=True, timeout=30,
        )
        for name in listing.stdout.splitlines():
            if prefix in name:
                subprocess.run(
                    [str(ctx.effective_settings().zfs.binary), "release", "nasbackup", name],
                    capture_output=True, timeout=30,
                )
                subprocess.run(
                    [str(ctx.effective_settings().zfs.binary), "destroy", name],
                    capture_output=True, timeout=30,
                )
    except Exception:  # noqa: BLE001 - DB/remote deletion already succeeded
        pass
    ctx.registry.delete(repo_id)
    key_deleted = False
    # Keys are per dataset.  Remove the saved key together with the last task
    # that used the dataset, but never break another repository still using it.
    try:
        if not any(item.dataset == record.dataset for item in ctx.registry.list()):
            key_deleted = ctx.runtime.delete_dataset_key(record.dataset)
    except Exception:  # noqa: BLE001 - task deletion already succeeded
        key_deleted = False
    ctx.audit.record(
        "task.delete",
        target=repo_id,
        details={"dataset": record.dataset, "dataset_key_deleted": key_deleted},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/tasks?msg=task+deleted", status_code=303)


@router.post("/tasks/{repo_id}/repair")
def task_repair(
    request: Request, repo_id: str, csrf_token: str = Form("")
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.registry.get(repo_id)
    job_id = ctx.repair_index(repo_id)
    return RedirectResponse(
        f"/tasks/{repo_id}?msg=index+repair+scheduled+({job_id})", status_code=303
    )


# ---------------------------------------------------------------------------
# Running tasks
# ---------------------------------------------------------------------------


@router.get("/running", response_class=HTMLResponse)
def running_page(request: Request):
    ctx = context(request)
    return render(request, "running.html", jobs=ctx.progress.list())


# ---------------------------------------------------------------------------
# Snapshots / retention
# ---------------------------------------------------------------------------


@router.get("/snapshots", response_class=HTMLResponse)
def snapshots_page(request: Request, repo: str = ""):
    ctx = context(request)
    selected = repo or ""
    repos = ctx.registry.list()
    points = []
    remote_points = []
    remote_status = None
    error = ""
    gc_candidates = []
    stats = None
    if selected:
        try:
            handle = ctx.open_repo(selected)
            stats = handle.index.stats()
            points = handle.index.list_snapshots()
            gc_candidates = handle.ledger.list_gc_candidates()
            remote_status = _local_commit(handle)
            if remote_status is not None:
                remote_points = points
        except Exception as exc:  # noqa: BLE001
            error = f"{type(exc).__name__}: {exc}"
    return render(
        request,
        "snapshots.html",
        repos=repos,
        selected=selected,
        points=points,
        remote_points=remote_points,
        remote_status=remote_status,
        stats=stats,
        gc_candidates=gc_candidates,
        error=error,
        job=ctx.job_for_repo(selected) if selected else None,
    )


@router.get("/snapshots/{repo_id}/browse", response_class=HTMLResponse)
def snapshot_browse(
    request: Request,
    repo_id: str,
    snapshot_id: str = "",
    path: str = "/",
    q: str = "",
    page: int = 1,
):
    ctx = context(request)
    handle = ctx.open_repo(repo_id)
    snapshots = handle.index.list_snapshots()
    if not snapshots:
        raise NotFoundError("this repository has no logical snapshots yet")
    ids = {item.snapshot_id for item in snapshots}
    snapshot_id = snapshot_id or snapshots[-1].snapshot_id
    if snapshot_id not in ids:
        raise NotFoundError(f"snapshot not found: {snapshot_id}")
    limit = 50
    offset = max(0, (int(page) - 1) * limit)
    entries = []
    has_more = False
    content_meta = {}
    if q.strip():
        entries = handle.index.search_view(
            snapshot_id,
            q.strip().encode("utf-8", "surrogateescape"),
            limit=limit,
            offset=offset,
        )
        has_more = len(entries) == limit
        for entry in entries:
            if entry.version.content_id:
                content = handle.index.get_content(entry.version.content_id)
                if content is not None:
                    content_meta[entry.version.entry_version_id] = content
    return render(
        request,
        "snapshot_browse.html",
        repo_id=repo_id,
        snapshots=snapshots,
        snapshot_id=snapshot_id,
        path=path,
        query=q,
        entries=entries,
        content_meta=content_meta,
        page=int(page),
        has_more=has_more,
        job=ctx.job_for_repo(repo_id),
    )


@router.get("/snapshots/{repo_id}/compare", response_class=HTMLResponse)
def snapshot_compare(
    request: Request,
    repo_id: str,
    left: str = "",
    right: str = "",
    page: int = 1,
    prefix: str = "",
):
    ctx = context(request)
    handle = ctx.open_repo(repo_id)
    snapshots = handle.index.list_snapshots()
    if len(snapshots) < 2:
        raise ValidationError("at least two logical snapshots are needed to compare")
    left = left or snapshots[-2].snapshot_id
    right = right or snapshots[-1].snapshot_id
    limit = 200
    offset = max(0, (int(page) - 1) * limit)
    result = handle.index.compare_snapshots(
        left,
        right,
        limit=limit,
        offset=offset,
        prefix=normalize_ui_path(prefix) if prefix.strip() else None,
    )
    content_meta = {}
    for item in result.items:
        for version in (item.left, item.right):
            if version is not None and version.content_id:
                content = handle.index.get_content(version.content_id)
                if content is not None:
                    content_meta[version.entry_version_id] = content
    return render(
        request,
        "snapshot_compare.html",
        repo_id=repo_id,
        snapshots=snapshots,
        left=left,
        right=right,
        result=result,
        content_meta=content_meta,
        page=int(page),
        prefix=prefix,
        has_more=offset + len(result.items) < result.total,
    )


@router.post("/snapshots/{repo_id}/retention")
def snapshot_retention(
    request: Request,
    repo_id: str,
    max_remote_snapshots: str = Form(""),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    record = ctx.registry.get(repo_id)
    max_snapshots = int(max_remote_snapshots) if max_remote_snapshots.strip() else None
    lowering = (
        max_snapshots is not None
        and (record.max_remote_snapshots is None or max_snapshots < record.max_remote_snapshots)
    )
    if lowering and confirm != "yes":
        raise ValidationError("lowering retention requires explicit confirmation")
    ctx.registry.update(repo_id, max_remote_snapshots=max_snapshots)
    job_id = ctx.set_max_snapshots(repo_id, max_snapshots)
    message = f"retention updated ({job_id})" if job_id else "retention updated"
    return RedirectResponse(
        f"/snapshots?repo={repo_id}&msg={quote(message, safe='')}", status_code=303
    )


@router.post("/snapshots/{repo_id}/compact")
def snapshot_compact(
    request: Request,
    repo_id: str,
    max_remote_snapshots: str = Form(""),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    record = ctx.registry.get(repo_id)
    max_snapshots = (
        int(max_remote_snapshots)
        if max_remote_snapshots.strip()
        else record.max_remote_snapshots
    )
    if max_snapshots is not None and max_snapshots < 1:
        raise ValidationError("retention limit must be positive")
    if confirm != "yes":
        raise ValidationError("manual compaction requires explicit confirmation")
    job_id = ctx.compact(repo_id, max_snapshots)
    return RedirectResponse(
        f"/snapshots?repo={repo_id}&msg=compaction+scheduled+({job_id})", status_code=303
    )


@router.post("/snapshots/{repo_id}/gc")
def snapshot_gc(
    request: Request, repo_id: str, csrf_token: str = Form("")
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    job_id = ctx.collect_garbage(repo_id)
    return RedirectResponse(
        f"/snapshots?repo={repo_id}&msg=gc+scheduled+({job_id})", status_code=303
    )


@router.post("/snapshots/{repo_id}/cleanup-history")
def snapshot_cleanup_history(
    request: Request,
    repo_id: str,
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if confirm != "yes":
        raise ValidationError(
            "purging incomplete historical snapshots requires explicit confirmation"
        )
    ctx = context(request)
    job_id = ctx.cleanup_history(repo_id)
    return RedirectResponse(
        f"/snapshots?repo={repo_id}&msg=history+cleanup+scheduled+({job_id})",
        status_code=303,
    )


@router.post("/snapshots/{repo_id}/verify")
def snapshot_verify(
    request: Request, repo_id: str, csrf_token: str = Form("")
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    job_id = ctx.verify_remote(repo_id)
    return RedirectResponse(
        f"/storage?repo={repo_id}&msg=verification+scheduled+({job_id})", status_code=303
    )


# ---------------------------------------------------------------------------
# Restore / download
# ---------------------------------------------------------------------------


@router.get("/restore", response_class=HTMLResponse)
def restore_page(
    request: Request,
    repo: str = "",
    snapshot: str = "",
    path: str = "/",
    q: str = "",
):
    ctx = context(request)
    repos = ctx.registry.list()
    entries = []
    snapshots = []
    history = []
    selected_snapshot = snapshot
    if repo:
        handle = ctx.open_repo(repo)
        snapshots = handle.index.list_snapshots()
        if snapshots:
            selected_snapshot = snapshot or snapshots[-1].snapshot_id
            ids = {item.snapshot_id for item in snapshots}
            if selected_snapshot not in ids:
                raise NotFoundError(
                    f"snapshot not found: repo={repo!r}, "
                    f"snapshot_id={selected_snapshot!r}"
                )
            if q.strip():
                entries = handle.index.search_view(
                    selected_snapshot, q.strip().encode("utf-8", "surrogateescape")
                )
            if path.strip() and path != "/":
                history = handle.index.entry_versions_for_path_history(
                    normalize_ui_path(path)
                )
    return render(
        request,
        "restore.html",
        repos=repos,
        repo=repo,
        snapshots=snapshots,
        snapshot=selected_snapshot,
        path=path,
        query=q,
        entries=entries,
        history=history,
        restore_available=not isinstance(ctx.content_reader, UnavailableContentReader),
        restore_job=ctx.job_for_repo(repo) if repo else None,
        restore_root=str(ctx.settings.web.restore_root),
    )


@router.post("/restore/control")
def restore_control(
    request: Request,
    repo: str = Form(...),
    action: str = Form(...),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    context(request).control_restore(repo, action)
    context(request).audit.record(
        f"restore.{action}", target=repo, client_ip=client_ip(request)
    )
    return RedirectResponse(
        f"/running?msg=restore+{action}+requested", status_code=303
    )


@router.post("/restore/run")
def restore_run(
    request: Request,
    repo: str = Form(...),
    snapshot: str = Form(...),
    target: str = Form(...),
    path: str = Form("/"),
    overwrite: str = Form(""),
    apply_owner: str = Form(""),
    root_mode: str = Form(""),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if confirm != "yes":
        raise ValidationError("restore requires explicit confirmation")
    if not target.strip():
        raise ValidationError("restore target is required")
    ctx = context(request)
    ctx.registry.get(repo)
    job_id = ctx.restore(
        repo,
        snapshot_id=snapshot,
        target=target.strip(),
        prefix=path or "/",
        overwrite=overwrite == "yes",
        apply_owner=apply_owner == "yes",
        root_mode=root_mode == "yes",
    )
    # The restore page performs large index reads; keep it off the event path
    # while the restore is writing, and show progress/controls on /running.
    return RedirectResponse(
        f"/running?msg=restore+scheduled+({job_id})",
        status_code=303,
    )


@router.get("/snapshots/{repo_id}/download")
def snapshot_download(
    request: Request,
    repo_id: str,
    snapshot_id: str,
    path: str = "/",
):
    ctx = context(request)
    if isinstance(ctx.content_reader, UnavailableContentReader):
        raise ValidationError(
            "plaintext download requires the encryption/restore module"
        )
    handle = ctx.open_repo(repo_id)
    snapshots = handle.index.list_snapshots()
    ids = {item.snapshot_id for item in snapshots}
    if snapshot_id not in ids:
        raise NotFoundError(
            f"snapshot not found: repo={repo_id!r}, snapshot_id={snapshot_id!r}"
        )
    relative = normalize_ui_path(path)
    view = handle.index.view_get(snapshot_id, relative)
    if view is None:
        raise NotFoundError(
            f"path is not present in this snapshot: repo={repo_id!r}, "
            f"snapshot_id={snapshot_id!r}, path={path!r}"
        )
    if view.version.entry_type == "FILE":
        return RedirectResponse(
            f"/restore/download?repo={quote(repo_id, safe='')}"
            f"&snapshot={quote(snapshot_id, safe='')}"
            f"&path={quote(display_path_bytes(relative), safe='')}",
            status_code=303,
        )
    if view.version.entry_type != "DIRECTORY":
        raise ValidationError(
            f"only files and directories can be downloaded: "
            f"repo={repo_id!r}, path={path!r}, type={view.version.entry_type}"
        )
    base = relative
    if base != b"/" and not base.endswith(b"/"):
        base += b"/"
    temp_dir = Path(ctx.settings.paths.temp_dir)
    temp_dir.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f"nasb-download-{repo_id[:8]}-", suffix=".zip", dir=temp_dir
    )
    os.close(fd)
    temp_path = Path(temp_name)
    pin_id = f"web-{secrets.token_hex(8)}"
    pinned = False
    try:
        service = ctx.repo_remote(repo_id)
        service.pin_restore_snapshot(
            pin_id=pin_id, snapshot_id=snapshot_id, reason="browser directory download"
        )
        pinned = True
    except Exception:  # noqa: BLE001 - pin is best-effort when remote unavailable
        pinned = False
    try:
        with zipfile.ZipFile(temp_path, "w", zipfile.ZIP_STORED) as archive:
            if base != b"/":
                base_name = display_path_bytes(base).strip("/") + "/"
                info = zipfile.ZipInfo(base_name)
                info.external_attr = (stat.S_IFDIR | 0o755) << 16 | 0x10
                archive.writestr(info, b"")
            with contextlib.closing(
                handle.index.view_entries(snapshot_id, prefix=base)
            ) as iterator:
                for entry in iterator:
                    if not entry.path.startswith(base) or entry.path == base:
                        continue
                    relative_name = entry.path[len(base):]
                    if not relative_name:
                        continue
                    name = display_path_bytes(relative_name)
                    if base != b"/":
                        name = display_path_bytes(base.strip(b"/")) + "/" + name
                    info = zipfile.ZipInfo(name, date_time=_zip_date_time(entry.version.mtime_ns))
                    mode = entry.version.mode & 0o7777
                    if entry.version.entry_type == "DIRECTORY":
                        info.filename = name.rstrip("/") + "/"
                        info.external_attr = (stat.S_IFDIR | mode) << 16 | 0x10
                        archive.writestr(info, b"")
                    elif entry.version.entry_type == "SYMLINK":
                        info.external_attr = (stat.S_IFLNK | mode) << 16
                        archive.writestr(info, entry.version.link_target or b"")
                    else:
                        info.external_attr = (stat.S_IFREG | mode) << 16
                        with archive.open(info, "w") as target:
                            for chunk in ctx.content_reader.iter_plaintext(
                                handle.index, snapshot_id, entry.path
                            ):
                                target.write(chunk)
    except BaseException:
        with contextlib.suppress(OSError):
            temp_path.unlink()
        raise
    finally:
        if pinned:
            with contextlib.suppress(Exception):
                ctx.repo_remote(repo_id).release_restore(pin_id)
    filename = (display_path_bytes(relative).strip("/").rsplit("/", 1)[-1] or "snapshot") + ".zip"
    return FileResponse(
        temp_path,
        media_type="application/zip",
        filename=filename,
        background=BackgroundTask(_remove_temp_file, temp_path),
    )


@router.get("/restore/download")
def restore_download(
    request: Request, repo: str, snapshot: str, path: str
):
    ctx = context(request)
    if isinstance(ctx.content_reader, UnavailableContentReader):
        raise ValidationError(
            "plaintext download requires the encryption/restore module"
        )
    handle = ctx.open_repo(repo)
    relative = normalize_ui_path(path)
    view = handle.index.view_get(snapshot, relative)
    if view is None:
        raise NotFoundError(
            f"file is not present in this snapshot: repo={repo!r}, "
            f"snapshot_id={snapshot!r}, path={path!r}"
        )
    if view.version.entry_type != "FILE":
        raise ValidationError(
            f"only regular files can be downloaded: repo={repo!r}, path={path!r}"
        )
    content = (
        handle.index.get_content(view.version.content_id)
        if view.version.content_id
        else None
    )
    if view.version.content_id and content is None:
        raise NotFoundError(
            f"file content metadata is missing: repo={repo!r}, path={path!r}"
        )
    pin_id = f"web-{secrets.token_hex(8)}"
    pinned = False
    try:
        service = ctx.repo_remote(repo)
        service.pin_restore_snapshot(
            pin_id=pin_id, snapshot_id=snapshot, reason="browser download"
        )
        pinned = True
    except Exception:  # noqa: BLE001 - pin is best-effort when remote unavailable
        pinned = False

    def stream() -> Iterator[bytes]:
        try:
            yield from ctx.content_reader.iter_plaintext(handle.index, snapshot, relative)
        finally:
            if pinned:
                with contextlib.suppress(Exception):
                    ctx.repo_remote(repo).release_restore(pin_id)

    filename = Path(display_path_bytes(relative)).name or "download.bin"
    headers = {
        "Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}",
        "X-Content-Type-Options": "nosniff",
    }
    if content is not None:
        headers["Content-Length"] = str(content.plaintext_size)
    return StreamingResponse(
        stream(),
        media_type="application/octet-stream",
        headers=headers,
    )


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------


@router.get("/storage", response_class=HTMLResponse)
def storage_page(request: Request, page: int = 1):
    ctx = context(request)
    per_page = 10
    records = ctx.registry.list()
    total = len(records)
    pages = max(1, (total + per_page - 1) // per_page)
    page = max(1, min(int(page), pages))
    start = (page - 1) * per_page
    rows = []
    for record in records[start:start + per_page]:
        row: dict[str, Any] = {"record": record, "error": "", "stats": None, "gc_count": 0, "catalog": None}
        try:
            handle = ctx.open_repo(record.repo_id)
            row["stats"] = handle.index.stats()
            row["gc_count"] = len(handle.ledger.list_gc_candidates())
            row["catalog"] = _local_commit(handle)
        except Exception as exc:  # noqa: BLE001
            row["error"] = f"{type(exc).__name__}: {exc}"
        rows.append(row)
    quota_state = ctx.quota.snapshot()
    disk = None
    try:
        usage = shutil.disk_usage(request.state.settings.paths.data_dir)
        disk = {"total": usage.total, "used": usage.used, "free": usage.free}
    except OSError:
        pass
    return render(
        request,
        "storage.html",
        rows=rows,
        quota=quota_state.value,
        quota_state=quota_state,
        disk=disk,
        page=page,
        pages=pages,
        total=total,
    )


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------


@router.get("/settings", response_class=HTMLResponse)
def settings_page(request: Request):
    ctx = context(request)
    settings = ctx.effective_settings()
    tokens = None
    from app.cloud115.token import TokenStore

    try:
        tokens = TokenStore(settings.cloud115.token_file).load()
    except Exception:  # noqa: BLE001
        tokens = None
    return render(
        request,
        "settings.html",
        settings=settings,
        masked=ctx.runtime.masked(),
        tokens=tokens,
        admin=request.app.state.auth.admin_username(),
        sessions=request.app.state.auth.active_session_count(),
        runtime_settings=ctx.effective_settings(),
        reconcile_job=ctx.job_for_repo("__all__"),
    )


@router.post("/settings/115")
def settings_115(
    request: Request,
    app_id: str = Form(...),
    app_secret: str = Form(""),
    redirect_uri: str = Form(""),
    account_concurrency: int = Form(2),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_115(
        app_id=app_id,
        app_secret=app_secret or None,
        redirect_uri=redirect_uri,
        account_concurrency=int(account_concurrency),
    )
    ctx.audit.record(
        "settings.115.update",
        target=app_id,
        details={"secret_changed": bool(app_secret)},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=115+credentials+updated", status_code=303)


@router.get("/settings/115/authorize")
def settings_115_authorize(request: Request):
    ctx = context(request)
    settings = ctx.effective_settings()
    from app.cloud115.token import TokenManager

    manager = TokenManager(settings.cloud115)
    try:
        url, state = manager.authorization_url()
    finally:
        manager.close()
    response = RedirectResponse(url)
    response.set_cookie(
        "nasb_oauth_state",
        state,
        httponly=True,
        samesite="lax",
        secure=settings.web.secure_cookies,
        max_age=600,
    )
    return response


@router.get("/settings/115/callback")
def settings_115_callback(
    request: Request,
    code: str = "",
    state: str = "",
):
    ctx = context(request)
    expected = request.cookies.get("nasb_oauth_state", "")
    if not expected or not secrets.compare_digest(expected, state):
        raise ValidationError("OAuth state mismatch; authorization was not completed")
    settings = ctx.effective_settings()
    from app.cloud115.token import TokenManager

    manager = TokenManager(settings.cloud115)
    try:
        manager.exchange_code(code, state=state, expected_state=expected)
    finally:
        manager.close()
    ctx.quota.invalidate()
    ctx.audit.record(
        "settings.115.authorize", client_ip=client_ip(request), result="ok"
    )
    response = RedirectResponse("/settings?msg=115+authorized", status_code=303)
    response.delete_cookie("nasb_oauth_state")
    return response


@router.post("/settings/115/import")
def settings_115_import(
    request: Request,
    access_token: str = Form(""),
    refresh_token: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    access_token = access_token.strip()
    refresh_token = refresh_token.strip()
    if not access_token or not refresh_token:
        raise ValidationError("access_token and refresh_token are required")
    ctx = context(request)
    settings = ctx.effective_settings()
    from app.cloud115.token import TokenManager, TokenSet

    manager = TokenManager(settings.cloud115)
    try:
        # Import credentials obtained elsewhere.  The access token is assumed
        # fresh for one hour; TokenManager refreshes with the refresh token when
        # it expires or when the API reports an invalid access token.
        now = time.time()
        manager.store.save(
            TokenSet(
                access_token=access_token,
                refresh_token=refresh_token,
                expires_at=now + 3600.0,
                obtained_at=now,
                last_refresh_at=0.0,
            )
        )
    finally:
        manager.close()
    ctx.quota.invalidate()
    ctx.audit.record(
        "settings.115.import",
        client_ip=client_ip(request),
        details={"source": "external_tokens"},
    )
    return RedirectResponse("/settings?msg=115+tokens+imported", status_code=303)


@router.post("/settings/115/refresh")
def settings_115_refresh(request: Request, csrf_token: str = Form("")):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.refresh_115_token()
    ctx.quota.invalidate()
    ctx.audit.record("settings.115.refresh", client_ip=client_ip(request))
    return RedirectResponse("/settings?msg=token+refreshed", status_code=303)


@router.post("/settings/retention")
def settings_retention(
    request: Request,
    max_remote_snapshots: str = Form(""),
    rollback_window_seconds: int = Form(604800),
    gc_isolation_seconds: int = Form(86400),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    maximum = int(max_remote_snapshots) if max_remote_snapshots.strip() else None
    ctx.runtime.save_retention(
        max_remote_snapshots=maximum,
        rollback_window_seconds=int(rollback_window_seconds),
        gc_isolation_seconds=int(gc_isolation_seconds),
    )
    # Cached RemoteSnapshotService instances capture the old retention windows.
    for record in ctx.registry.list():
        ctx.invalidate_repo(record.repo_id)
    ctx.audit.record(
        "settings.retention",
        details={
            "max_remote_snapshots": maximum,
            "rollback_window_seconds": rollback_window_seconds,
            "gc_isolation_seconds": gc_isolation_seconds,
        },
    )
    return RedirectResponse("/settings?msg=retention+defaults+updated", status_code=303)


@router.post("/settings/reconcile-all")
def settings_reconcile_all(
    request: Request,
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if confirm != "yes":
        raise ValidationError("all-repository reconciliation requires confirmation")
    ctx = context(request)
    job_id = ctx.reconcile_all()
    return RedirectResponse(
        f"/settings?msg=reconcile+all+scheduled+({job_id})", status_code=303
    )


@router.post("/settings/web")
def settings_web(
    request: Request,
    session_cookie: str = Form("nasb_session"),
    session_ttl_seconds: int = Form(43200),
    login_max_attempts: int = Form(5),
    login_window_seconds: int = Form(900),
    lockout_seconds: int = Form(900),
    secure_cookies: str = Form(""),
    trust_proxy_headers: str = Form(""),
    max_request_bytes: int = Form(2 * 1024 * 1024),
    monitor_token: str = Form(""),
    monitor_cors_origin: str = Form("*"),
    display_timezone: str = Form("Asia/Shanghai"),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_web(
        session_cookie=session_cookie,
        session_ttl_seconds=session_ttl_seconds,
        login_max_attempts=login_max_attempts,
        login_window_seconds=login_window_seconds,
        lockout_seconds=lockout_seconds,
        secure_cookies=secure_cookies == "yes",
        trust_proxy_headers=trust_proxy_headers == "yes",
        max_request_bytes=max_request_bytes,
        monitor_token=monitor_token.strip(),
        monitor_cors_origin=(monitor_cors_origin or "*").strip(),
        display_timezone=(display_timezone or "Asia/Shanghai").strip(),
    )
    request.app.state.auth.configure(
        session_ttl_seconds=session_ttl_seconds,
        max_login_attempts=login_max_attempts,
        login_window_seconds=login_window_seconds,
        lockout_seconds=lockout_seconds,
    )
    request.app.state.templates.env.globals["display_timezone"] = (
        display_timezone or "Asia/Shanghai"
    )
    ctx.audit.record(
        "settings.web",
        details={"session_ttl_seconds": session_ttl_seconds, "secure_cookies": secure_cookies == "yes"},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=web+security+settings+updated", status_code=303)


@router.post("/settings/runtime")
def settings_runtime(
    request: Request,
    buffer_bytes: int = Form(4 * 1024 * 1024),
    upload_queue_max_items: int = Form(64),
    upload_buffer_min_bytes: int = Form(8 * 1024 * 1024),
    upload_buffer_max_bytes: int = Form(512 * 1024 * 1024),
    download_concurrency: int = Form(2),
    task_memory_limit_bytes: int = Form(512 * 1024 * 1024),
    hash_interval_days: int = Form(30),
    db_integrity_interval_days: int = Form(7),
    log_level: str = Form("INFO"),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_resources(
        buffer_bytes=buffer_bytes,
        upload_queue_max_items=upload_queue_max_items,
        upload_buffer_min_bytes=upload_buffer_min_bytes,
        upload_buffer_max_bytes=upload_buffer_max_bytes,
        download_concurrency=download_concurrency,
        task_memory_limit_bytes=task_memory_limit_bytes,
        hash_interval_days=hash_interval_days,
        db_integrity_interval_days=db_integrity_interval_days,
    )
    ctx.runtime.save_logging(level=log_level)
    ctx.audit.record(
        "settings.runtime",
        details={
            "buffer_bytes": buffer_bytes,
            "upload_queue_max_items": upload_queue_max_items,
            "upload_buffer_min_bytes": upload_buffer_min_bytes,
            "upload_buffer_max_bytes": upload_buffer_max_bytes,
            "download_concurrency": download_concurrency,
            "log_level": log_level,
        },
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=runtime+settings+updated", status_code=303)


@router.post("/settings/smtp")
def settings_smtp(
    request: Request,
    smtp_enabled: str = Form(""),
    smtp_host: str = Form(""),
    smtp_port: int = Form(587),
    smtp_security: str = Form("starttls"),
    smtp_username: str = Form(""),
    smtp_password: str = Form(""),
    smtp_from: str = Form(""),
    smtp_to: str = Form(""),
    smtp_timeout_seconds: float = Form(15.0),
    smtp_subject_prefix: str = Form("[NASB]"),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_smtp(
        smtp_enabled=smtp_enabled == "yes",
        smtp_host=smtp_host.strip(),
        smtp_port=smtp_port,
        smtp_security=smtp_security,
        smtp_username=smtp_username.strip(),
        smtp_password=smtp_password,
        smtp_from=smtp_from.strip(),
        smtp_to=smtp_to.strip(),
        smtp_timeout_seconds=smtp_timeout_seconds,
        smtp_subject_prefix=smtp_subject_prefix.strip() or "[NASB]",
    )
    ctx.audit.record(
        "settings.smtp",
        details={"enabled": smtp_enabled == "yes", "host": smtp_host},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=SMTP+settings+updated", status_code=303)


@router.post("/settings/smtp/test")
def settings_smtp_test(request: Request, csrf_token: str = Form("")):
    check_csrf(request, csrf_token)
    ctx = context(request)
    if not ctx.alerts.send_test():
        raise ValidationError("SMTP is disabled, incomplete or delivery failed")
    ctx.audit.record("settings.smtp_test", client_ip=client_ip(request))
    return RedirectResponse("/settings?msg=SMTP+test+sent", status_code=303)


@router.post("/settings/alerts")
def settings_alerts(
    request: Request, webhook_url: str = Form(""), csrf_token: str = Form("")
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_alerts(webhook_url=webhook_url)
    ctx.alerts.update_webhook(webhook_url)
    ctx.audit.record("settings.alerts", details={"webhook_configured": bool(webhook_url)})
    return RedirectResponse("/settings?msg=alert+settings+updated", status_code=303)


@router.post("/settings/password")
def settings_password(
    request: Request,
    current_password: str = Form(...),
    new_password: str = Form(...),
    confirm_password: str = Form(...),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if new_password != confirm_password:
        raise ValidationError("new passwords do not match")
    auth = request.app.state.auth
    session = request.state.session
    assert session is not None
    auth.change_password(session.username, current_password, new_password)
    request.app.state.audit.record(
        "auth.password_change", target=session.username, client_ip=client_ip(request)
    )
    response = RedirectResponse("/login?msg=password+changed", status_code=303)
    _clear_session_cookies(request, response)
    return response


@router.get("/audit", response_class=HTMLResponse)
def audit_page(request: Request, limit: int = 300):
    entries = request.app.state.audit.tail(limit)
    return render(request, "audit.html", entries=entries)


@router.get("/alerts", response_class=HTMLResponse)
def alerts_page(
    request: Request,
    severity: str = "attention",
    event: str = "",
    repo: str = "",
    range: str = "7d",
    q: str = "",
    page: int = 1,
):
    ctx = context(request)
    range_seconds = {"24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400, "all": 0}
    range_key = range if range in range_seconds else "7d"
    seconds = range_seconds[range_key]
    since_ns = (time.time_ns() - seconds * 1_000_000_000) if seconds else 0
    result = ctx.alerts.search(
        severity=severity,
        event=event,
        repo_id=repo,
        since_ns=since_ns,
        q=q,
        page=page,
    )
    return render(
        request,
        "alerts.html",
        result=result,
        filters={
            "severity": severity or "attention",
            "event": event,
            "repo": repo,
            "range": range_key,
            "q": q,
        },
        range_options=[
            ("24h", "最近 24 小时"),
            ("7d", "最近 7 天"),
            ("30d", "最近 30 天"),
            ("all", "全部时间"),
        ],
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _set_session_cookies(request: Request, response, session) -> None:
    settings = request.state.settings
    response.set_cookie(
        settings.web.session_cookie,
        session.token,
        httponly=True,
        samesite="lax",
        secure=settings.web.secure_cookies,
        max_age=settings.web.session_ttl_seconds,
        path="/",
    )
    response.set_cookie(
        "nasb_csrf",
        session.csrf_token,
        httponly=False,
        samesite="lax",
        secure=settings.web.secure_cookies,
        max_age=settings.web.session_ttl_seconds,
        path="/",
    )


def _clear_session_cookies(request: Request, response) -> None:
    settings = request.state.settings
    response.delete_cookie(settings.web.session_cookie, path="/")
    response.delete_cookie("nasb_csrf", path="/")


def _zfs(request: Request, *, dataset: str | None = None):
    from app.snapshot.zfs import ZfsAdapter

    settings = request.state.settings.zfs
    if dataset is not None:
        if settings.mount_root is not None and settings.dataset != dataset:
            raise ValidationError("the explicit ZFS mount root belongs to the configured dataset only")
        settings = replace(settings, dataset=dataset)
    return ZfsAdapter(settings)


def _zip_date_time(ns: int | None) -> tuple[int, int, int, int, int, int]:
    if not ns:
        return (1980, 1, 1, 0, 0, 0)
    try:
        value = time.localtime(ns / 1_000_000_000)
    except (OverflowError, OSError, ValueError):
        return (1980, 1, 1, 0, 0, 0)
    if value.tm_year < 1980:
        return (1980, 1, 1, 0, 0, 0)
    return (value.tm_year, value.tm_mon, value.tm_mday, value.tm_hour, value.tm_min, value.tm_sec)


def _remove_temp_file(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink()


def _db_size(path: Path) -> int:
    total = 0
    for candidate in (path, path.with_name(path.name + "-wal"), path.with_name(path.name + "-shm")):
        with contextlib.suppress(OSError):
            total += candidate.stat().st_size
    return total


def _pending_gc(ledger) -> int:
    return sum(
        1
        for candidate in ledger.list_gc_candidates()
        if candidate.state not in {"DELETED"}
    )

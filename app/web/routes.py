"""HTTP routes for the single-administrator management console."""

from __future__ import annotations

import contextlib
import secrets
import shutil
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, File, Form, Request, UploadFile
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)

from app.errors import (
    AppError,
    NotFoundError,
    ValidationError,
)
from app.web.auth import MIN_PASSWORD_LENGTH
from app.web.routes_helpers import (
    check_csrf,
    client_ip,
    display_path_bytes,
    normalize_ui_path,
    render,
    safe_next,
)
from app.web.services import AppContext, UnavailableContentReader

router = APIRouter()


def context(request: Request) -> AppContext:
    return request.app.state.context


def build_router() -> APIRouter:
    return router


# ---------------------------------------------------------------------------
# Public: setup, login, health
# ---------------------------------------------------------------------------


@router.get("/healthz")
async def healthz() -> JSONResponse:
    return JSONResponse({"ok": True})


@router.get("/setup", response_class=HTMLResponse)
async def setup_page(request: Request):
    auth = request.app.state.auth
    if auth.has_admin():
        return RedirectResponse("/", status_code=303)
    return render(request, "setup.html", error=None)


@router.post("/setup", response_class=HTMLResponse)
async def setup_submit(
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
        return render(request, "setup.html", error=exc.message)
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
async def login_page(request: Request, next: str = "/"):
    return render(request, "login.html", next_path=safe_next(next), error=None)


@router.post("/login", response_class=HTMLResponse)
async def login_submit(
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
async def logout(request: Request, csrf_token: str = Form("")):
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
async def dashboard(request: Request):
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
    quota = None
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
            try:
                status = ctx.repo_remote(record.repo_id).status()
                if status is not None:
                    card["generation"] = status.generation
            except Exception as exc:  # noqa: BLE001 - remote display only
                card["remote_error"] = f"{type(exc).__name__}: {exc}"
        except Exception as exc:  # noqa: BLE001
            card["error"] = f"{type(exc).__name__}: {exc}"
        cards.append(card)
    try:
        quota = ctx.cloud().client.user_info()
    except Exception:  # noqa: BLE001 - optional
        quota = None
    return render(
        request,
        "dashboard.html",
        cards=cards,
        totals=totals,
        latest=latest,
        quota=quota,
        active_jobs=ctx.progress.list(active_only=True),
    )


@router.get("/api/running")
async def api_running(request: Request):
    ctx = context(request)
    return JSONResponse({"jobs": [job.to_dict() for job in ctx.progress.list()]})


@router.get("/api/repos/{repo_id}/status")
async def api_repo_status(request: Request, repo_id: str):
    ctx = context(request)
    try:
        handle = ctx.open_repo(repo_id)
        stats = handle.index.stats()
        return JSONResponse(
            {
                "repo_id": repo_id,
                "stats": stats.__dict__,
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


@router.get("/tasks", response_class=HTMLResponse)
async def tasks_page(request: Request):
    ctx = context(request)
    rows = []
    for record in ctx.registry.list():
        row: dict[str, Any] = {"record": record, "error": "", "snapshots": 0, "last_task": None, "remote_points": 0}
        try:
            handle = ctx.open_repo(record.repo_id)
            row["snapshots"] = handle.index.stats().snapshot_count
            recent = handle.ledger.list_tasks(limit=1)
            row["last_task"] = recent[0] if recent else None
            try:
                status = ctx.repo_remote(record.repo_id).status()
                row["remote_points"] = status.recovery_points if status else 0
            except Exception as exc:  # noqa: BLE001
                row["error"] = f"{type(exc).__name__}: {exc}"
        except Exception as exc:  # noqa: BLE001
            row["error"] = f"{type(exc).__name__}: {exc}"
        rows.append(row)
    return render(request, "tasks.html", rows=rows)


@router.get("/tasks/new", response_class=HTMLResponse)
async def task_new_page(request: Request):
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
    )


@router.post("/tasks/new", response_class=HTMLResponse)
async def task_new_submit(
    request: Request,
    name: str = Form(""),
    dataset: str = Form(...),
    source_subdir: str = Form(""),
    remote_root_id: str = Form(...),
    schedule_cron: str = Form(""),
    schedule_utc_offset_minutes: int = Form(0),
    max_remote_snapshots: str = Form(""),
    full_hash_interval_days: int = Form(30),
    concurrency: int = Form(1),
    split_enabled: str = Form(""),
    pack_small_files_enabled: str = Form(""),
    logical_block_max_bytes: int = Form(0),
    small_file_max_bytes: int = Form(0),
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
        "small_file_max_bytes": small_file_max_bytes,
        "notes": notes,
    }
    try:
        max_snapshots = (
            int(max_remote_snapshots) if max_remote_snapshots.strip() else None
        )
        if max_snapshots is not None and max_snapshots < 1:
            raise ValidationError("max remote snapshots must be positive")
        adapter = _zfs(request)
        environment = adapter.check_environment()
        if not environment.ok:
            raise ValidationError(
                "ZFS is not ready: " + "; ".join(environment.problems)
            )
        dataset_guid = adapter.dataset_guid()
        remote = ctx.storage().get_info(remote_root_id)
        if not remote.is_folder:
            raise ValidationError("remote root id must be a 115 folder")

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
        ledger.set_schedule_utc_offset_minutes(int(schedule_utc_offset_minutes))
        ledger.set_config("split_enabled", split_enabled == "yes")
        ledger.set_config("pack_small_files_enabled", pack_small_files_enabled == "yes")
        if logical_block_max_bytes > 0:
            ledger.set_config("logical_block_max_bytes", int(logical_block_max_bytes))
        if small_file_max_bytes > 0:
            ledger.set_config("small_file_max_bytes", int(small_file_max_bytes))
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
            schedule_utc_offset_minutes=int(schedule_utc_offset_minutes),
            max_remote_snapshots=max_snapshots,
            full_hash_interval_days=int(full_hash_interval_days),
            concurrency=int(concurrency),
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
            error=exc.message,
            form=form,
        )


@router.get("/tasks/{repo_id}", response_class=HTMLResponse)
async def task_detail(request: Request, repo_id: str):
    ctx = context(request)
    record = ctx.registry.get(repo_id)
    handle = ctx.open_repo(repo_id)
    remote_status = None
    remote_error = ""
    try:
        remote_status = ctx.repo_remote(repo_id).status()
    except Exception as exc:  # noqa: BLE001
        remote_error = f"{type(exc).__name__}: {exc}"
    zfs_environment = None
    try:
        zfs_environment = _zfs(request).check_environment()
    except Exception:  # noqa: BLE001
        zfs_environment = None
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
        job=ctx.job_for_repo(repo_id),
    )


@router.post("/tasks/{repo_id}/action")
async def task_action(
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
async def task_settings(
    request: Request,
    repo_id: str,
    schedule_cron: str = Form(""),
    schedule_utc_offset_minutes: int = Form(0),
    max_remote_snapshots: str = Form(""),
    full_hash_interval_days: int = Form(30),
    concurrency: int = Form(1),
    split_enabled: str = Form(""),
    pack_small_files_enabled: str = Form(""),
    logical_block_max_bytes: int = Form(0),
    small_file_max_bytes: int = Form(0),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    record = ctx.registry.get(repo_id)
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
    ctx.registry.update(
        repo_id,
        schedule_cron=schedule_cron.strip(),
        schedule_utc_offset_minutes=int(schedule_utc_offset_minutes),
        max_remote_snapshots=max_snapshots,
        full_hash_interval_days=int(full_hash_interval_days),
        concurrency=int(concurrency),
    )
    handle = ctx.open_repo(repo_id)
    handle.ledger.set_max_remote_snapshots(max_snapshots)
    if schedule_cron.strip():
        handle.ledger.set_schedule_cron(schedule_cron.strip())
    handle.ledger.set_schedule_utc_offset_minutes(int(schedule_utc_offset_minutes))
    handle.ledger.set_config("split_enabled", split_enabled == "yes")
    handle.ledger.set_config("pack_small_files_enabled", pack_small_files_enabled == "yes")
    if logical_block_max_bytes > 0:
        handle.ledger.set_config(
            "logical_block_max_bytes", int(logical_block_max_bytes)
        )
    if small_file_max_bytes > 0:
        handle.ledger.set_config("small_file_max_bytes", int(small_file_max_bytes))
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


@router.post("/tasks/{repo_id}/repair")
async def task_repair(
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
async def running_page(request: Request):
    ctx = context(request)
    return render(request, "running.html", jobs=ctx.progress.list())


# ---------------------------------------------------------------------------
# Snapshots / retention
# ---------------------------------------------------------------------------


@router.get("/snapshots", response_class=HTMLResponse)
async def snapshots_page(request: Request, repo: str = ""):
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
            try:
                service = ctx.repo_remote(selected)
                remote_status = service.status()
                remote_points = service.list_recovery_points()
            except Exception as exc:  # noqa: BLE001
                error = f"{type(exc).__name__}: {exc}"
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
async def snapshot_browse(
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
    limit = 200
    offset = max(0, (int(page) - 1) * limit)
    entries = []
    if q.strip():
        entries = handle.index.search_view(
            snapshot_id, q.strip().encode("utf-8", "surrogateescape"), limit=limit, offset=offset
        )
    else:
        prefix = normalize_ui_path(path)
        entries = handle.index.browse_view(
            snapshot_id, prefix, limit=limit, offset=offset
        )
    content_meta = {}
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
        has_more=len(entries) == limit,
        job=ctx.job_for_repo(repo_id),
    )


@router.get("/snapshots/{repo_id}/compare", response_class=HTMLResponse)
async def snapshot_compare(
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
async def snapshot_retention(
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
async def snapshot_compact(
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
async def snapshot_gc(
    request: Request, repo_id: str, csrf_token: str = Form("")
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    job_id = ctx.collect_garbage(repo_id)
    return RedirectResponse(
        f"/snapshots?repo={repo_id}&msg=gc+scheduled+({job_id})", status_code=303
    )


@router.post("/snapshots/{repo_id}/cleanup-history")
async def snapshot_cleanup_history(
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
async def snapshot_verify(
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
async def restore_page(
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
                raise NotFoundError("snapshot not found")
            if q.strip():
                entries = handle.index.search_view(
                    selected_snapshot, q.strip().encode("utf-8", "surrogateescape")
                )
            elif path.strip() and path != "/":
                entries = handle.index.browse_view(
                    selected_snapshot, normalize_ui_path(path), limit=200
                )
            else:
                entries = handle.index.browse_view(selected_snapshot, b"/", limit=200)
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
    )


@router.post("/restore/control")
async def restore_control(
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
        f"/restore?repo={repo}&msg=restore+{action}+requested", status_code=303
    )


@router.post("/restore/run")
async def restore_run(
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
    return RedirectResponse(
        f"/restore?repo={repo}&snapshot={snapshot}&msg=restore+scheduled+({job_id})",
        status_code=303,
    )


@router.get("/restore/download")
async def restore_download(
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
        raise NotFoundError("file is not present in this snapshot")
    if view.version.entry_type != "FILE":
        raise ValidationError("only regular files can be downloaded")
    content = (
        handle.index.get_content(view.version.content_id)
        if view.version.content_id
        else None
    )
    if view.version.content_id and content is None:
        raise NotFoundError("file content metadata is missing")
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
async def storage_page(request: Request, repo: str = ""):
    ctx = context(request)
    rows = []
    for record in ctx.registry.list():
        row: dict[str, Any] = {"record": record, "error": "", "stats": None, "objects": [], "gc": [], "catalog": None}
        try:
            handle = ctx.open_repo(record.repo_id)
            row["stats"] = handle.index.stats()
            row["objects"] = handle.index.list_objects(limit=10)
            row["gc"] = handle.ledger.list_gc_candidates()
            try:
                row["catalog"] = ctx.repo_remote(record.repo_id).status()
            except Exception as exc:  # noqa: BLE001
                row["catalog_error"] = f"{type(exc).__name__}: {exc}"
        except Exception as exc:  # noqa: BLE001
            row["error"] = f"{type(exc).__name__}: {exc}"
        rows.append(row)
    quota = None
    try:
        quota = ctx.cloud().client.user_info()
    except Exception:  # noqa: BLE001
        quota = None
    disk = None
    try:
        usage = shutil.disk_usage(request.state.settings.paths.data_dir)
        disk = {
            "total": usage.total,
            "used": usage.used,
            "free": usage.free,
        }
    except OSError:
        pass
    return render(
        request,
        "storage.html",
        rows=rows,
        quota=quota,
        disk=disk,
        selected=repo,
        job=ctx.job_for_repo(repo) if repo else None,
    )


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------


@router.get("/settings", response_class=HTMLResponse)
async def settings_page(request: Request):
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
        repo_key_configured=ctx.runtime.repo_key() is not None,
        repos=ctx.registry.list(),
        runtime_settings=ctx.effective_settings(),
        reconcile_job=ctx.job_for_repo("__all__"),
    )


@router.post("/settings/115")
async def settings_115(
    request: Request,
    app_id: str = Form(...),
    app_secret: str = Form(""),
    redirect_uri: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_115(
        app_id=app_id, app_secret=app_secret or None, redirect_uri=redirect_uri
    )
    ctx.audit.record(
        "settings.115.update",
        target=app_id,
        details={"secret_changed": bool(app_secret)},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=115+credentials+updated", status_code=303)


@router.get("/settings/115/authorize")
async def settings_115_authorize(request: Request):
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
async def settings_115_callback(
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
    ctx.audit.record(
        "settings.115.authorize", client_ip=client_ip(request), result="ok"
    )
    response = RedirectResponse("/settings?msg=115+authorized", status_code=303)
    response.delete_cookie("nasb_oauth_state")
    return response


@router.post("/settings/115/import")
async def settings_115_import(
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
    ctx.audit.record(
        "settings.115.import",
        client_ip=client_ip(request),
        details={"source": "external_tokens"},
    )
    return RedirectResponse("/settings?msg=115+tokens+imported", status_code=303)


@router.post("/settings/115/refresh")
async def settings_115_refresh(request: Request, csrf_token: str = Form("")):
    check_csrf(request, csrf_token)
    ctx = context(request)
    settings = ctx.effective_settings()
    from app.cloud115.token import TokenManager

    manager = TokenManager(settings.cloud115)
    try:
        manager.refresh(force=True)
    finally:
        manager.close()
    ctx.audit.record("settings.115.refresh", client_ip=client_ip(request))
    return RedirectResponse("/settings?msg=token+refreshed", status_code=303)


@router.post("/settings/retention")
async def settings_retention(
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
async def settings_reconcile_all(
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
async def settings_web(
    request: Request,
    session_cookie: str = Form("nasb_session"),
    session_ttl_seconds: int = Form(43200),
    login_max_attempts: int = Form(5),
    login_window_seconds: int = Form(900),
    lockout_seconds: int = Form(900),
    secure_cookies: str = Form(""),
    trust_proxy_headers: str = Form(""),
    max_request_bytes: int = Form(2 * 1024 * 1024),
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
    )
    request.app.state.auth.configure(
        session_ttl_seconds=session_ttl_seconds,
        max_login_attempts=login_max_attempts,
        login_window_seconds=login_window_seconds,
        lockout_seconds=lockout_seconds,
    )
    ctx.audit.record(
        "settings.web",
        details={"session_ttl_seconds": session_ttl_seconds, "secure_cookies": secure_cookies == "yes"},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=web+security+settings+updated", status_code=303)


@router.post("/settings/runtime")
async def settings_runtime(
    request: Request,
    buffer_bytes: int = Form(4 * 1024 * 1024),
    upload_queue_max_items: int = Form(64),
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
            "download_concurrency": download_concurrency,
            "log_level": log_level,
        },
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=runtime+settings+updated", status_code=303)


@router.post("/settings/smtp")
async def settings_smtp(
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
async def settings_smtp_test(request: Request, csrf_token: str = Form("")):
    check_csrf(request, csrf_token)
    ctx = context(request)
    if not ctx.alerts.send_test():
        raise ValidationError("SMTP is disabled, incomplete or delivery failed")
    ctx.audit.record("settings.smtp_test", client_ip=client_ip(request))
    return RedirectResponse("/settings?msg=SMTP+test+sent", status_code=303)


@router.post("/settings/alerts")
async def settings_alerts(
    request: Request, webhook_url: str = Form(""), csrf_token: str = Form("")
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    ctx.runtime.save_alerts(webhook_url=webhook_url)
    ctx.alerts.update_webhook(webhook_url)
    ctx.audit.record("settings.alerts", details={"webhook_configured": bool(webhook_url)})
    return RedirectResponse("/settings?msg=alert+settings+updated", status_code=303)


@router.post("/settings/repo-key")
async def settings_repo_key(
    request: Request,
    repo_key_hex: str = Form(""),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    ctx = context(request)
    if repo_key_hex.strip() and confirm != "yes":
        raise ValidationError("setting a repository key requires explicit confirmation")
    ctx.runtime.save_repo_key(repo_key_hex.strip() or None)
    for record in ctx.registry.list():
        ctx.invalidate_repo(record.repo_id)
    ctx.audit.record(
        "settings.repo_key",
        details={"configured": bool(repo_key_hex.strip())},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=repository+key+updated", status_code=303)


@router.post("/settings/recovery/export")
async def settings_recovery_export(
    request: Request,
    repo: str = Form(...),
    passphrase: str = Form(...),
    confirm: str = Form(""),
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if confirm != "yes":
        raise ValidationError("recovery pack export requires explicit confirmation")
    if len(passphrase) < 12:
        raise ValidationError("recovery passphrase must be at least 12 characters")
    ctx = context(request)
    data = ctx.export_recovery_pack(repo, passphrase)
    ctx.audit.record(
        "settings.recovery_export",
        target=repo,
        details={"bytes": len(data)},
        client_ip=client_ip(request),
    )
    return Response(
        data,
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": f'attachment; filename="nasb-recovery-{repo}.nbkey"',
            "Cache-Control": "no-store",
        },
    )


@router.post("/settings/recovery/import")
async def settings_recovery_import(
    request: Request,
    repo: str = Form(...),
    passphrase: str = Form(...),
    confirm: str = Form(""),
    file: UploadFile = File(...),  # noqa: B008
    csrf_token: str = Form(""),
):
    check_csrf(request, csrf_token)
    if confirm != "yes":
        raise ValidationError("recovery pack import requires explicit confirmation")
    if len(passphrase) < 12:
        raise ValidationError("recovery passphrase must be at least 12 characters")
    data = await file.read(1 * 1024 * 1024 + 1)
    if len(data) > 1 * 1024 * 1024:
        raise ValidationError("recovery pack is too large")
    ctx = context(request)
    ctx.import_recovery_pack(repo, data, passphrase)
    ctx.audit.record(
        "settings.recovery_import",
        target=repo,
        details={"bytes": len(data)},
        client_ip=client_ip(request),
    )
    return RedirectResponse("/settings?msg=recovery+pack+imported", status_code=303)


@router.post("/settings/password")
async def settings_password(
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
async def audit_page(request: Request, limit: int = 300):
    entries = request.app.state.audit.tail(limit)
    return render(request, "audit.html", entries=entries)


@router.get("/alerts", response_class=HTMLResponse)
async def alerts_page(request: Request, limit: int = 200):
    ctx = context(request)
    return render(request, "alerts.html", alerts=ctx.alerts.tail(limit))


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


def _zfs(request: Request):
    from app.snapshot.zfs import ZfsAdapter

    return ZfsAdapter(request.state.settings.zfs)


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

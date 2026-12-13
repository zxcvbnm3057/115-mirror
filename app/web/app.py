"""FastAPI application factory for the management console."""

from __future__ import annotations

import asyncio
import hmac
import inspect
import logging
import secrets
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlparse

from anyio import CapacityLimiter, to_thread
from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.concurrency import run_in_threadpool

from app import __version__
from app.config import Settings, load_settings
from app.errors import AppError, describe_error
from app.web.audit import AuditLog
from app.web.auth import AuthStore
from app.web.registry import RepositoryRegistry
from app.web.routes import build_router
from app.web.runtime import RuntimeStore
from app.web.scheduler import BackupScheduler
from app.web.services import (
    AppContext,
    BackupEngine,
    ContentReader,
)

logger = logging.getLogger(__name__)

CSRF_COOKIE = "nasb_csrf"
SESSION_COOKIE_DEFAULT = "nasb_session"
PUBLIC_PATHS = {"/login", "/setup", "/healthz"}


def create_app(
    settings_path: str | Path | None = None,
    *,
    settings: Settings | None = None,
    storage_override: object | None = None,
    backup_engine: BackupEngine | None = None,
    content_reader: ContentReader | None = None,
) -> FastAPI:
    base_settings = settings or load_settings(settings_path)
    base_settings.paths.ensure()
    runtime = RuntimeStore(base_settings.paths.state_dir / "runtime.json")
    effective = runtime.apply(base_settings)
    auth = AuthStore(
        effective.paths.state_dir / "auth.sqlite",
        session_ttl_seconds=effective.web.session_ttl_seconds,
        max_login_attempts=effective.web.login_max_attempts,
        login_window_seconds=effective.web.login_window_seconds,
        lockout_seconds=effective.web.lockout_seconds,
    )
    audit = AuditLog(effective.paths.log_dir / effective.logging.audit_file_name)
    registry = RepositoryRegistry(effective.paths.state_dir / "repositories.json")
    context = AppContext(
        settings=base_settings,
        runtime=runtime,
        registry=registry,
        audit=audit,
        storage_override=storage_override,
        backup_engine=backup_engine,
        content_reader=content_reader,
    )

    scheduler = BackupScheduler(
        context, poll_seconds=effective.web.scheduler_poll_seconds
    )
    web_dir = Path(__file__).resolve().parent
    templates = Jinja2Templates(directory=str(web_dir / "templates"))
    _install_template_helpers(templates, effective.web.display_timezone)
    progress_limiter = CapacityLimiter(4)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        context.quota.start()
        if effective.web.scheduler_enabled:
            scheduler.start()
            threading.Thread(
                target=context.resume_interrupted_backups,
                name="nasb-auto-resume",
                daemon=True,
            ).start()
        try:
            yield
        finally:
            await run_in_threadpool(scheduler.stop)
            await run_in_threadpool(context.close)

    fastapi_kwargs = dict(
        title="NAS 115 Backup Console",
        version=__version__,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    # FastAPI's optional native telemetry middleware is not needed for an
    # offline admin appliance; pass the flag only when the installed version
    # supports it (0.165+).
    if "telemetry" in inspect.signature(FastAPI).parameters:
        fastapi_kwargs["telemetry"] = {
            "tracing": False,
            "metrics": False,
            "logs": False,
        }
    app = FastAPI(**fastapi_kwargs)
    app.state.context = context
    app.state.scheduler = scheduler
    app.state.auth = auth
    app.state.audit = audit
    app.state.registry = registry
    app.state.templates = templates
    app.state.settings = effective

    app.mount("/static", StaticFiles(directory=str(web_dir / "static")), name="static")

    def load_session(request: Request):
        current = context.effective_settings()
        auth.configure(
            session_ttl_seconds=current.web.session_ttl_seconds,
            max_login_attempts=current.web.login_max_attempts,
            login_window_seconds=current.web.login_window_seconds,
            lockout_seconds=current.web.lockout_seconds,
        )
        cookie_name = current.web.session_cookie or SESSION_COOKIE_DEFAULT
        token = request.cookies.get(cookie_name, "")
        session = auth.get_session(token) if token else None
        return current, session, auth.has_admin()

    @app.middleware("http")
    async def gate(request: Request, call_next):
        path = request.url.path
        if path == "/healthz":
            return await call_next(request)
        if path == "/api/running":
            # Keep progress available even when all regular worker slots are occupied.
            current, session, has_admin = await to_thread.run_sync(
                load_session, request, limiter=progress_limiter,
            )
        else:
            current, session, has_admin = await run_in_threadpool(load_session, request)
        request.state.session = session
        request.state.settings = current
        request.state.client_ip = _client_ip(request, current.web.trust_proxy_headers)

        if path == "/api/monitor":
            configured_origin = (current.web.monitor_cors_origin or "*").strip()
            request_origin = request.headers.get("origin", "").strip()
            allowed_origins = {
                item.strip() for item in configured_origin.split(",") if item.strip()
            }
            origin_allowed = (
                configured_origin == "*"
                or not request_origin
                or request_origin in allowed_origins
            )
            if not origin_allowed:
                logger.warning(
                    "monitor API CORS rejected origin=%s path=%s",
                    request_origin or "-",
                    path,
                )
                return JSONResponse(
                    {"error": "origin not allowed", "origin": request_origin},
                    status_code=403,
                    headers={"Vary": "Origin"},
                )
            if configured_origin == "*":
                allow_origin = "*"
            elif request_origin:
                allow_origin = request_origin
            else:
                allow_origin = next(iter(allowed_origins), "")
            cors = {
                "Access-Control-Allow-Origin": allow_origin,
                "Access-Control-Allow-Methods": "GET, OPTIONS",
                "Access-Control-Allow-Headers": "Authorization, Content-Type",
                "Access-Control-Max-Age": "600",
                "Vary": "Origin",
            }
            if request.method == "OPTIONS":
                return Response(status_code=204, headers=cors)
            configured = current.web.monitor_token.strip()
            if not configured:
                return JSONResponse(
                    {"error": "monitor API disabled; set web.monitor_token"},
                    status_code=503,
                    headers=cors,
                )
            supplied = request.headers.get("authorization", "")
            if not hmac.compare_digest(supplied, f"Bearer {configured}"):
                return JSONResponse(
                    {"error": "invalid or missing bearer token"},
                    status_code=401,
                    headers=cors,
                )
            response = await call_next(request)
            for key, value in cors.items():
                response.headers[key] = value
            return response

        csrf_cookie = request.cookies.get(CSRF_COOKIE, "")
        new_cookie = False
        if not csrf_cookie:
            csrf_cookie = secrets.token_urlsafe(24)
            new_cookie = True
        if session is not None:
            csrf_cookie = session.csrf_token
        request.state.csrf = csrf_cookie

        if not has_admin and path not in PUBLIC_PATHS and not path.startswith("/static"):
            return RedirectResponse("/setup", status_code=303)
        if has_admin and path == "/setup":
            return RedirectResponse("/", status_code=303)
        if (
            has_admin
            and path not in PUBLIC_PATHS
            and not path.startswith("/static")
            and session is None
        ):
            if path.startswith("/api/"):
                return JSONResponse({"error": "authentication required"}, status_code=401)
            target = f"/login?next={path}"
            return RedirectResponse(target, status_code=303)
        if path == "/login" and session is not None:
            return RedirectResponse("/", status_code=303)

        response = await call_next(request)
        if new_cookie or (
            session is not None and request.cookies.get(CSRF_COOKIE) != session.csrf_token
        ):
            response.set_cookie(
                CSRF_COOKIE,
                request.state.csrf,
                httponly=False,
                samesite="lax",
                secure=current.web.secure_cookies,
                max_age=current.web.session_ttl_seconds,
            )
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("Referrer-Policy", "same-origin")
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self'; script-src 'self'; "
            "img-src 'self' data:; connect-src 'self' ws: wss:; "
            "object-src 'none'; frame-ancestors 'none'",
        )
        if path.startswith("/api/") or path.startswith("/static/"):
            response.headers.setdefault("Cache-Control", "no-store")
        return response

    @app.exception_handler(AppError)
    async def _app_error(request: Request, exc: AppError):
        if request.url.path.startswith("/api/"):
            return JSONResponse(exc.to_dict(), status_code=exc.http_status)
        message = describe_error(exc).replace("\n", " ")
        referer = request.headers.get("referer", "")
        target = "/"
        if referer:
            parsed = __import__("urllib.parse", fromlist=["urlparse"]).urlparse(referer)
            if parsed.netloc == request.url.netloc and parsed.path:
                target = parsed.path
                if parsed.query:
                    target += "?" + parsed.query
        separator = "&" if "?" in target else "?"
        return RedirectResponse(
            f"{target}{separator}err={_quote(message)}",
            status_code=303,
        )

    @app.websocket("/ws/running")
    async def ws_running(websocket: WebSocket):
        current = context.effective_settings()
        auth.configure(
            session_ttl_seconds=current.web.session_ttl_seconds,
            max_login_attempts=current.web.login_max_attempts,
            login_window_seconds=current.web.login_window_seconds,
            lockout_seconds=current.web.lockout_seconds,
        )
        cookie_name = current.web.session_cookie or SESSION_COOKIE_DEFAULT
        token = websocket.cookies.get(cookie_name, "")
        session = auth.get_session(token) if token else None
        if session is None or not auth.has_admin():
            await websocket.close(code=4401)
            return
        origin = websocket.headers.get("origin", "")
        if origin:
            parsed = urlparse(origin)
            if parsed.netloc and parsed.netloc != websocket.headers.get("host", ""):
                await websocket.close(code=4403)
                return
        await websocket.accept()
        try:
            while True:
                await websocket.send_json(
                    {
                        "jobs": [item.to_dict() for item in context.progress.list()],
                        "sent_at": time.time(),
                    }
                )
                await asyncio.sleep(0.25)
        except (WebSocketDisconnect, RuntimeError):
            return

    app.include_router(build_router())
    return app


def _client_ip(request: Request, trust_proxy: bool) -> str:
    if trust_proxy:
        forwarded = request.headers.get("x-forwarded-for", "")
        if forwarded:
            return forwarded.split(",", 1)[0].strip()
    return request.client.host if request.client else ""


def _quote(value: str) -> str:
    from urllib.parse import quote

    return quote(value[:1000], safe="")


def _install_template_helpers(templates: Jinja2Templates, display_timezone: str = "Asia/Shanghai") -> None:
    import datetime as dt
    from urllib.parse import quote
    from zoneinfo import ZoneInfo

    from app.utils.time import format_duration, ns_to_datetime

    def display_path(value: bytes | str | None) -> str:
        if value is None:
            return ""
        if isinstance(value, str):
            value = value.encode("utf-8", "surrogateescape")
        return value.decode("utf-8", "backslashreplace")

    def sizeformat(value: int | float | None) -> str:
        if value is None:
            return "-"
        number = float(value)
        for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
            if abs(number) < 1024 or unit == "TiB":
                return f"{number:.1f} {unit}" if unit != "B" else f"{int(number)} B"
            number /= 1024
        return f"{number:.1f} TiB"

    def dtformat(value: int | float | None, *, ns: bool = True) -> str:
        if value is None:
            return "-"
        if ns:
            moment = ns_to_datetime(int(value))
        else:
            moment = dt.datetime.fromtimestamp(float(value), tz=dt.UTC)
        if moment is None:
            return "-"
        zone_name = templates.env.globals.get("display_timezone", display_timezone)
        try:
            zone = ZoneInfo(zone_name or "Asia/Shanghai")
        except Exception:  # noqa: BLE001 - invalid configured zone falls back to UTC
            zone = dt.UTC
        return moment.astimezone(zone).strftime("%Y-%m-%d %H:%M:%S %z")

    def duration(value: float | None) -> str:
        return format_duration(value)

    templates.env.filters["display_path"] = display_path
    templates.env.filters["sizeformat"] = sizeformat
    templates.env.filters["dtformat"] = dtformat
    templates.env.filters["duration"] = duration
    templates.env.filters["urlquote"] = lambda value: quote(str(value), safe="")
    templates.env.filters["modeformat"] = lambda value: oct(int(value or 0) & 0o7777)
    templates.env.filters["offsetformat"] = _format_offset
    templates.env.globals["app_version"] = __version__
    templates.env.globals["display_timezone"] = display_timezone


def _format_offset(minutes: int | None) -> str:
    value = int(minutes or 0)
    sign = "+" if value >= 0 else "-"
    value = abs(value)
    return f"UTC{sign}{value // 60:02d}:{value % 60:02d}"

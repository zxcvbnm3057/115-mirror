"""Single-administrator authentication for the web console.

Passwords are stored as PBKDF2-HMAC-SHA256 hashes with a random salt in a
dedicated SQLite database.  Sessions are server-side random tokens (only a
SHA-256 digest is persisted); login failures and lockout are tracked per
username + client address.  The schema allows exactly one administrator.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import os
import secrets
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from app.errors import ConflictError, ValidationError

AUTH_SCHEMA_VERSION = 1
PBKDF2_ITERATIONS = 600_000
MIN_PASSWORD_LENGTH = 8
MAX_PASSWORD_LENGTH = 1024


@dataclass(frozen=True, slots=True)
class SessionInfo:
    token: str
    csrf_token: str
    username: str
    created_at: float
    expires_at: float
    client_ip: str
    user_agent: str


@dataclass(frozen=True, slots=True)
class LoginResult:
    ok: bool
    reason: str = ""
    locked_until: float | None = None
    remaining_attempts: int | None = None
    session: SessionInfo | None = None


def hash_password(
    password: str,
    *,
    salt: bytes | None = None,
    iterations: int = PBKDF2_ITERATIONS,
) -> str:
    if not isinstance(password, str) or len(password) < MIN_PASSWORD_LENGTH:
        raise ValidationError(
            f"password must be at least {MIN_PASSWORD_LENGTH} characters"
        )
    if len(password) > MAX_PASSWORD_LENGTH:
        raise ValidationError("password is too long")
    salt = salt or os.urandom(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt, int(iterations)
    )
    return "pbkdf2_sha256${}${}${}".format(
        int(iterations),
        base64.b64encode(salt).decode("ascii"),
        base64.b64encode(digest).decode("ascii"),
    )


def verify_password(password: str, encoded: str) -> bool:
    try:
        algorithm, iterations, salt_b64, digest_b64 = encoded.split("$", 3)
        if algorithm != "pbkdf2_sha256":
            return False
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(digest_b64)
        actual = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt, int(iterations)
        )
        return hmac.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False


def _token_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class AuthStore:
    def __init__(
        self,
        path: str | Path,
        *,
        session_ttl_seconds: int = 12 * 3600,
        max_login_attempts: int = 5,
        login_window_seconds: int = 900,
        lockout_seconds: int = 900,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.session_ttl_seconds = max(60, int(session_ttl_seconds))
        self.max_login_attempts = max(1, int(max_login_attempts))
        self.login_window_seconds = max(1, int(login_window_seconds))
        self.lockout_seconds = max(0, int(lockout_seconds))
        self._clock = clock
        self._schema()

    def configure(
        self,
        *,
        session_ttl_seconds: int,
        max_login_attempts: int,
        login_window_seconds: int,
        lockout_seconds: int,
    ) -> None:
        self.session_ttl_seconds = max(60, int(session_ttl_seconds))
        self.max_login_attempts = max(1, int(max_login_attempts))
        self.login_window_seconds = max(1, int(login_window_seconds))
        self.lockout_seconds = max(0, int(lockout_seconds))

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path, timeout=10.0, isolation_level=None
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")
        return connection

    def _schema(self) -> None:
        with contextlib.closing(self._connect()) as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS admin_user (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    username TEXT NOT NULL UNIQUE,
                    password_hash TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS sessions (
                    token_hash TEXT PRIMARY KEY,
                    username TEXT NOT NULL,
                    csrf_token TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    last_seen INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL,
                    client_ip TEXT NOT NULL DEFAULT '',
                    user_agent TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS sessions_expires
                    ON sessions(expires_at);
                CREATE TABLE IF NOT EXISTS login_attempts (
                    attempt_key TEXT PRIMARY KEY,
                    failures INTEGER NOT NULL,
                    window_started INTEGER NOT NULL,
                    locked_until INTEGER,
                    updated_at INTEGER NOT NULL
                );
                """
            )
            connection.execute(f"PRAGMA user_version={AUTH_SCHEMA_VERSION}")

    def has_admin(self) -> bool:
        with contextlib.closing(self._connect()) as connection:
            row = connection.execute("SELECT 1 FROM admin_user LIMIT 1").fetchone()
            return row is not None

    def admin_username(self) -> str | None:
        with contextlib.closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT username FROM admin_user LIMIT 1"
            ).fetchone()
            return str(row["username"]) if row else None

    def create_admin(self, username: str, password: str) -> None:
        normalized = _validate_username(username)
        encoded = hash_password(password)
        now = int(self._clock())
        with contextlib.closing(self._connect()) as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")
                if connection.execute(
                    "SELECT 1 FROM admin_user LIMIT 1"
                ).fetchone():
                    raise ConflictError("a single administrator already exists")
                connection.execute(
                    "INSERT INTO admin_user(id, username, password_hash, created_at, updated_at) "
                    "VALUES (1, ?, ?, ?, ?)",
                    (normalized, encoded, now, now),
                )
                connection.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    connection.execute("ROLLBACK")
                raise

    def set_admin_password(self, username: str | None, new_password: str) -> None:
        """Administrative reset (CLI only)."""
        if not new_password:
            raise ValidationError("new password is required")
        encoded = hash_password(new_password)
        now = int(self._clock())
        with contextlib.closing(self._connect()) as connection:
            cursor = connection.execute(
                "UPDATE admin_user SET password_hash = ?, updated_at = ? "
                "WHERE (? IS NULL OR username = ?)",
                (encoded, now, username, username),
            )
            if cursor.rowcount == 0:
                raise ValidationError("administrator not found")
            connection.execute("DELETE FROM sessions")

    def change_password(
        self, username: str, current_password: str, new_password: str
    ) -> None:
        encoded = self._password_hash(username)
        if encoded is None or not verify_password(current_password, encoded):
            raise ValidationError("current password is incorrect")
        self.set_admin_password(username, new_password)

    def _password_hash(self, username: str) -> str | None:
        with contextlib.closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT password_hash FROM admin_user WHERE username = ?",
                (username,),
            ).fetchone()
            return str(row["password_hash"]) if row else None

    def login(
        self,
        username: str,
        password: str,
        *,
        client_ip: str = "",
        user_agent: str = "",
    ) -> LoginResult:
        normalized = (username or "").strip()
        key = _attempt_key(normalized, client_ip)
        now = int(self._clock())
        locked_until = self._locked_until(key, now)
        if locked_until:
            return LoginResult(
                ok=False, reason="locked", locked_until=float(locked_until)
            )
        encoded = self._password_hash(normalized)
        if encoded is None:
            verify_password(password, hash_password("invalid-password"))
            return self._record_failure(key, now)
        if not verify_password(password, encoded):
            return self._record_failure(key, now)
        self._clear_failures(key)
        session = self.create_session(
            normalized, client_ip=client_ip, user_agent=user_agent
        )
        return LoginResult(ok=True, reason="ok", session=session)

    def _record_failure(self, key: str, now: int) -> LoginResult:
        with contextlib.closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT failures, window_started FROM login_attempts "
                "WHERE attempt_key = ?",
                (key,),
            ).fetchone()
            if row is None:
                failures = 1
                window_started = now
            else:
                window_started = int(row["window_started"])
                if now - window_started > self.login_window_seconds:
                    failures = 1
                    window_started = now
                else:
                    failures = int(row["failures"]) + 1
            locked_until = None
            if failures >= self.max_login_attempts:
                locked_until = now + self.lockout_seconds
            connection.execute(
                "INSERT INTO login_attempts(attempt_key, failures, window_started, "
                "locked_until, updated_at) VALUES (?,?,?,?,?) "
                "ON CONFLICT(attempt_key) DO UPDATE SET failures=excluded.failures, "
                "window_started=excluded.window_started, "
                "locked_until=excluded.locked_until, updated_at=excluded.updated_at",
                (key, failures, window_started, locked_until, now),
            )
            connection.execute("COMMIT")
        remaining = max(0, self.max_login_attempts - failures)
        return LoginResult(
            ok=False,
            reason="locked" if locked_until else "invalid",
            locked_until=float(locked_until) if locked_until else None,
            remaining_attempts=remaining,
        )

    def _locked_until(self, key: str, now: int) -> int | None:
        with contextlib.closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT locked_until FROM login_attempts WHERE attempt_key = ?",
                (key,),
            ).fetchone()
        if not row or row["locked_until"] is None:
            return None
        value = int(row["locked_until"])
        if value <= now:
            self._clear_failures(key)
            return None
        return value

    def _clear_failures(self, key: str) -> None:
        with contextlib.closing(self._connect()) as connection:
            connection.execute(
                "DELETE FROM login_attempts WHERE attempt_key = ?", (key,)
            )

    def create_session(
        self, username: str, *, client_ip: str = "", user_agent: str = ""
    ) -> SessionInfo:
        token = secrets.token_urlsafe(32)
        csrf = secrets.token_urlsafe(24)
        now = self._clock()
        expires = now + self.session_ttl_seconds
        with contextlib.closing(self._connect()) as connection:
            connection.execute(
                "DELETE FROM sessions WHERE expires_at <= ?", (int(now),)
            )
            connection.execute(
                "INSERT INTO sessions(token_hash, username, csrf_token, created_at, "
                "last_seen, expires_at, client_ip, user_agent) VALUES (?,?,?,?,?,?,?,?)",
                (
                    _token_digest(token),
                    username,
                    csrf,
                    int(now),
                    int(now),
                    int(expires),
                    (client_ip or "")[:200],
                    (user_agent or "")[:500],
                ),
            )
        return SessionInfo(
            token=token,
            csrf_token=csrf,
            username=username,
            created_at=now,
            expires_at=expires,
            client_ip=client_ip,
            user_agent=user_agent,
        )

    def get_session(self, token: str) -> SessionInfo | None:
        if not token:
            return None
        now = self._clock()
        digest = _token_digest(token)
        with contextlib.closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM sessions WHERE token_hash = ?", (digest,)
            ).fetchone()
            if row is None:
                return None
            if int(row["expires_at"]) <= now:
                connection.execute(
                    "DELETE FROM sessions WHERE token_hash = ?", (digest,)
                )
                return None
            connection.execute(
                "UPDATE sessions SET last_seen = ? WHERE token_hash = ?",
                (int(now), digest),
            )
            return SessionInfo(
                token=token,
                csrf_token=str(row["csrf_token"]),
                username=str(row["username"]),
                created_at=float(row["created_at"]),
                expires_at=float(row["expires_at"]),
                client_ip=str(row["client_ip"]),
                user_agent=str(row["user_agent"]),
            )

    def delete_session(self, token: str) -> None:
        if not token:
            return
        with contextlib.closing(self._connect()) as connection:
            connection.execute(
                "DELETE FROM sessions WHERE token_hash = ?",
                (_token_digest(token),),
            )

    def cleanup_sessions(self) -> int:
        now = int(self._clock())
        with contextlib.closing(self._connect()) as connection:
            cursor = connection.execute(
                "DELETE FROM sessions WHERE expires_at <= ?", (now,)
            )
            return cursor.rowcount

    def active_session_count(self) -> int:
        with contextlib.closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT COUNT(*) AS n FROM sessions WHERE expires_at > ?",
                (int(self._clock()),),
            ).fetchone()
            return int(row["n"]) if row else 0


def _validate_username(username: str) -> str:
    value = (username or "").strip()
    if (
        len(value) < 1
        or len(value) > 64
        or any(ch.isspace() or ch in "/\\:*?\"<>|" for ch in value)
    ):
        raise ValidationError("username must be 1-64 printable characters")
    return value


def _attempt_key(username: str, client_ip: str) -> str:
    return f"{username.lower()}|{client_ip}"

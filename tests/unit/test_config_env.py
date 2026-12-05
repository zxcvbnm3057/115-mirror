from app.config import load_settings


def test_console_env_overrides(monkeypatch, tmp_path):
    monkeypatch.setenv("NASB_WEB_HOST", "0.0.0.0")
    monkeypatch.setenv("NASB_WEB_PORT", "9999")
    monkeypatch.setenv("NASB_WEB_SECURE_COOKIES", "true")
    monkeypatch.setenv("NASB_WEB_TRUST_PROXY_HEADERS", "true")
    monkeypatch.setenv("NASB_WEB_SESSION_COOKIE", "custom_session")
    monkeypatch.setenv("NASB_WEB_SESSION_TTL_SECONDS", "60")
    monkeypatch.setenv("NASB_WEB_LOGIN_MAX_ATTEMPTS", "3")
    monkeypatch.setenv("NASB_WEB_LOCKOUT_SECONDS", "120")
    monkeypatch.setenv("NASB_WEB_SCHEDULER_ENABLED", "false")
    monkeypatch.setenv("NASB_DATA_DIR", str(tmp_path / "data"))
    settings = load_settings()
    assert settings.web.host == "0.0.0.0"
    assert settings.web.port == 9999
    assert settings.web.secure_cookies is True
    assert settings.web.trust_proxy_headers is True
    assert settings.web.session_cookie == "custom_session"
    assert settings.web.session_ttl_seconds == 60
    assert settings.web.login_max_attempts == 3
    assert settings.web.lockout_seconds == 120
    assert settings.web.scheduler_enabled is False
    assert settings.paths.data_dir == tmp_path / "data"

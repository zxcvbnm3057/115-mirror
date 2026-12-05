#!/usr/bin/env python3
"""Real Chromium UI acceptance for the NAS 115 console.

Requires:
  NASB_UI_URL (default http://172.17.0.4:8787)
  NASB_UI_USERNAME (default admin)
  NASB_UI_PASSWORD (test admin password)
  NASB_UI_TOKEN_FILE (optional; defaults to /work/data/secrets/115-tokens.json)
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

URL = os.environ.get("NASB_UI_URL", "http://172.17.0.4:8787").rstrip("/")
USER = os.environ.get("NASB_UI_USERNAME", "admin")
PASSWORD = os.environ.get("NASB_UI_PASSWORD", "")
TOKEN_FILE = Path(
    os.environ.get("NASB_UI_TOKEN_FILE", "/work/data/secrets/115-tokens.json")
)
ARTIFACTS = Path(os.environ.get("NASB_UI_ARTIFACTS", "/work/artifacts"))


def main() -> int:
    if not PASSWORD:
        print("NASB_UI_PASSWORD is required", file=sys.stderr)
        return 2
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(
            executable_path="/usr/bin/chromium",
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        errors: list[str] = []
        page.on(
            "console",
            lambda msg: errors.append(msg.text) if msg.type == "error" else None,
        )
        page.goto(f"{URL}/login", wait_until="domcontentloaded")
        page.fill('input[name="username"]', USER)
        page.fill('input[name="password"]', PASSWORD)
        page.click('button[type="submit"]')
        page.wait_for_url(f"{URL}/", timeout=15000)
        assert "Dashboard" in page.content()
        page.screenshot(path=str(ARTIFACTS / "ui-dashboard.png"), full_page=True)

        checks: list[str] = []
        for label, path, marker in [
            ("Dashboard", "/", "Dashboard"),
            ("备份任务", "/tasks", "备份任务"),
            ("新建任务", "/tasks/new", "新建备份任务"),
            ("运行状态", "/running", "运行"),
            ("快照", "/snapshots", "快照"),
            ("恢复", "/restore", "恢复"),
            ("存储", "/storage", "存储"),
            ("设置", "/settings", "设置"),
            ("审计", "/audit", "审计"),
            ("告警", "/alerts", "告警"),
        ]:
            page.goto(f"{URL}{path}", wait_until="domcontentloaded")
            body = page.content()
            assert marker in body, (label, page.url)
            assert "Internal Server Error" not in body
            checks.append(label)
            if path == "/settings":
                page.screenshot(path=str(ARTIFACTS / "ui-settings.png"), full_page=True)

        # Real browser form interaction: import the externally obtained tokens.
        tokens = json.loads(TOKEN_FILE.read_text())
        page.goto(f"{URL}/settings", wait_until="domcontentloaded")
        page.fill('form[action="/settings/115/import"] input[name="access_token"]', tokens["access_token"])
        page.fill('form[action="/settings/115/import"] input[name="refresh_token"]', tokens["refresh_token"])
        page.click('form[action="/settings/115/import"] button[type="submit"]')
        page.wait_for_url(f"{URL}/settings**", timeout=15000)
        body = page.content()
        assert "tokens+imported" in page.url or "已授权" in body, page.url
        checks.append("115 token 导入")

        # Web security form round-trip through the browser.
        page.fill('form[action="/settings/web"] input[name="session_cookie"]', "nasb_session")
        page.fill('form[action="/settings/web"] input[name="session_ttl_seconds"]', "43200")
        page.fill('form[action="/settings/web"] input[name="login_max_attempts"]', "5")
        page.fill('form[action="/settings/web"] input[name="login_window_seconds"]', "900")
        page.fill('form[action="/settings/web"] input[name="lockout_seconds"]', "900")
        page.fill('form[action="/settings/web"] input[name="max_request_bytes"]', "2097152")
        page.click('form[action="/settings/web"] button[type="submit"]')
        page.wait_for_url(f"{URL}/settings**", timeout=15000)
        assert "Web 安全设置" in page.content() or "web security" in page.url
        checks.append("Web 安全设置")

        # Logout must return to login, and the browser must not keep the session.
        page.click('form[action="/logout"] button[type="submit"]')
        page.wait_for_url(f"{URL}/login**", timeout=15000)
        assert page.locator('input[name="username"]').count() == 1
        checks.append("退出登录")
        page.screenshot(path=str(ARTIFACTS / "ui-logout.png"), full_page=True)

        browser.close()
        print(json.dumps({"ok": True, "checks": checks, "console_errors": errors}, indent=2))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())

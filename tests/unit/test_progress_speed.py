from __future__ import annotations

import pytest

from app.web.services import ProgressRegistry


def test_progress_reports_rate_and_eta(monkeypatch):
    ticks = iter([100.0, 101.0, 102.0])
    monkeypatch.setattr("app.web.services.time.time", lambda: next(ticks))
    registry = ProgressRegistry()
    job_id = registry.start(repo_id="repo", kind="backup")
    registry.update(job_id, done=100, total=1000)
    first = registry.get(job_id).to_dict()
    assert first["rate_bps"] == 100.0
    assert first["eta_seconds"] == 9.0

    registry.update(job_id, done=300, total=1000)
    second = registry.get(job_id).to_dict()
    assert second["rate_bps"] == 130.0
    assert second["eta_seconds"] == pytest.approx(5.4, abs=0.1)


def test_paused_progress_clears_rate_and_finish_is_zero(monkeypatch):
    ticks = iter([100.0, 101.0, 102.0, 103.0])
    monkeypatch.setattr("app.web.services.time.time", lambda: next(ticks))
    registry = ProgressRegistry()
    job_id = registry.start(repo_id="repo", kind="restore")
    registry.update(job_id, done=10, total=100)
    registry.update(job_id, phase="PAUSED")
    paused = registry.get(job_id).to_dict()
    assert paused["rate_bps"] == 0.0
    assert paused["eta_seconds"] is None

    registry.finish(job_id)
    done = registry.get(job_id).to_dict()
    assert done["rate_bps"] == 0.0
    assert done["eta_seconds"] == 0.0

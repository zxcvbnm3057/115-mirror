import json

from app.web.alerts import AlertService


def _entry(ts, event, severity, message, repo="repo-1", details=None):
    return {
        "ts_ns": ts,
        "event": event,
        "severity": severity,
        "repo_id": repo,
        "message": message,
        "details": details or {},
    }


def test_alert_search_groups_and_filters(tmp_path):
    path = tmp_path / "alerts.jsonl"
    rows = [
        _entry(1_000, "BACKUP_FAILED", "ERROR", "disk full", details={"code": "E1"}),
        _entry(2_000, "BACKUP_FAILED", "ERROR", "disk full", details={"code": "E2"}),
        _entry(3_000, "SCHEDULE_INVALID", "WARNING", "bad cron"),
        _entry(4_000, "BACKUP_COMPLETED", "INFO", "done", repo="repo-2"),
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    service = AlertService(path)

    result = service.search()
    assert result["summary"]["total"] == 4
    assert result["summary"]["attention"] == 3
    assert result["summary"]["ERROR"] == 2
    assert result["total_groups"] == 2
    assert result["total_entries"] == 3
    failure = next(item for item in result["items"] if item["event"] == "BACKUP_FAILED")
    assert failure["count"] == 2
    assert failure["first_ts_ns"] == 1_000
    assert failure["last_ts_ns"] == 2_000
    assert failure["details"] == {"code": "E2"}

    all_items = service.search(severity="all")
    assert all_items["total_groups"] == 3
    assert all_items["summary"]["INFO"] == 1

    filtered = service.search(severity="all", event="BACKUP_COMPLETED")
    assert filtered["total_groups"] == 1
    assert filtered["items"][0]["repo_id"] == "repo-2"

    searched = service.search(severity="all", q="disk")
    assert searched["total_entries"] == 2
    assert searched["total_groups"] == 1

    paged = service.search(severity="all", page=2, per_page=2)
    assert paged["pages"] == 2
    assert paged["page"] == 2
    assert len(paged["items"]) == 1

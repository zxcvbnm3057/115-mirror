# 只读监控 API（外部 UI）

`GET /api/monitor` 是给外部看板/监控系统使用的只读聚合接口，不依赖管理员密码登录，使用独立 Bearer Token。接口不修改任何状态。

## 鉴权

- 请求头：`Authorization: Bearer <monitor_token>`
- Token 配置：`/config/config.toml` 的 `[web] monitor_token`，或环境变量 `NASB_WEB_MONITOR_TOKEN`
- 未配置 Token 返回 503；缺失/错误返回 401；只支持 GET（POST 返回 405）
- 查看当前 Token（不要提交到公开仓库）：

```bash
grep '^monitor_token' /config/config.toml
```

- 生成/轮换：替换该值后重启服务；客户端同步更新。

## CORS

- `[web] monitor_cors_origin`，默认 `*`；可填逗号分隔的多个 origin
- 预检 `OPTIONS /api/monitor` 返回 204，允许 `Authorization, Content-Type`
- 若外部 UI 与 API 不同源，浏览器需要此头；生产建议改成具体 origin
- 不在白名单的 Origin 返回 403，并在服务日志打印
  `monitor API CORS rejected origin=<origin> path=/api/monitor`，便于把实际来源加入白名单

## 示例

```bash
TOKEN=$(grep '^monitor_token' /config/config.toml | cut -d= -f2- | tr -d ' "')
curl -s -H "Authorization: Bearer $TOKEN" http://192.168.137.70:8787/api/monitor | jq .
```

## 返回结构

```json
{
  "generated_at": "2026-12-12T05:43:20Z",
  "generated_at_epoch": 1797054200.0,
  "version": "0.1.0",
  "jobs": [
    {
      "job_id": "…", "repo_id": "…", "kind": "backup|restore|compact|gc|verify",
      "phase": "SCANNING|UPLOADING|PUBLISHING|RESTORING|PAUSED|COMPLETED|…",
      "status": "RUNNING|COMPLETED|FAILED|CANCELLED|BLOCKED",
      "message": "…", "done": 0, "total": 0,
      "started_at": 0.0, "updated_at": 0.0, "finished_at": null,
      "error": "", "metrics": {},
      "rate_bps": 0.0, "eta_seconds": null
    }
  ],
  "tasks": [
    {
      "repo_id": "…", "task_id": "…", "name": "…", "dataset": "app/test",
      "source_subdir": "", "status": "ACTIVE|DISABLED|RETIRED",
      "last_status": "COMPLETED|FAILED|…", "last_error": "",
      "last_backup_at_ns": 0,
      "remote_root_id": "…", "remote_root_name": "…",
      "max_remote_snapshots": null,
      "stats": {"snapshot_count": 2, "object_count": 0, "object_bytes": 0, "path_count": 0},
      "latest_snapshot": {"snapshot_id": "…", "commit_order": 2, "type": "INCREMENTAL", "source_created_at_ns": 0},
      "remote": {"generation": 2, "commit_id": "…", "catalog_sha1": "…", "recovery_points": 2, "max_remote_snapshots": null},
      "error": ""
    }
  ],
  "cloud_115": {
    "quota": {
      "state": "ready|busy|rate_limited|unavailable|pending",
      "checked_at": 0.0, "updated_at": 0.0,
      "account": {"user_id": "…", "user_name": "…", "total_bytes": 0, "used_bytes": 0, "remain_bytes": 0,
                  "vip_level": "…", "vip_expire": 0, "has_tp_rights": true}
    },
    "requests": {"rate_limit_events": 0, "retry_events": 0, "queued_tickets": 0,
                 "cooldown_remaining_seconds": 0.0, "last_rate_limit": null},
    "limits": {"account_concurrency": 2, "download_concurrency": 2, "api_oss_fifo_concurrency": 1}
  },
  "alerts": [{"ts_ns": 0, "event": "…", "severity": "…", "repo_id": "…", "message": "…", "details": {}}]
}
```

## 速率与预计时间

- `rate_bps`：当前任务速率，字节/秒。`kind=backup` 时是上传速率，`kind=restore` 时是下载速率。
- `eta_seconds`：预计剩余秒数；数据不足、暂停或已完成时可能为 `null` 或 `0`。
- 两者由服务端滑动平均计算，UI 的“运行状态”页和本接口使用同一份字段；轮询间隔建议 1–2 秒。

## 轮询建议

- 进度：1–5 秒轮询即可；`jobs` 是内存态，服务重启后清空。
- 115 状态：`cloud_115.quota` 来自后台 30 秒配额缓存，`requests.cooldown_remaining_seconds` 是当前账号冷却；**不要高频请求触发额外 115 调用**，本接口不会主动访问 115。
- 外部 UI 用 `repo_id` 关联 `jobs` 与 `tasks`；`tasks[].remote` 是本地已提交记录，不代表 115 实时状态。
- 历史完成记录：用 `jobs`（内存最近 100 条）或 `/alerts` 页面/告警 JSONL；本接口的 `alerts` 返回最近 20 条。

## Home Assistant

仓库内有配套的只读 custom component：`homeassistant/custom_components/nasbackup_monitor`。它使用 `urlbase`（host + port）和 Bearer Token 配置，将 `tasks`、`jobs`、`cloud_115` 映射为实体，并提供基于 `custom:auto-entities` 和 Mushroom 的告警卡片示例。安装和实体说明见 [homeassistant/README.md](../homeassistant/README.md)。

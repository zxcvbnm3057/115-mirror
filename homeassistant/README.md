# Home Assistant 只读监控集成

`nasbackup_monitor` 是 Home Assistant 的自定义集成（custom component），轮询 NAS 115 Backup 的只读监控接口 `GET /api/monitor`，把同步任务、运行中作业和 115 状态映射为实体。它不需要管理员密码，不能修改服务端状态，只使用独立的 Bearer Token。

- 组件目录：[`custom_components/nasbackup_monitor`](../custom_components/nasbackup_monitor)
- 告警卡片示例：[`examples/nasbackup_alerts_card.yaml`](examples/nasbackup_alerts_card.yaml)
- 监控接口说明：[`../docs/MONITOR_API.md`](../docs/MONITOR_API.md)

## 安装

### 通过 HACS（推荐）

仓库根目录已经包含 HACS 集成所需的 `custom_components/nasbackup_monitor`，HACS 只会安装这个目录，不会影响仓库里的后端服务。

1. 在 HACS 中打开 **集成** 页面。
2. 右上角三个点 → **自定义仓库**，添加：

   ```text
   https://github.com/zxcvbnm3057/115-mirror
   ```

   类别选择 **Integration**。
3. 在 HACS 中搜索 **NAS 115 Backup Monitor**，点击 **下载**。
4. 重启 Home Assistant。
5. 打开 **设置 → 设备与服务 → 添加集成**，搜索 **NAS 115 Backup Monitor**。
6. 填写服务地址和监控 Token，提交后集成会立即请求一次 `/api/monitor` 验证配置。

如果 HACS 提示没有 Release：本仓库没有发布 Release 时，HACS 会使用默认分支的文件，仍可正常安装和更新。集成清单版本为 `1.0.0`。

### 手动安装

不使用 HACS 时，把 `custom_components/nasbackup_monitor` 整个目录复制到 Home Assistant 配置目录的 `custom_components/` 下，然后重启：

```bash
cp -r custom_components/nasbackup_monitor \
  /path/to/homeassistant/config/custom_components/
```

## 配置参数

| 参数 | 说明 | 示例 |
| --- | --- | --- |
| `urlbase` | Web 控制台地址，host + port，可带 `http://` 或 `https://`；不带协议时默认 `http://`；末尾 `/` 会被去掉 | `http://192.168.137.70:8787` |
| `token` | 服务端 `[web] monitor_token` 或环境变量 `NASB_WEB_MONITOR_TOKEN` 的值 | `a-long-random-token` |

Token 获取方式：

```bash
grep '^monitor_token' /config/config.toml
```

不要把这个 Token 提交到公开仓库。Token 轮换或服务地址变化时，在集成卡片上点击 **重新配置** 即可，不需要删除条目；重新配置时 Token 留空表示保持原值。

集成固定每 **5 秒** 轮询一次，与监控文档建议的 1–5 秒范围一致。它和 Web 控制台运行状态页使用同一份服务端字段，不会主动访问 115。

## 实体

所有实体都属于同一个服务设备（设备名形如 `NAS 115 Backup (192.168.137.70:8787)`）。任务实体在首次发现任务时动态创建；之后新增的任务会自动出现。

| 实体 | 状态 / 用途 |
| --- | --- |
| `binary_sensor.nasbackup_monitor_online` | 最近一次轮询是否成功；离线时保留最后一次成功数据，属性里带 `monitor_error`、`last_success`、`stale` |
| `sensor.nasbackup_task_<slug>` | 每个同步任务的 `last_status`，通常是 `COMPLETED`、`FAILED`、`CANCELLED` 等；告警卡片按 `FAILED` 过滤 |
| `sensor.nasbackup_active_jobs` | 当前 `RUNNING` / `PAUSED` / `BLOCKED` 作业数量，属性 `jobs` 包含进度、速率和 ETA |
| `sensor.nasbackup_failed_tasks` | 最近一次备份为 `FAILED` 的任务数量，属性 `tasks` 是失败任务摘要 |
| `sensor.nasbackup_last_success` | 最近一次成功轮询的时间（时间戳实体，诊断类） |
| `sensor.nasbackup_api_version` | 服务端 `/api/monitor` 返回的版本（诊断类） |
| `sensor.nasbackup_115_quota` | 115 配额缓存状态，如 `ready`、`busy`、`rate_limited`；属性带账号信息 |
| `sensor.nasbackup_115_remaining` | 115 剩余空间（字节，Home Assistant 会自动换算单位） |
| `sensor.nasbackup_115_cooldown` | 当前 115 账号冷却秒数，无冷却时为 `0` |

任务实体的关键属性：

| 属性 | 内容 |
| --- | --- |
| `task_name` / `repo_id` / `task_id` | 任务标识，`repo_id` 可用于关联 `jobs` |
| `dataset` / `source_subdir` | 源数据集和子目录 |
| `task_status` | 任务本身的 `ACTIVE` / `DISABLED` / `RETIRED` 等状态 |
| `last_status` / `last_error` | 最近一次备份结果和错误 |
| `last_backup_at` | 最近备份时间（ISO 8601），无记录时为 `null` |
| `stats` / `latest_snapshot` / `remote` | 快照数量、最近快照和远端提交信息 |
| `latest_job` | 该仓库最近作业的进度、速率、ETA 和错误；运行中优先 |
| `online` / `stale` / `monitor_error` | 当前 API 状态；离线时实体保留最后一次数据 |

实体 ID 由 Home Assistant 根据任务名生成（`NasBackup Task <任务名>` → `sensor.nasbackup_task_<slug>`）。如果两个任务同名，第二个实体会自动加 `_2` 后缀；建议在 Home Assistant 里重命名，或让任务名保持唯一。任务被删除后，旧实体不会自动删除，但会变为不可用，可在实体注册表中手动清理。

## 告警卡片示例

示例见 [`examples/nasbackup_alerts_card.yaml`](examples/nasbackup_alerts_card.yaml)，结构与你给出的 TrueNAS 卡片一致：

- `custom:auto-entities` 用 `sensor.nasbackup_task_*` + `state: FAILED` 自动收集失败任务；
- `custom:mushroom-template-card` 显示任务名、数据集、错误和上次成功时间；
- conditional 卡片在监控离线或 115 冷却时显示提醒，离线卡片会显示 `monitor_error`。

在 HACS 中安装以下前端资源后，把示例 YAML 粘贴到仪表盘的“手动”卡片编辑器：

- [auto-entities](https://github.com/thomasloven/lovelace-auto-entities)
- [Mushroom](https://github.com/piitaya/lovelace-mushroom)

如果你希望同时显示运行中的任务，可以再添加一个卡片：

```yaml
type: conditional
conditions:
  - condition: numeric_state
    entity: sensor.nasbackup_active_jobs
    above: 0
card:
  type: custom:mushroom-template-card
  primary: >-
    {{ state_attr('sensor.nasbackup_active_jobs', 'jobs') | length }} 个同步任务进行中
  secondary: >-
    {% set jobs = state_attr('sensor.nasbackup_active_jobs', 'jobs') or [] %}
    {%- for job in jobs -%}
      {{ job.kind }} {{ job.phase }}{% if job.progress_percent is not none %} {{ job.progress_percent }}%{% endif %}
      {%- if not loop.last %} · {% endif %}
    {%- endfor %}
  icon: mdi:cloud-sync
  icon_color: blue
  layout: horizontal
  fill_container: true
  tap_action:
    action: none
```

## 行为与边界

- 只调用 `GET /api/monitor`；不会写入任何状态，也不会触发额外的 115 请求。
- 服务端未配置 `monitor_token` 时返回 `503`，集成配置会提示“监控 API 未启用”；已配置的集成则把在线实体置为 `off`。
- Token 错误或缺失时返回 `401`；重新配置可修复。403 也会按认证失败处理。
- 网络错误、超时、非 200 响应不会让实体整体变成 `unavailable`，而是把在线实体置为 `off`，任务实体继续显示最后一次成功数据并带 `stale: true`。这样可以保持“离线”告警可见。
- 首次轮询失败时没有历史任务数据，因此只创建服务级实体；API 恢复后任务实体会自动补齐。
- `jobs` 是服务端内存态，服务重启后清空；这是监控接口本身的语义。

## 故障排查

先在 Home Assistant 主机上验证接口：

```bash
curl -s -H "Authorization: Bearer $TOKEN" \
  http://192.168.137.70:8787/api/monitor | head
```

- curl 返回 `401`：检查 Token 是否复制完整，注意不要带多余引号或空格。
- curl 返回 `503`：服务端没有配置 `web.monitor_token`。
- curl 能通但集成报 `cannot_connect`：检查 Home Assistant 容器到 NAS 的 DNS/防火墙，以及 `urlbase` 是否写成了容器内不可达的地址。
- Home Assistant 与 NAS 在同一台机器时，不要填 `127.0.0.1`；Home Assistant 容器里的回环地址不是宿主机的回环地址，请填宿主机 LAN IP 或可解析的服务名。
- Token 轮换后报警：在集成上执行“重新配置”，填入新 Token。
- 下载集成诊断（集成 → 三个点 → 下载诊断）可查看最近一次轮询结果；Token 会被脱敏。

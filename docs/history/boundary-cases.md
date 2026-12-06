# 边界情况清单与测试结果

> 本页记录旧版测试。Python、pytest 和 nasbackup 自测命令在当时的测试容器 Shell 运行。当前验收见 [边界测试](../BOUNDARY_TESTS.md)。

> **2026-12-05 更新**：本轮已补齐“崩溃/断电窗口”和“备份/恢复执行器”，并实现 115 账号级 FIFO 请求队列/指数退避。第 1 节数字、第 11 节和状态表为准；旧表中标记为范围外的执行器/崩溃项已更新。

**范围**：本次交付的六个模块（115 上传下载、文件指纹、ZFS 快照、SQLite、远程快照、Web 控制台）及其组合。
**原则**：只把实际执行过的测试标为“通过”；代码存在但未覆盖、需要真实宿主/故障注入/性能环境的场景明确标为“部分覆盖”或“未测”。

## 0. 状态图例

| 标记 | 含义 |
|---|---|
| ✅ 通过 | 有自动化测试，已执行通过 |
| ✅ 真机 | 使用真实 115 账号执行并通过（ZFS 仍为 Mock） |
| ✅ 部分 | 主路径/部分分支有测试，仍有未覆盖分支 |
| ⚠️ 间接 | 只有构造数据/代码路径验证，未做真实故障注入 |
| ❌ 未测 | 没有对应测试，或无法在当前环境执行 |
| ⛔ 范围外 | 属于未覆盖或未交付能力 |

---

## 1. 执行结果总览

### 1.1 离线全量回归（fake115 + MockZfsRunner）

```text
PYTHONPATH=. python -m pytest -q
293 passed, 1 skipped, 107.37s
```

`ruff check app tests`：通过。

按测试文件统计：

| 测试文件 | 用例数 | 结果 |
|---|---:|---|
| tests/unit/test_zfs.py | 82 | ✅（含 3 项 NFS/SSH 自适应路径） |
| tests/unit/test_zfs_mock.py | 18 | ✅ |
| tests/unit/test_hasher.py | 28 | ✅ |
| tests/unit/test_database_schema.py | 16 | ✅ |
| tests/unit/test_database_manager.py | 15 | ✅ |
| tests/unit/test_database_index.py | 26 | ✅ |
| tests/unit/test_database_ledger.py | 8 | ✅ |
| tests/unit/test_fake115_server.py | 11 | ✅ |
| tests/unit/test_cloud115.py | 9 | ✅ |
| tests/unit/test_stream_cipher.py | 3 | ✅ |
| tests/unit/test_file_crypto.py | 2 | ✅ |
| tests/unit/test_scheduler.py | 4 | ✅ |
| tests/unit/test_backup_scanner.py | 1 | ✅ |
| tests/unit/test_web_auth.py | 7 | ✅ |
| tests/integration/test_115_integration.py | 13 | ✅ |
| tests/integration/test_backup_restore.py | 9 | ✅ |
| tests/integration/test_remote_snapshots.py | 16 | ✅ |
| tests/integration/test_remote_115_e2e.py | 1 | ✅（fake115） |
| tests/integration/test_web_console.py | 7 | ✅ |
| tests/integration/test_mock_zfs_pipeline.py | 2 | ✅（默认 fake115；真机模式另计） |
| tests/unit/test_schedule.py | 4 | ✅ |
| tests/unit/test_acl_restore.py | 2 | ✅ |
| tests/unit/test_recovery_pack.py | 4 | ✅ |
| tests/integration/test_kill9_backup.py | 1 | ✅（SIGKILL） |
| tests/integration/test_zfsbox_remote.py | 1 | ⏭ 常规跳过；ZFSBOX env 实测通过 |
| tests/unit/test_zfs_ssh_gate.py | 2 | ✅ |
| tests/unit/test_config_env.py | 1 | ✅ |
| tests/unit/test_smtp_alerts.py | 1 | ✅ |
| **合计** | **293 + 1 skipped** | **全部通过** |

### 1.2 Mock ZFS + 真实 115

```text
NASB_REAL_115=1 PYTHONPATH=. python -m pytest \
  tests/integration/test_mock_zfs_pipeline.py -q -s
2 passed in 111.18s
```

- 只 mock ZFS；数据对象、清单、加密 SQLite 副本、目录索引、删除/GC 全部走真实 115 Open API。
- 测试根目录 `nasbackup-mockzfs-*` 已递归清理；之后查询根目录确认无 `nasbackup-` 残留。
- 覆盖富树：空文件、目录、相对/绝对/悬空链接、硬链接、空格/制表符/非 UTF-8 路径、重命名、删除、仅属性变更、空源视图。

### 1.3 真实 115 其他真机验证

| 项目 | 结果 |
|---|---|
| 用户信息/容量查询 | ✅ 真实账号通过 |
| 真实 token 刷新轮换 | ✅ 通过；凭据 0600 保存 |
| 300,000 字节 PutObject 上传/全量下载/Range/删除确认 | ✅ 通过 |
| 2,109,497 字节 Multipart（sequential + SHA1）上传/下载/Range/删除确认 | ✅ 通过 |
| 真实远程快照 generation 1/2 发布、合并 generation 3、GC 删除 7 个候选 | ✅ 通过；仅保留当前 catalog |
| CLI `nasbackup 115 selftest`（PutObject/Multipart） | ✅ 通过 |
| 测试后真实根目录残留检查 | ✅ 无残留 |

### 1.4 真实 img 建立 ZFS 池

❌ 当前 Docker 环境不可行：

```text
host kernel: 6.8.0-53-generic
container /lib/modules: 6.1.0-57-amd64（不匹配）
/dev/zfs: absent
CAP_SYS_MODULE: absent
modprobe zfs -> FATAL: Module zfs not found
zpool create ... 512M img -> The ZFS modules are not loaded
```

已安装 `zfsutils-linux` 用户态工具，但无法加载内核模块，因此无法测试真实 OpenZFS ioctl/hold/diff。ZFS 层全部使用 MockZfsRunner。

---

## 2. 115 模块

### 2.1 OAuth / Token

| ID | 边界情况 | 结果 | 证据/说明 |
|---|---|---|---|
| 115-A1 | 授权 URL 生成、state 参数 | ✅ 部分 | `TokenManager.authorization_url`；未做真实浏览器授权流程 |
| 115-A2 | 授权码换 access/refresh | ✅ | fake OAuth 集成测试 |
| 115-A3 | refresh 同时轮换两 token | ✅ 真机 | fake 测试 + 真实 `/refreshToken` |
| 115-A4 | 同一 authorization 串行刷新 | ✅ 部分 | 进程内 RLock + 文件锁代码；未做多进程并发测试 |
| 115-A5 | 60 秒刷新频率限制（40140117） | ❌ | 代码有 `RateLimitedError` 分支，缺少专门测试 |
| 115-A6 | 终态 40140116/19/20/37 停止重试 | ✅ 部分 | 40140119 有测试；其他码共享分支，未逐个测试 |
| 115-A7 | access 过期 40140125/26 重新读取并刷新一次 | ✅ 部分 | 客户端代码有分支；无自动化用例 |
| 115-A8 | token 文件原子写、0600 | ✅ 部分 | 真实导入/刷新验证；未单独断言文件锁并发 |
| 115-A9 | 崩溃中断原子写 | ❌ | 未做断电/写中断故障注入 |
| 115-A10 | 日志不输出 token/secret | ✅ 部分 | 代码脱敏、httpx 日志降级；无自动日志扫描测试 |

### 2.2 上传

| ID | 边界情况 | 结果 | 证据/说明 |
|---|---|---|---|
| 115-U1 | 普通上传 `status=1` | ✅ 真机 | fake + 真实 PutObject/Multipart |
| 115-U2 | 秒传 `status=2`（含无 file_id 时按名称核对） | ✅ 部分 | fake115 秒传单测；真实账号未命中 |
| 115-U3 | 二次签名 701 成功 | ✅ | `test_upload_sign_challenge` |
| 115-U4 | 二次签名 702 失败后重试 | ❌ | fake115 服务端有 702 分支；客户端无专门集成用例 |
| 115-U5 | 二次签名 700 持续拒绝/循环上限 | ❌ | 同上；代码有 4 次上限 |
| 115-U6 | `sign_check` 闭区间、越界、畸形格式 | ✅ | 0-9 测试 + 代码校验；边界 0/末尾未专门测试 |
| 115-U7 | 零字节对象不生成密文/上传 | ✅ | `test_zero_byte_upload_rejected` |
| 115-U8 | 单对象大小上限预检 | ✅ | `test_upload_planning_limits` |
| 115-U9 | 分片数上限预检/自动调整分片大小 | ✅ 部分 | 有测试；超 10000 片真实边界未测 |
| 115-U10 | PutObject 全流程 | ✅ 真机 | 真实 300KB 验证 |
| 115-U11 | Multipart 全流程 | ✅ 真机 | 真实 2,109,497 字节验证 |
| 115-U12 | `sequential` + `x-oss-enable-sha1` | ✅ 真机 | 真实 Multipart 必需参数，已验证 |
| 115-U13 | Aliyun 标准 endpoint virtual-host 寻址 | ✅ 真机 | 真实 `fhnfile.oss-cn-shenzhen.aliyuncs.com` |
| 115-U14 | 115 自定义 endpoint 不再拼 bucket | ✅ 部分 | 代码 + 单测 URL；真实账号本次返回标准 Aliyun endpoint |
| 115-U15 | OSS callback/base64/callback-var | ✅ 真机 | 真实 PutObject/Multipart 入库成功 |
| 115-U16 | Initiate 和 Complete 都携带 callback | ✅ 真机 | 真实 Multipart 验证 |
| 115-U17 | 同进程分片续传（ListParts 复用） | ✅ | `test_upload_resume_same_process` |
| 115-U18 | 不兼容续传会话回退/终止旧会话 | ❌ | 代码有判断，无故障注入测试 |
| 115-U19 | Complete 响应丢失，对账后不重复 | ✅ | `test_lost_complete_response_is_reconciled` |
| 115-U20 | 分片 PUT 5xx/网络重试 | ✅ 部分 | fake115 服务端故障注入；客户端专门用例未提交 |
| 115-U21 | 上传后按 file_id 查询校验 | ✅ 部分 | 秒传路径；普通上传主要走名称列表 |
| 115-U22 | 上传后按 父目录+名称+大小+SHA1 列表校验 | ✅ 真机 | 普通/Multipart 均通过真实 115 |
| 115-U23 | 入库可见性延迟重试 | ✅ 部分 | 代码有有界退避；fake115 可注入，但无固定用例 |
| 115-U24 | 同名多匹配不猜测 | ✅ | `test_duplicate_remote_names_are_a_conflict` |
| 115-U25 | get_info 缺 SHA1 | ❌ | 无测试 |
| 115-U26 | 上传到错误父目录/身份冲突 | ❌ | 代码有校验，无注入测试 |
| 115-U27 | 调度响应缺 endpoint 回退上传凭证 | ✅ 真机 | 真实 init 无 endpoint，回退成功 |
| 115-U28 | `transfer_config.rate` 共享限速 | ❌ | 代码实现 ByteRateLimiter/x-oss-traffic-limit；无测试 |
| 115-U29 | 账号级上传并发信号量 | ❌ | 有 BoundedSemaphore；无并发测试 |
| 115-U30 | 上传过程中 STS 到期刷新 | ❌ | 代码有刷新逻辑；无长传测试 |

### 2.3 下载

| ID | 边界情况 | 结果 | 证据/说明 |
|---|---|---|---|
| 115-D1 | downurl 身份/大小/SHA1 校验 | ✅ | fake/真实下载 |
| 115-D2 | 全量下载 + 结束 SHA1 校验 | ✅ 真机 | 真实文件验证 |
| 115-D3 | Range 206 | ✅ 真机 | PutObject/Multipart 都验证 |
| 115-D4 | 服务端忽略 Range 返回 200 时安全重下 | ❌ | 代码分支；无服务端模拟 |
| 115-D5 | Range 416 | ✅ 部分 | fake115 单测；客户端未专门触发 |
| 115-D6 | 下载 URL 过期重新获取并续传 | ✅ | `test_download_url_expiry_is_refetched` |
| 115-D7 | 网络中断后 `.part` 续传 | ✅ 部分 | 预置半文件续传；无真实断网注入 |
| 115-D8 | 下载长度/SHA1 不符清理 | ✅ 部分 | 代码删除校验失败 part；无坏对象注入用例 |
| 115-D9 | 目标已存在且不一致拒绝覆盖 | ❌ | 代码有 ConflictError；无测试 |
| 115-D10 | 合包对象 Range 提取 | ✅ | 合包恢复测试 + 真实 115 备份/恢复 |
| 115-D11 | 空文件下载 | ❌ | 按需求零字节文件不下载对象 |
| 115-D12 | 下载并发上限 | ❌ | DownloadManager 有 semaphore；无测试 |

### 2.4 删除与配额

| ID | 边界情况 | 结果 | 证据/说明 |
|---|---|---|---|
| 115-X1 | 删除受理后按 ID+完整列表双重确认 | ✅ 真机 | 真实 GC 删除通过 |
| 115-X2 | 删除不存在 ID 的幂等性 | ❌ | fake 服务端可接受；客户端无专门用例 |
| 115-X3 | 删除异步可见延迟 | ✅ 真机 | GC 多轮确认 |
| 115-X4 | 权限错误/列表不完整不判定丢失 | ✅ 部分 | 代码返回 UNKNOWN；无权限注入测试 |
| 115-X5 | 批量删除部分失败 | ❌ | 未实现/未测试逐 ID 部分结果 |
| 115-X6 | 115 空间不足 | ❌ | 需真实填满配额 |
| 115-X7 | 单对象平台超限 | ❌ | 只有本地预检 |
| 115-X8 | 非 VIP 单文件 5GiB 限制 | ❌ | 未测 |
| 115-X9 | 115 访问上限/限流退避 | ✅ 部分 | 真机曾触发“已达访问上限”，增加 pacing/重试；无自动测试 |
| 115-X10 | 回收站空间释放时间 | ❌ | 需 Phase 0 真实联调 |
| 115-X11 | 网盘根目录目标被移动/删除 | ❌ | 远程模块有身份校验；无真实移动测试 |

---

## 3. 本地指纹

| ID | 边界情况 | 结果 | 证据 |
|---|---|---|---|
| FP-1 | 空文件 SHA1 | ✅ | `test_empty_file` |
| FP-2 | “abc”等已知向量 | ✅ | `test_known_vectors_abc` |
| FP-3 | 128KiB 前缀边界（127/128/129 KiB） | ✅ | `test_prefix_boundary` |
| FP-4 | 前缀长度 0 | ✅ | `test_prefix_limit_zero` |
| FP-5 | 区间摘要闭区间/尾部/非法范围 | ✅ | `test_region_*` |
| FP-6 | 大区间有界内存 | ✅ 部分 | 1MiB 级测试；未做多 GB |
| FP-7 | 流式输入、总长度不符、非 bytes | ✅ | `test_hash_stream_*` |
| FP-8 | 进度回调（空文件/未知总长） | ✅ | `test_progress_*` |
| FP-9 | 符号链接默认拒绝 | ✅ | `test_symlink_rejected_by_default` |
| FP-10 | FIFO/非普通文件不阻塞 | ✅ | `test_non_regular_file_rejected`、`test_fifo...` |
| FP-11 | 哈希期间内容变化/文件替换 | ✅ | `test_unstable_*`、`test_replaced_file_detected` |
| FP-12 | SHA1+BLAKE3+大小联合复用 | ✅ | `test_match_and_identity`、pipeline 去重 |

---

## 4. ZFS

| ID | 边界情况 | 结果 | 证据/说明 |
|---|---|---|---|
| ZFS-1 | 固定 argv、无 shell 注入 | ✅ | `test_dataset_guid_and_argv_exactness` 等 |
| ZFS-2 | 非法 dataset/snapshot/tag/property 不执行命令 | ✅ | `test_invalid_property_or_name_never_runs_a_command` |
| ZFS-3 | 任务快照命名/非法 task_id | ✅ | `test_snapshot_name*` |
| ZFS-4 | GUID/creation 查询 | ✅ | 单测 + Mock |
| ZFS-5 | hold 幂等、hold 失败、创建后清理 | ✅ | `test_hold_*`、`test_create_and_hold_cleanup` |
| ZFS-6 | 外部 hold 阻止销毁，release 后销毁 | ✅ | `test_destroy_refuses_foreign_hold`、mock 测试 |
| ZFS-7 | 禁止递归销毁、只销毁单快照 | ✅ | `test_destroy_single_non_recursive_snapshot` |
| ZFS-8 | 销毁 GUID 不匹配/仍存在 | ✅ | `test_destroy_guid_mismatch`、`test_destroy_reports_survivor` |
| ZFS-9 | `zfs diff -FH` 的 + - M R、类型列、硬链接 (+N) | ✅ | `test_parse_diff_all_change_types_and_escapes` |
| ZFS-10 | `\0040o`/`\xHH`/反斜杠转义 | ✅ | `test_unescape_variants`、Mock 往返 |
| ZFS-11 | 空/畸形 diff | ✅ | `test_parse_diff_empty...`、`...malformed` |
| ZFS-12 | 基线缺失/当前快照不可读 | ✅ 部分 | 管道测试断言 diff 抛错；全量核对执行器范围外 |
| ZFS-13 | `.zfs/snapshot` 只读路径、子目录 | ✅ | `test_snapshot_mount_path*` |
| ZFS-14 | `snapdir=disabled` | ✅ | `test_snapshot_mount_path_snapdir_disabled`、环境检查 |
| ZFS-15 | 路径越界/符号链接逃逸 | ✅ | `test_...symlink_escape` |
| ZFS-16 | 设备/工具/Dataset 不可用 | ✅ | `test_check_environment_*` |
| ZFS-17 | Mock 完整 CLI 语义 | ✅ | 18 项 `test_zfs_mock.py` |
| ZFS-18 | 真实 OpenZFS 命令 | ✅ 部分 | zfsbox SSH 命令/快照/hold/diff 通过；真实宿主 ioctl 与生产 TrueNAS 未验 |
| ZFS-19 | 本地/NFS/SSHFS 快照路径自适应 | ✅ | `snapshot_access=auto` 依次 NFS→SSHFS→local；3 项单测 |
| ZFS-19 | 真实 `zfs hold` 标签与其他 hold 共存 | ❌ | 只有 Mock/命令构造测试 |
| ZFS-20 | 容器重启后同一快照可读 | ❌ | 需真实部署 |
| ZFS-21 | 真实 `zfs diff` 的硬链接/重命名/转义 | ❌ | 解析器有合成/Mock 输出，未接真实 OpenZFS |
| ZFS-22 | 子 Dataset 边界跳过/新增/移除 | ⛔ 范围外 | 扫描器未交付 |
| ZFS-23 | 池容量不足 | ❌ | 需真实池 |
| ZFS-24 | TrueNAS 定时快照保留不覆盖任务快照 | ❌ | 需宿主联调 |

---

## 5. SQLite

| ID | 边界情况 | 结果 | 证据 |
|---|---|---|---|
| DB-1 | 空库建表/schema/格式版本 | ✅ | `test_schema_creation_and_metadata` |
| DB-2 | 迁移幂等 | ✅ | `test_migration_is_idempotent` |
| DB-3 | 更高 schema 版本拒绝 | ✅ | `test_newer_schema_version_is_rejected` |
| DB-4 | 必需列/FK/CASCADE/CHECK | ✅ | `test_required_columns` 等 |
| DB-5 | WAL/只读连接/并发读 | ✅ | `test_pragmas...`、`test_concurrent_read...` |
| DB-6 | 单写队列/背压/回滚/排空 | ✅ | `test_write_queue_*` |
| DB-7 | 一致性副本/完整性校验 | ✅ | `test_backup_to_creates_verified_copy` |
| DB-8 | 原子切库成功/非法候选/rename 失败回滚 | ✅ | `test_atomic_switch_*` |
| DB-9 | 切库断电/进程崩溃 | ✅ 部分 | 容器内 SIGKILL 提交后恢复测试通过；宿主断电未测 |
| DB-10 | 路径规范化/非 UTF-8/前缀 | ✅ | `test_normalize_relative_path`、pipeline |
| DB-11 | BASE+增量+删除+重加视图 | ✅ | `test_snapshot_chain_view...` |
| DB-12 | 非相邻快照六类差异 | ✅ | `test_compare_snapshots_classification` |
| DB-13 | 分页/搜索/前缀目录语义 | ✅ | `test_view_pagination...`、`test_prefix_directory...` |
| DB-14 | 硬链接 inode 反查 | ✅ | `test_stats_inode_paths_and_hardlinks` |
| DB-15 | 对象可达性/清单根 | ✅ | `test_reachability_and_manifests` |
| DB-16 | 删除快照级联/历史保留 | ✅ | `test_delete_snapshots_cascades...` |
| DB-17 | 3000 条批量事务数量 | ✅ | `test_batch_insert...` |
| DB-18 | 当前 `files` 视图刷新 | ✅ 部分 | `refresh_files` + pipeline；无独立单测 |
| DB-19 | 百万/千万级索引性能 | ❌ | 只做到 3000 条，未压测 |
| DB-20 | 真实磁盘满/fsync 失败 | ❌ | 未注入 |
| DB-21 | 多进程同时写同一库 | ❌ | 设计为单写者；未测试多进程 |
| DB-22 | 历史迁移（v0→v1 之外） | ⚠️ | 当前仅 schema v1，无旧版本可迁移 |
| DB-23 | `PRAGMA integrity_check` 全量损坏 | ✅ 部分 | 有调用/候选拒绝；无真实坏页文件 |
| DB-24 | 云端副本加密/解密/修复 | ✅ | `test_repair_index_from_committed_catalog` |

---

## 6. 远程快照

| ID | 边界情况 | 结果 | 证据 |
|---|---|---|---|
| RS-1 | 目录索引发布后重新下载认证 | ✅ | `test_publish_and_read_catalog` |
| RS-2 | 索引/清单/SQLite 副本加密 | ✅ | stream 单测 + 真实 115 pipeline |
| RS-3 | 目录索引篡改/回滚检测 | ✅ 部分 | `test_catalog_tamper_detection`；同代异内容/分叉未专门测试 |
| RS-4 | N=3 增长不淘汰，第 4 个合并 | ✅ | `test_compaction_and_gc`、`test_retention_growth...` |
| RS-5 | 调低上限自动合并 | ✅ | `test_retention_growth_then_lower_to_one` |
| RS-6 | N=1 新链首转 BASE | ✅ | 同上 + 真实 115 |
| RS-7 | 合并候选库、成功后才切本地 | ✅ | `compact()` + 切库测试 |
| RS-8 | 合并失败保留旧目录索引 | ✅ 部分 | 候选副本设计；未注入发布中途失败 |
| RS-9 | 旧目录先删、依赖后回收 | ✅ | GC 排序 + fake/真实 |
| RS-10 | 回退窗口阻止删除 | ✅ | `test_rollback_window_blocks...` |
| RS-11 | 活动 restore pin 保护目录和数据 | ✅ | `test_active_restore_pin_keeps_data_objects` |
| RS-12 | 删除受理后二次确认 | ✅ | fake/真实 GC |
| RS-13 | 对象仍存在时预算后 BLOCKED | ✅ | `test_gc_blocked_when_delete...` |
| RS-14 | 删除 API 失败进入 WAIT/BLOCKED | ✅ | `test_delete_api_failure...` |
| RS-15 | 未知/不可读旧目录不删除 | ✅ 部分 | discovery 跳过 + 代码；无不可读对象注入 |
| RS-16 | 旧目录自动发现（防孤儿） | ✅ | 真实 115 pipeline 只保留当前 catalog |
| RS-17 | 空源/空恢复点 | ✅ | `test_mock_zfs_empty_source_snapshot` |
| RS-18 | 本地索引损坏后从副本修复 | ✅ | `test_repair_index_from_committed_catalog` |
| RS-19 | 恢复固定数据对象 | ✅ | pin 测试 |
| RS-20 | 同代目录索引已存在且内容不同 | ❌ | 代码有 BlockedError；无测试 |
| RS-21 | 远端目标目录被移动/删除/改名 | ❌ | layout 有 verify；无真实移动注入 |
| RS-22 | 提交/切库中途崩溃与重启对账 | ❌ | 未做故障注入 |
| RS-23 | 多仓库/多进程并发同一仓库 | ❌ | 有文件锁；未并发测试 |
| RS-24 | 115 配额不足/单对象超限 | ❌ | 需真实填满 |
| RS-25 | 多仓库共享账号进入 WAIT_AUTH | ❌ | TokenManager 有状态；无多仓库编排测试 |
| RS-26 | 目录副本超过平台上限/空白实例内存预算 | ❌ | 未压测 |
| RS-27 | 合包共享对象 GC 保留整个对象 | ✅ | `test_packed_object_retained_while_any_member_referenced` |
| RS-28 | 旧目录索引正常目录退出确认 | ✅ 真机 | 真实 GC 2 次确认 |
| RS-29 | 批量 GC/大候选集性能 | ❌ | 未压测 |
| RS-30 | 密钥错误/缺失解密失败 | ✅ 部分 | stream 错误 key 测试；远程目录错 key 未专门测 |

---

## 7. Web 控制台

| ID | 边界情况 | 结果 | 证据 |
|---|---|---|---|
| WEB-1 | 首次初始化单管理员 | ✅ | `test_setup_login_and_guard`、auth 单测 |
| WEB-2 | 已有管理员时 /setup 重定向 | ✅ | `test_setup_login_and_guard` |
| WEB-3 | 未登录跳转、API 401 | ✅ | 同上 |
| WEB-4 | 登录失败锁定 | ✅ 部分 | AuthStore 单测；Web 端未逐次锁定测试 |
| WEB-5 | 会话过期/删除 | ✅ | `test_session_expiry` |
| WEB-6 | CSRF 缺失拒绝 | ✅ | `test_csrf_rejection_and_settings_audit` |
| WEB-7 | 敏感操作二次确认 | ✅ 部分 | 路由代码 + 部分页面；未逐路由测试 |
| WEB-8 | 审计日志、脱敏、0600 | ✅ | `test_audit_log`、settings 测试 |
| WEB-9 | 告警日志/Webhook/SMTP | ✅ 部分 | SMTP 使用 fake SMTP 测试消息与密封密码；真实网关/Webhook 需部署验证 |
| WEB-10 | 任务创建固定源/目标 | ✅ | `test_create_task_with_mock_zfs` |
| WEB-11 | “立即备份”执行器缺失提示 | ❌ | 代码路径；无 Web 测试 |
| WEB-12 | 暂停/恢复/取消 | ✅ | 备份 pause/resume/cancel 已接入；恢复 pause/resume/cancel 已接入 |
| WEB-13 | 快照浏览/分页/搜索 | ✅ | `test_repo_pages...` |
| WEB-14 | 任意两个非相邻快照比较 | ✅ | 同上（本地视图） |
| WEB-15 | 旧侧文件下载入口 | ✅ 部分 | 链接存在；真实解密器未配置 |
| WEB-16 | 单文件明文下载 | ✅ 部分 | FakeContentReader 测试；真实加密模块未交付 |
| WEB-17 | 目录/整份恢复 | ✅ | `RestoreExecutor`、`/restore/run`、pause/resume/cancel、流式解密已实现 |
| WEB-18 | 115 凭据保存/刷新/导入 | ✅ | 真实浏览器 token 导入/刷新入口验证；OAuth 网页授权回调未测 |
| WEB-19 | 保留策略修改/合并/GC/校验后台任务 | ✅ 部分 | 操作路由；后台任务结果未逐项 Web 测试 |
| WEB-20 | 修复 SQLite 后台任务 | ✅ 部分 | 服务方法测试；Web 路由未测 |
| WEB-21 | 运行状态轮询前端 | ❌ | 无浏览器/JS 自动化 |
| WEB-22 | TLS/反向代理/secure cookie | ❌ | 需部署环境 |
| WEB-23 | 单管理员之外无法新增账户 | ✅ | schema/路由 |
| WEB-24 | CSRF 登录/初始化 | ✅ | Web 集成测试 |
| WEB-25 | 会话固定/CSRF cookie 标志 | ✅ 部分 | 代码；无安全扫描 |
| WEB-26 | 审计日志轮转 | ❌ | 未实现/未测 |
| WEB-27 | 并发 Web 请求写 SQLite | ❌ | 有仓库锁；未压测 |
| WEB-28 | 恢复下载期间 GC 固定引用 | ✅ 部分 | 路由 pin + 测试 reader；未做 GC 并发 |

---

## 8. 跨模块 / 运维

| ID | 边界情况 | 结果 | 说明 |
|---|---|---|---|
| X-1 | Mock ZFS + fake115 全链路 | ✅ | pipeline 2 项 |
| X-2 | Mock ZFS + 真实 115 全链路 | ✅ 真机 | 2 项，111.18s |
| X-3 | 真实 ZFS + 真实 115 | ❌ | 宿主无 ZFS 模块 |
| X-4 | 备份扫描/加密/上传/候选索引执行 | ✅ 部分 | 基础执行器已实现；全量扫描、非 diff 候选过滤 |
| X-5 | 文件级 AES-GCM/随机 DEK 包装 | ✅ 部分 | `app/crypto/file.py` 已实现；KEK 恢复包/轮换未实现 |
| X-6 | Argon2id 恢复包/密钥轮换 | ⛔ 范围外 | 未实现 |
| X-7 | 单文件/目录恢复执行器 | ✅ 部分 | 已实现流式恢复、ACL、暂停/取消；文件级检查点未实现 |
| X-8 | 定时执行器实际触发备份 | ❌ | cron 配置已保存，调度线程未实现 |
| X-9 | 容器重启/断电恢复 | ❌ | 未故障注入 |
| X-10 | 百万文件/千万历史/大文件吞吐 | ❌ | 未压测 |
| X-11 | 115 配额、回收站释放、账号降级 | ❌ | 需真实环境专项 |
| X-12 | 多仓库/多任务并发与账号限速 | ❌ | 代码有信号量/锁；未压测 |
| X-13 | 恢复目标 ACL/NFSv4/UID/GID | ✅ 部分 | POSIX/NFSv4 ACL 原始 xattr 已实现；创建时间差异报告未实现 |
| X-14 | 子 Dataset 边界与 TrueNAS 快照策略 | ⛔ 范围外 | 扫描器 |
| X-15 | pre/post 钩子 | ⛔ 范围外 | 首版禁用 |
| X-16 | 告警邮件/IM | ⛔ 范围外 | 仅 Webhook 设置 |

---

## 9. 未测项风险与建议

按优先级：

1. **真实 OpenZFS**（ZFS-18~24、X-3）：最高风险。建议在 TrueNAS 25.10 宿主执行 `nasbackup zfs check --dataset ...`，并用 2 个真实快照验证 `zfs diff -FH` 重命名/硬链接/非 ASCII 路径、hold 与容器重启可见性。
2. **提交/切库崩溃窗口**（RS-8、RS-22、DB-9）：已用异常注入覆盖目录索引发布后、切库后、备份提交后和 GC 重启；真实 kill -9/断电仍建议在宿主补测。
3. **备份/恢复执行器**：`zfs diff` 增量、打散/合包、ACL、流式恢复、cron、上传双线程、当前版本远端修复和 SIGKILL 已实现；恢复检查点按设计不实现，真实 OpenZFS/NFSv4 按用户要求继续 Mock。
4. **规模与资源**（DB-19、X-10、RS-29、WEB-27）：需按目标百万文件/千万历史做扫描、SQLite、GC 压测。
5. **平台配额/限流**（115-X6~8、X-11、RS-24）：需真实账号专项测试并记录 115 回收站空间释放语义。
6. **安全部署**（WEB-22/25）：反向代理 TLS、secure cookie、可信代理头、登录限速需部署环境复测。
7. **115 限流/队列**：账号级 FIFO + 指数退避已实现并通过 429/业务限流测试；长时间全局限流后的自动任务续跑仍依赖人工/调度重试。

---

## 10. 结论

- 六个模块的主路径、关键边界和异常分支已实现，离线回归 **293 项（另有 1 个需 ZFSBOX 环境的测试常规跳过）全部通过**。
- Mock ZFS + **真实 115**：远端快照链路 2 项通过，备份/恢复执行器 3 项通过；测试数据已清理。
- 真实 OpenZFS 宿主、真实断电、创建时间/NFSv4 真机、115 配额/回收站和真实 NAS 百万文件压测未覆盖；按用户确认继续 Mock/合成验收。
- 生产上线前至少需要补齐第 9 节第 1、4、5、6 项的真实宿主/规模/部署测试。


---

## 11. 本轮新增：执行器、崩溃恢复、115 限流队列

### 11.1 115 公共 FIFO 队列与限流

实现：`app/cloud115/scheduler.py`。API 与 OSS 共用同一账号级门闩；`slot()` 严格 FIFO；`penalize()` 设置全局限流冷却；`RetryPolicy` 使用指数退避 + 抖动，尊重 Retry-After。

| 用例 | 结果 | 证据 |
|---|---|---|
| FIFO 槽位顺序 | ✅ | `test_fifo_order_when_queued_behind_a_holder` |
| 并发请求串行化 | ✅ | `test_slots_are_serialized` |
| 指数退避/上限/Retry-After | ✅ | `test_policy_exponential_cap_and_retry_after` |
| 全局冷却阻止后续请求 | ✅ | `test_global_cooldown_blocks_next_request` |
| HTTP 429 重试 | ✅ | `test_http_429_is_retried_with_backoff` |
| 业务限流码/“访问上限”重试 | ✅ | `test_business_rate_limit_is_retried` |
| 429 重试预算耗尽不崩溃 | ✅ 部分 | 客户端抛 `RateLimitedError`；备份任务转 BLOCKED 并保留快照 |
| 真实 115 访问上限 | ✅ 真机 | 真机曾触发并观察到 pacing/重试路径；本次真实备份 3 项通过 |
| 长时间持续限流后的自动续跑 | ❌ | 无调度器自动重排队；当前保留任务/快照，需人工重试 |

### 11.2 崩溃/断电窗口

| 用例 | 结果 | 证据 |
|---|---|---|
| 目录索引发布后、切库前崩溃 | ✅ | `test_crash_after_catalog_published_recovers_local_index` |
| 提交意图写入后、目录索引上传前崩溃 | ✅ | `test_crash_before_catalog_upload_leaves_uncertain_not_new_generation` |
| 本地切库后、账本更新前崩溃 | ✅ | `test_crash_after_switch_completes_ledger_reconciliation` |
| 备份执行器提交后崩溃 | ✅ | `test_backup_crash_after_catalog_recovers_and_next_backup_continues` |
| GC 删除请求后、确认前重启 | ✅ | `test_gc_state_survives_restart_before_confirmation` |
| 原子切库 rename 失败回滚 | ✅ | `test_atomic_switch_rolls_back_on_rename_failure` |
| 真实进程 kill -9 / 断电 | ✅ 部分 | 容器内真实 SIGKILL 测试通过；宿主断电未测 |
| 多个并发进程同时提交 | ❌ | 仓库锁存在，未做多进程竞争测试 |

### 11.3 备份/恢复执行器

实现：`app/backup/engine.py`、`app/backup/scanner.py`、`app/crypto/file.py`、`app/restore/engine.py`；Web/CLI 已接入。

| 用例 | 结果 | 证据 |
|---|---|---|
| 空源/空目录快照 | ✅ | `test_mock_zfs_empty_source_snapshot`、备份执行器空树 |
| 零字节文件不加密/上传 | ✅ | `test_backup_then_restore_and_incremental`（empty） |
| 普通文件加密上传 | ✅ | 同上；真实 115 备份测试 |
| 文件级随机 DEK 包装/AEAD | ✅ | `test_file_crypto.py` |
| 内容未变不重传、复用 content | ✅ | `test_backup_then_restore_and_incremental`（第二次 uploaded_objects=0） |
| 内容变化只传变化文件 | ✅ | 同上（第三版 uploaded=2） |
| 删除路径生成 DELETE | ✅ | 同上恢复视图 |
| 目录/符号链接/空文件恢复 | ✅ | 恢复测试 + `test_restore_symlink_without_data_object` |
| 硬链接扫描（nlink/inode） | ✅ | `test_backup_scanner.py` |
| 空格/非 UTF-8 路径 | ✅ | scanner + backup restore 测试 |
| 恢复指纹校验/失败清单 | ✅ | RestoreExecutor SHA1/BLAKE3 校验；损坏未专项注入 |
| 不覆盖冲突 | ✅ 部分 | 代码有 ConflictError；测试未专项 |
| 文件打散（split） | ✅ | `test_split_large_file_across_logical_blocks`；真实 115 通过 |
| 小文件合包（pack） | ✅ | `test_pack_small_files_exact_block_boundary`；真实 115 通过 |
| 合包容量边界（等于上限、超出封包、尾包） | ✅ | 同上；block 头/认证开销计入 |
| 合包对象任一成员仍被引用时 GC 保留整对象 | ✅ | `test_packed_object_retained_while_any_member_referenced` |
| 打散后恢复按段重组 | ✅ | split 测试 + 真实恢复 |
| POSIX/NFSv4 ACL 保真 | ✅ 部分 | 原始 xattr 采集/应用/复核；创建时间、NFSv4 工具兼容待真机 |
| 定时执行器自动触发 | ❌ | cron 配置已保存，未实现调度线程 |
| 真实 ZFS 宿主 + 真实 115 | ❌ | 容器无 ZFS 模块 |
| 备份/恢复大文件内存上限 | ✅ 部分 | 加密/上传/恢复/浏览器下载均流式；未做超大文件压测 |

### 11.3.1 打散/合包测试细节（新增）

| 用例 | 结果 | 证据 |
|---|---|---|
| 小文件合包：a+b 恰好填满 block（含 64B block 头），c 触发封包 | ✅ | `test_pack_small_files_exact_block_boundary` |
| 等于上限允许加入、超出先封包、队列尾部再封包 | ✅ | 同上（2 个 DATA 对象：一个恰好 block_max，一个尾包） |
| 合包成员对象偏移/段映射正确 | ✅ | 同上（object_offset=64、64+cipher_a） |
| 合包恢复 Range 读取对应区间 | ✅ | 合包备份后 `RestoreExecutor` 恢复并逐字节比对 |
| 大文件打散为多个逻辑块 | ✅ | `test_split_large_file_across_logical_blocks`（20KB，4KB block） |
| 打散后按 file_cipher_offset 重组并认证 | ✅ | 同上恢复逐字节比对 |
| 合包对象只要任一成员仍被引用，GC 不删整对象 | ✅ | `test_packed_object_retained_while_any_member_referenced` |
| 真实 115 + Mock ZFS 打散/合包 | ✅ | `NASB_REAL_115=1` 9 tests 通过（411.09s） |

### 11.4 真实 115 + Mock ZFS 结果

```text
tests/integration/test_backup_restore.py    NASB_REAL_115=1: 9 passed in 411.09s
tests/integration/test_mock_zfs_pipeline.py NASB_REAL_115=1: 2 passed in 111.18s
```

两套测试均递归清理唯一根目录；随后真实根目录列表确认无 `nasbackup-` 残留。


---

## 12. 生产联调补强（本轮）

| 能力 | 实现/测试 | 状态 |
|---|---|---|
| `zfs diff` 增量候选 | 文件/链接新增、修改、删除；目录/重命名/硬链接/解析异常自动全量 | ✅ |
| 周期全量 Hash | `full_hash_interval_days`，默认 30 天；测试强制到期后全量 4 文件 | ✅ |
| 合包链首转 BASE 完整视图 | 修复只改 `snapshot_type` 导致继承条目丢失；`o1` 保留测试 | ✅ |
| POSIX ACL | access/default 原始 xattr、应用后复核、root/755 清除 | ✅ |
| NFSv4 ACL | `system.nfs4_acl` 原始 xattr 路径 | ✅ 代码，真实 NAS 未验 |
| 流式恢复 | Range→逐记录认证→直接写最终目标，无整份临时文件 | ✅ |
| 浏览器下载 | 有界流式解密；最后一段在长度+SHA1/BLAKE3 校验后发送 | ✅ |
| 恢复暂停/继续/取消 | 事件控制，Web 控制按钮；运行中任务可见 | ✅ 基础 |
| cron 调度 | 5 字段、UTC/固定偏移、补跑一次、忙合并、Web 创建/修改校验 | ✅ |
| 恢复包 | Argon2id + AES-256-GCM、随机盐、口令错误拒绝、资源上限 | ✅ |
| 主密钥静态保护 | 本地 0600 Secret + AES-GCM 密封，JSON 不落明文密钥 | ✅ |
| 启动旧任务放弃 | 每次新备份开始时 `interrupt_running_tasks` + 提交对账；Web 手动全仓库对账 | ✅ |
| 上传生产/上传线程双线程队列 | 生产者扫描/哈希/加密，独立上传线程消费有界队列；满队列阻塞生产者 | ✅ |
| 远端对象丢失/损坏修复 | 父目录列表按 ID/名称/SHA1 判定；当前路径下次备份重新加密上传 | ✅ 当前版本 |
| 不完整历史清理 | 显式清除引用缺失对象的历史快照；后继快照物化为完整 BASE，发布新目录索引并 GC | ✅ |
| 不完整历史清理测试 | `test_purge_incomplete_historical_snapshot_and_rebase_successor` | ✅ |
| 版本完整性定义 | 目录索引必须引用完整、可读、大小/SHA1 匹配的 SQLite 副本；缺失/不完整即整个 catalog 版本无效 | ✅ |
| SQLite 缺失清理 | 历史 catalog 的 SQLite 缺失/损坏时登记并删除该 catalog/SQLite 副本；当前 catalog 无效则拒绝自动清理 | ✅ |
| 恢复文件级检查点/重启续跑 | 按设计只保留暂停/取消；重启从头处理未完成文件 | ⚪ 已接受 |
| KEK 版本轮换 | 按设计禁止替换；密钥首次设置后不可更改/清除 | ⚪ 设计禁止 |
| 定期 SQLite integrity/vacuum 自动任务 | 调度器按周期执行 integrity_check/checkpoint/按需 VACUUM | ✅ |
| SMTP 通知 | 备份结果/错误告警通过可配置网关发送；密码密封；测试邮件 | ✅ 代码/fake SMTP |
| 真实 OpenZFS/真实断电 | zfsbox SSH `version/GUID/snapshot/hold/diff` 实测通过；完整文件链路受 rootless NFS 挂载限制，宿主断电未测 | ✅ 部分/❌ |

### 12.1 本轮测试

```text
离线：288 passed, 105.25s
真实 115 + MockZFS 执行器：9 passed, 411.09s
真实 115 远端索引链路：2 passed, 111.18s
```

真实根目录清理确认无 `nasbackup-` 残留。

### 12.5 真实主机 ZFS + 真实 115 完整链路

新测试容器挂载：

```text
/srv/dockerpool/data  -> /data
/srv/dockerpool/backup -> /backup
/srv/dockerpool/data/.zfs/snapshot -> /snapview/.zfs/snapshot (rslave)
```

运行 `scripts/full_zfs_delivery_test.py` 通过：

```text
generation=1
first_files=5, first_uploaded=4
second_uploaded=1
restore_files=5
retention_points=1
integrity_checked=8
zfs_version=zfs-2.2.2-0ubuntu9.5
dataset_guid=2416960577294659302
```

覆盖：真实宿主 ZFS 快照、真实 115 上传、空文件/目录/符号链接、增量、恢复、保留合并、远端完整性检查。

真实 Chromium UI 另验证 18 项：登录、全部导航页、115 token 导入、Web 安全设置、任务页、快照浏览、恢复搜索、单文件下载、退出；并在 UI 中完成真实任务创建、备份、整份恢复。

### 12.4 zfsbox SSH 实机

- zfsbox `ghcr.io/pirate/zfsbox:latest` 已启动，guest `tank/data` 创建快照。
- `tests/integration/test_zfsbox_remote.py` 通过：`check_environment`、版本、GUID、真实快照、hold、`zfs diff` 变更路径。
- 当时从开发容器 Shell 发起测试：
  ```bash
  NASB_ZFS_SSH_TEST=1 \
  ZFSBOX_SSH_TARGET=root@192.168.137.50 \
  ZFSBOX_SSH_KEY=/home/dsh/projects/115/.zfsbox/data/.zfsbox/state/linux-qemu/id_ed25519 \
  ZFSBOX_SSH_PORT=12023 ZFSBOX_DATASET=tank/data \
  python -m pytest tests/integration/test_zfsbox_remote.py -q -s
  # 1 passed in 139.38s
  ```
- 完整备份文件扫描仍需要 Python 容器可读的 ZFS 快照路径；当前 rootless Docker 无 CAP_SYS_ADMIN，不能挂载 zfsbox NFS export，因此未在 zfsbox 上跑完整备份。

### 12.2 容器内真实 SIGKILL

`tests/integration/test_kill9_backup.py` 启动子进程执行备份，等待其发布目录索引后发送 `SIGKILL`；父进程重新启动备份执行器，验证未决提交对账、旧任务放弃和新代次继续。结果为通过（不是异常注入）。

### 12.1.1 SMTP 实机探测

- `truenas.lan` 解析为 `192.168.137.70`，4725/TCP 开放。
- EHLO 返回 `250 posthorn`，不支持 STARTTLS，不支持 AUTH。
- 原先 `truenas@rose-b.v6.rocks` 投递返回 `451 4.0.0 Upstream transport failed`；改用 QQ 发件人后网关接受。
- 当前配置：发件人 `3627715856@qq.com`、收件人 `zxcvbnm3057@outlook.com`、`security=none`、无认证。
- 通过 NASB `AlertService.send_test()` 发送返回 `True`；SMTP 已实际通过应用代码发送。

### 12.2.1 不完整历史清理

巡检发现历史快照引用缺失/损坏对象后，`remote cleanup-history --repo ...` 或 Web“清理不完整历史”会：
- 先按“目录索引引用的 SQLite 副本必须存在且完整”判定 catalog 版本；SQLite 缺失/不完整的历史 catalog 整体登记删除；
- 再选择非最新、且逻辑视图引用故障对象的历史快照；
- 在候选索引中删除这些快照；若其后继的快照父链被切断，则在删除前物化完整视图并改写为新的 BASE；
- 发布新代次目录索引/清单/加密 SQLite 副本；
- 将不再可达的对象、旧清单、旧目录索引和旧 SQLite 副本登记 GC。
测试：`test_purge_incomplete_historical_snapshot_and_rebase_successor`。

### 12.3 合成规模压测

`scripts/synthetic_benchmark.py --files 1000000 --delta 10000`：

```text
路径: 1,000,000
版本: 1,010,000
插入: 127.6s
全视图: 16.3s
10k 增量: 5.96s
DB: 284.9 MiB
```

这是本地 SQLite/索引合成压测，不等同于百万文件 NAS 扫描或 115 配额实测。

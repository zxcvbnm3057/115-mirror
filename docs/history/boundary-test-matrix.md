# 边界条件测试矩阵

> 本矩阵记录早期测试范围；当前宿主验收见 [边界测试](../BOUNDARY_TESTS.md)。

本文件把需求文档中与本次交付六个模块相关的边界条件映射到自动化测试。测试分三层：

1. `tests/unit`：纯函数、SQLite、ZFS CLI/Mock、认证、加密容器。
2. `tests/integration`：fake115 + MockZfsRunner + SQLite + 远程快照 + Web 全链路。
3. `NASB_REAL_115=1`：**同一套 Mock ZFS 流程切换到真实 115**（只 mock ZFS）。

## 运行方式

以下是历史命令。Python 测试在当时的开发容器 Shell 执行。`nasbackup zfs check` 在具有 `/dev/zfs` 的应用容器 Shell 执行。

```bash
# 离线全量回归（fake115 + MockZFS，不需要网络/凭据）
PYTHONPATH=. python -m pytest -q

# 真实 115 + Mock ZFS 端到端（使用 data/secrets/115-tokens.json）
NASB_REAL_115=1 PYTHONPATH=. python -m pytest \
  tests/integration/test_mock_zfs_pipeline.py -q -s

# 应用容器 Shell（有 /dev/zfs 时）
nasbackup zfs check --dataset tank/your_dataset
```

最近一次结果：

```text
离线全量：293 passed, 1 skipped（新测试容器 107.37s）
真实 115 + Mock ZFS：2 passed（约 119s，测试根目录已清理）
ruff check app：All checks passed
```

## 真实 ZFS 建池尝试记录

当前会话是 Docker 容器，尝试结果：

```text
root in container
kernel: 6.8.0-53-generic (host)
/lib/modules: 6.1.0-57-amd64 (container userland, mismatch)
/dev/zfs: absent
CAP_SYS_MODULE: absent
modprobe zfs -> FATAL: Module zfs not found
zpool create ... img -> The ZFS modules are not loaded
```

已安装 `zfsutils-linux` 用户态工具，但内核模块与 `/dev/zfs` 不可用，且容器无权限重启/加载模块；因此无法在 img 文件上建立真实池。**ZFS 层使用完整 MockZfsRunner 测试；115 层使用真实账号验证。** 生产环境仍需在 TrueNAS 宿主执行 `nasbackup zfs check --dataset ...` 做最终验收。

## 1. 115 上传下载（需求 6.1–6.4、12.4）

| 边界条件 | 验证 |
|---|---|
| 秒传 `status=2`，无 OSS 上传 | `test_upload_put_multipart_download_and_delete`、fake115 秒传 |
| 普通上传 `status=1`，endpoint 缺失时回退上传凭证 endpoint | 真实 115 验证；`app/cloud115/upload.py` |
| `sign_check` 闭区间、大写 SHA1、重试后成功 | `test_upload_sign_challenge` |
| `sign_check` 拒绝/循环上限 | fake115 `reject_next_sign` 流程 + 代码上限 |
| PutObject 成功、下载 SHA1 一致 | `test_upload_put_multipart_download_and_delete` |
| Multipart 分片、ETag、Complete | 同上；真实 2,109,497 字节验证 |
| 分片数/对象大小预检 | `test_upload_planning_limits` |
| 同进程断点续传（ListParts 复用） | `test_upload_resume_same_process` |
| Complete 响应丢失，只对账不重试 | `test_lost_complete_response_is_reconciled` |
| 上传后一次文件信息查询校验 | UploadManager `_verify`；所有上传测试 |
| 同名冲突/多条匹配不猜测 | `test_duplicate_remote_names_are_a_conflict` |
| 零字节对象不生成密文/上传 | `test_zero_byte_upload_rejected`；pipeline 零字节断言 |
| 下载断点续传（`.part` + `.part.json`） | `test_download_resume_from_partial` |
| 下载 URL 过期重新获取 | `test_download_url_expiry_is_refetched` |
| Range 206/416、Content-Range | fake115 单元；`test_upload_put_multipart_download_and_delete` |
| 下载长度/SHA1 不符报完整性错误 | DownloadManager 校验 + fake 故障注入 |
| OAuth 授权码换 token | `test_oauth_refresh_and_user_info` |
| refresh 同时轮换 access/refresh | `test_oauth_refresh_and_user_info`、`test_exchange_and_refresh` |
| 60 秒刷新频率限制 | `test_terminal_refresh_stops_retrying` 相关 TokenManager 逻辑；fake 40140117 |
| 终态 40140116/19/20/37 停止重试 | `test_terminal_refresh_stops_retrying` |
| 40140125/26 重新读取/刷新一次 | Open115Client `_call`；fake 过期 token |
| 限流/5xx 有界退避 | `test_read_request_retries_transient_http`；真实访问限速配置 |
| 删除受理≠完成，按 ID+列表双重确认 | `test_delete_api_failure_enters_wait_then_blocked`、GC 测试 |
| 真实 OSS virtual-host / 115 自定义 endpoint | 真实 115：`fhnfile.oss-cn-shenzhen.aliyuncs.com` |
| OSS callback base64 | 真实 115 上传；`OssClient._encode_callback` |
| Multipart `sequential` + `x-oss-enable-sha1` | 真实 115 Multipart 验证（否则 115 不登记） |

## 2. 本地指纹（需求 3.3、6.2）

| 边界条件 | 验证 |
|---|---|
| 空文件 SHA1 | `test_empty_file` |
| 前 128 KiB 边界（127/128/129 KiB） | `test_prefix_boundary` |
| 任意区间摘要、闭区间、越界 | `test_region_inclusive_boundaries`、`test_region_invalid_range` |
| 大文件有界内存 | `test_region_large_bounded` |
| 流式迭代器/总长度不符 | `test_hash_stream_*` |
| 符号链接默认拒绝 | `test_symlink_rejected_by_default` |
| FIFO/非普通文件不阻塞 | `test_non_regular_file_rejected`、`test_fifo_rejected_without_blocking` |
| 哈希期间内容/身份变化 | `test_unstable_file_detected`、`test_replaced_file_detected` |
| 进度回调（空/未知总长） | `test_progress_*` |
| SHA1+BLAKE3+大小联合复用判断 | `test_match_and_identity`、pipeline 内容去重 |

## 3. ZFS（需求 2.1、2.2、3.3、4.x）

| 边界条件 | 验证 |
|---|---|
| 固定 argv、无 shell 注入 | `test_dataset_guid_and_argv_exactness`、`test_create_snapshot_exact_commands` |
| 非法 dataset/snapshot/tag/property 不执行命令 | `test_invalid_property_or_name_never_runs_a_command` 等 |
| 任务快照命名与非法 task_id | `test_snapshot_name*` |
| GUID/creation 查询与字符串精度 | `test_dataset_guid_and_argv_exactness` |
| hold 幂等、hold 失败、创建后回滚清理 | `test_ensure_hold_idempotent_when_present`、`test_hold_failure_raises_zfs_hold_error`、`test_create_and_hold_cleans_up_when_hold_fails` |
| 外部 hold 阻止销毁，release 后销毁 | `test_destroy_refuses_foreign_hold`、`test_foreign_hold_blocks_destroy_until_released` |
| 禁止递归销毁、仅单快照 | `test_destroy_single_non_recursive_snapshot`、`test_recursive_destroy_rejected_by_mock` |
| `zfs diff -FH` 的 + - M R、文件类型列、硬链接 (+N) | `test_parse_diff_all_change_types_and_escapes` |
| libzfs `\0040o`/`\xHH`/反斜杠转义 | `test_unescape_variants`、`test_escaped_paths_roundtrip_through_mock_diff` |
| 空/畸形 diff 输出 | `test_parse_diff_empty_and_blank_lines`、`test_parse_diff_malformed_raises` |
| 基线缺失：diff 失败后应全量核对 | `test_mock_zfs_rich_tree_publication_and_gc` 中对缺失快照抛 `ZfsError` |
| 快照路径 `.zfs/snapshot` 可读 | `test_snapshot_mount_path_and_subdirs` |
| `snapdir=disabled` 报告部署故障 | `test_snapshot_mount_path_snapdir_disabled`、`test_check_environment_snapdir_disabled` |
| 子目录越界/符号链接逃逸拒绝 | `test_snapshot_mount_path_rejects_bad_subdir`、`...symlink_escape` |
| 设备/工具/Dataset 不可用报告而不崩溃 | `test_check_environment_reports_all_problems` |
| 快照销毁后路径不可读 | `test_mock_zfs_rich_tree_publication_and_gc` |
| Mock 完全 CLI 语义（创建/GUID/holds/diff/物化） | `tests/unit/test_zfs_mock.py` 18 项 |

## 4. SQLite（需求 7.1–7.6、12.2）

| 边界条件 | 验证 |
|---|---|
| 空库建表、schema version、幂等迁移 | `test_schema_creation_and_metadata`、`test_migration_is_idempotent` |
| 拒绝更高 schema 版本 | `test_newer_schema_version_is_rejected` |
| 必需列/FK/CASCADE/CHECK | `test_required_columns`、`test_foreign_keys_and_cascade_rules`、`test_check_constraints_are_enforced` |
| WAL/只读连接/并发读 | `test_pragmas_and_schema`、`test_concurrent_read_while_writer_transaction_open` |
| 单写队列、背压、异常回滚、排空关闭 | `test_write_queue_*` |
| 一致性副本、损坏候选拒绝 | `test_backup_to_creates_verified_copy`、`test_atomic_switch_refuses_invalid_candidates` |
| 原子切库失败回滚 | `test_atomic_switch_rolls_back_on_rename_failure` |
| 路径 `.`/`..`/重复分隔符/非 UTF-8 | `test_normalize_relative_path`、pipeline |
| BASE+增量+删除+重加的完整视图 | `test_snapshot_chain_view_and_duplicate_detection` |
| 非相邻快照六类差异 | `test_compare_snapshots_classification` |
| 前缀分页/原始字节搜索 | `test_view_pagination_prefix_and_search` |
| 硬链接 inode 反查 | `test_stats_inode_paths_and_hardlinks` |
| 对象可达性/清单根 | `test_reachability_and_manifests` |
| 删除快照级联、历史保留 | `test_delete_snapshots_cascades_and_preserves_history` |
| 3000 条批量事务数量约束 | `test_batch_insert_of_three_thousand_entries_uses_few_transactions` |
| 当前 `files` 视图刷新 | `refresh_files` + pipeline `current_file_count` |
| 账本任务中断/提交/操作/GC/fault/pin/config | `tests/unit/test_database_ledger.py` |

## 4.1 执行器/限流（本轮新增）

| 边界条件 | 验证 |
|---|---|
| 115 账号级 FIFO 请求队列（API+OSS） | `test_scheduler.py`、`test_http_429_is_retried_with_backoff` |
| 指数退避/抖动/Retry-After/全局冷却 | `test_policy_exponential_cap_and_retry_after`、`test_global_cooldown_blocks_next_request` |
| 业务限流码/“访问上限”重试 | `test_business_rate_limit_is_retried` |
| 目录索引发布后崩溃恢复 | `test_crash_after_catalog_published_recovers_local_index` |
| 提交意图后、上传前崩溃 | `test_crash_before_catalog_upload_leaves_uncertain_not_new_generation` |
| 切库后账本未更新 | `test_crash_after_switch_completes_ledger_reconciliation` |
| 备份执行器提交后崩溃并继续 | `test_backup_crash_after_catalog_recovers_and_next_backup_continues` |
| GC 删除确认前重启 | `test_gc_state_survives_restart_before_confirmation` |
| 空源/零字节/普通文件备份 | `test_backup_then_restore_and_incremental` |
| 内容未变不重传、变化只传变化文件 | 同上 |
| 单文件/目录恢复、符号链接/空文件 | `test_backup_then_restore_and_incremental`、`test_restore_symlink_without_data_object` |
| 文件级 DEK/AEAD/随机访问 | `test_file_crypto.py` |
| 扫描器非 UTF-8/硬链接/FIFO | `test_backup_scanner.py` |
| 小文件合包精确容量/尾包 | `test_pack_small_files_exact_block_boundary` |
| 大文件跨逻辑块打散 | `test_split_large_file_across_logical_blocks` |
| 合包对象 GC 成员引用 | `test_packed_object_retained_while_any_member_referenced` |
| 上传生产者/上传线程有界队列 | 备份执行器上传 worker + 队列背压 |
| 真实 SIGKILL 后未决提交恢复 | `test_kill9_after_catalog_publish_recovers` |
| 远端对象缺失后当前版本重传 | `test_missing_remote_object_is_reuploaded_as_new_current_version` |
| 不完整历史快照清理/后继重写 BASE | `test_purge_incomplete_historical_snapshot_and_rebase_successor` |
| SQLite 副本缺失/catalog 版本无效 | `test_catalog_without_complete_sqlite_is_invalid` |
| SMTP 通知/密码密封 | `test_smtp_message_and_runtime_sealing` |
| 真实 ZFS via SSH proxy（测试专用门） | `test_zfsbox_remote.py`、`test_zfs_ssh_gate.py`（需 ZFSBOX env + `NASB_ZFS_SSH_TEST=1`） |
| 真实主机 ZFS + 真实 115 完整链路 | `scripts/full_zfs_delivery_test.py`（新测试容器） |
| 真实 Chromium UI 验收 | `scripts/ui_browser_acceptance.py`（测试 Web 容器） |
| 密钥不可更换/清除 | `test_repository_key_cannot_be_replaced_or_cleared` |
| 周期 SQLite 维护调度 | `test_scheduler_schedules_periodic_db_maintenance` |
| 1M 路径合成压测 | `scripts/synthetic_benchmark.py` |

## 5. 远程快照（需求 4、8、12.3、12.4）

| 边界条件 | 验证 |
|---|---|
| 目录索引发布后重新下载认证 | `test_publish_and_read_catalog` |
| 清单/SQLite 副本加密（AES-GCM 流） | `test_stream_*`、`test_repair_index_from_committed_catalog`、真实 115 pipeline |
| 目录索引被篡改/被替换 | `test_catalog_tamper_detection`、`test_repair_index_from_committed_catalog` |
| N=3 增长不淘汰，第 4 个才淘汰 | `test_compaction_and_gc`、`test_retention_growth_then_lower_to_one` |
| 调低上限自动独立合并 | `test_retention_growth_then_lower_to_one`、Web 设置 |
| N=1 时链首转完整 BASE | 同上 |
| 合并从候选库完成，成功后才切库 | `compact()` + `test_compaction_and_gc` |
| 合并失败保留旧目录索引 | 候选副本设计；`compact` 异常路径 |
| 旧目录索引先删除，再回收依赖 | GC 排序 + `test_compaction_and_gc` |
| 回退窗口内不删除旧索引/对象 | `test_rollback_window_blocks_catalog_and_object_deletion` |
| 活动恢复 pin 保护目录和数据 | `test_active_restore_pin_keeps_data_objects` |
| 删除受理后必须二次确认 | `test_delete_api_failure_enters_wait_then_blocked` |
| 对象仍可见时反复确认，预算后 BLOCKED | `test_gc_blocked_when_delete_cannot_be_confirmed` |
| 未知/冲突不删除 | `_discover_superseded_catalogs` 跳过不可读目录；删除验证 UNKNOWN 不删除 |
| 旧目录自动发现（防孤儿索引） | `_discover_superseded_catalogs`；真实 115 测试只保留当前 catalog |
| 恢复点为空/空源视图 | `test_mock_zfs_empty_source_snapshot` |
| 本地 SQLite 损坏后从目录副本修复 | `test_repair_index_from_committed_catalog` |
| 真实 115 删除/合并全链路 | `NASB_REAL_115=1` pipeline（见下） |
| 多仓库共享账号授权失效 → WAIT_AUTH | TokenManager 状态 + Web 设置页展示 |

## 6. Web 控制台（需求 10）

| 边界条件 | 验证 |
|---|---|
| 首次初始化单管理员 | `test_setup_login_and_guard`、`test_single_admin_and_password_change` |
| 已有管理员时 /setup 重定向 | `test_setup_login_and_guard` |
| 未登录页面跳转、API 401 | `test_setup_login_and_guard` |
| 登录失败锁定 | `test_login_lockout_and_sessions` |
| 会话过期/删除 | `test_session_expiry` |
| CSRF 缺失拒绝 | `test_csrf_rejection_and_settings_audit` |
| 敏感操作二次确认 | 任务退役/保留上限/合并/修复/密钥路由 |
| 审计独立持久化、脱敏 | `test_csrf_rejection_and_settings_audit`、`test_audit_log` |
| 任务创建固定源/目标 | `test_create_task_with_mock_zfs` |
| 快照浏览/任意非相邻比较/旧侧下载入口 | `test_repo_pages_browse_compare_restore` |
| 恢复历史版本/下载钩子 | `test_repo_pages_browse_compare_restore` |
| 设置 115 凭据/保留/告警 | `test_csrf_rejection_and_settings_audit` + 页面 |
| Web 页面渲染（Dashboard/任务/快照/恢复/存储/设置/审计/告警） | `test_repo_pages_browse_compare_restore`、Web smoke |

## 7. 仍未覆盖/限制

以下能力仍有缺口，不能视为已验收：

- 真实 OpenZFS 宿主：按要求继续 MockZfsRunner，宿主断电未测。
- 真实 SIGKILL 已由 `test_kill9_backup.py` 覆盖；异常注入覆盖其他提交/GC 窗口。
- 创建时间/NFSv4 工具真机兼容性：按用户确认先 Mock/代码级验证；创建时间差异报告未实现。
- 文件打散/小文件合包：容量边界、尾包、GC、恢复已验证；超大对象/超多成员压测未做。
- 合成索引：1M 路径/1.01M 版本通过本地压测；真实 NAS 扫描/115 配额仍需真机。
- 恢复文件级检查点：按设计只保留暂停/取消；重启从头处理未完成文件。
- KEK 轮换：按设计禁止；密钥首次设置后不可更改/清除。
- 115 配额/回收站空间释放、真实账号目录上限、持续数小时限流后的自动任务续跑。

## 8. 真实 115 + Mock ZFS 最近证据

**历史开发容器 Shell。**

```bash
NASB_REAL_115=1 python -m pytest tests/integration/test_mock_zfs_pipeline.py -q -s
# 2 passed in 111.18s

NASB_REAL_115=1 python -m pytest tests/integration/test_backup_restore.py -q -s
# 9 passed in 411.09s
```

覆盖：

- MockZfsRunner：快照创建/hold、`.zfs/snapshot` 路径、release/destroy、缺失快照 diff 异常。
- 富树：空文件、目录、相对/绝对/悬空符号链接、硬链接、空格/制表符/非 UTF-8 路径、重命名、删除、仅属性变更、空源视图。
- 执行器：真实 115 PutObject/Multipart、文件级 AES-GCM、增量复用、自动保留合并、单文件/目录恢复、SHA1/BLAKE3 校验、崩溃后恢复目录索引。
- 打散/合包：精确 block 容量、超出/相等边界、尾包、段偏移、跨对象恢复、合包对象 GC 保留。
- 测试结束递归清理唯一根目录；确认无 `nasbackup-` 残留。

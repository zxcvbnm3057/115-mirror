# NAS 115 Backup — 交付核对 Checklist

> 历史交付记录，非当前部署指南。当前部署及验收以 [部署](../DEPLOYMENT.md) 和 [边界测试](../BOUNDARY_TESTS.md) 为准，下面的旧模式与成绩不能证明当前部署已验收。

依据：[历史需求 v2.5](requirements-v2.5.md)。状态说明：

- ✅ 已实现并有对应测试/真机证据
- 🟡 已实现但只完成部分验证，或真机拓扑未覆盖
- ⚪ 已由需求方确认接受的设计/范围限制
- ❌ 未实现或未验证，不可宣称验收通过

当前结论：

```text
代码功能：基本完成，可进入真实部署联调
生产验收：未签字（见第 15 节与“剩余验收”）
```

最近验证：

```text
离线全量（新测试容器）：293 passed, 1 skipped, 107.37s
真实 115 备份/恢复：9 passed, 411.09s
真实 115 远端索引链路：2 passed, 111.18s
zfsbox 真实 ZFS 命令：1 passed, 139.38s
新测试容器完整 pytest：293 passed, 1 skipped, 107.37s
新测试容器完整真实链路：ok=true；first_files=5, first_uploaded=4, second_uploaded=1, restore_files=5, retention_points=1, integrity_checked=8
真实 Chromium UI：18 项页面/表单/下载/退出全部通过
SMTP 真实网关：应用 AlertService 测试发送成功
```

---

## 0. 交付物

| 项目 | 状态 | 证据/位置 |
|---|---|---|
| Python 服务代码 | ✅ | `app/` |
| 单元/集成测试 | ✅ | `tests/`，293 passed |
| Dockerfile | ✅ | 当时的 `Dockerfile`；`docker build -t nasbackup:delivery .` 成功 |
| Docker Compose | ✅ | 当时的 `docker-compose.yml`；`docker compose config` 通过 |
| 部署环境变量 | ✅ | 当时的 `.env.example`；仅发布地址/端口两项 |
| 配置示例 | ✅ | 当时的 `config/config.example.toml` |
| 边界/测试矩阵 | ✅ | [边界情况记录](boundary-cases.md)、[历史测试矩阵](boundary-test-matrix.md) |
| zfsbox 测试说明 | ✅ | 当时的 `zfs.md` 和 `tests/integration/test_zfsbox_remote.py`；两者已移除 |
| 完整主机 ZFS 测试 | ✅ | `scripts/full_zfs_delivery_test.py`；新测试容器挂载 `/data`、`/backup`、快照视图 |
| 真实浏览器 UI 验收 | ✅ | `scripts/ui_browser_acceptance.py`；Chromium 逐页操作，含 token 导入/任务/快照/恢复/下载/退出 |
| SMTP 配置/通知 | ✅ | Web `/settings`；`app/web/alerts.py` |

---

## 1. 项目目标

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 1.1 | 文件级独立加密 | ✅ | 每文件随机 DEK，`app/crypto/file.py`；单文件测试 |
| 1.2 | 基于内容 Hash 的增量检测 | ✅ | SHA1+BLAKE3；`app/backup/engine.py`、`test_backup_restore.py` |
| 1.3 | 基于时间戳的快照管理 | ✅ | 逻辑快照、源 ZFS 快照时间、保留/合并 |
| 1.4 | 自动快照淘汰与历史合并 | ✅ | `RemoteSnapshotService.compact`、GC；真实 115 测试 |
| 1.5 | 完整/单文件/目录恢复 | ✅ | `app/restore/engine.py`；真实 115 恢复测试 |
| 1.6 | 115 上传及断点续传 | ✅ | 真实 115 PutObject/Multipart/Range/续传测试 |
| 1.7 | 本地索引、远端完整性校验 | ✅ | SQLite 索引、目录索引/清单、`scan_integrity` |
| 1.8 | Web 管理及进度 | ✅ | Dashboard/Tasks/Running/Snapshots/Restore/Storage/Settings/Audit/Alerts |

---

## 2. 部署环境

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 2.1 | TrueNAS SCALE 25.10 / Docker / Custom App | 🟡 | Compose/Docker 就绪；**真实 TrueNAS 部署未执行** |
| 2.2 | 源 Dataset 只读挂载，恢复目标可写 | 🟡 | Compose 示例已配置；需按实际路径调整并真机验证 |
| 2.3 | OpenZFS 用户态兼容、`/dev/zfs` | 🟡 | 本机/容器无 ZFS 模块；zfsbox 命令测试通过；生产宿主未验 |
| 2.4 | 容器重启可读取同一快照 | ✅/🟡 | ZFS 适配器/GUID/hold；本地/NFS/SSHFS 自适应路径已单测 |
| 2.5 | 子 Dataset 边界跳过并报告 | ✅ | `SnapshotScanner` 跳过 mountpoint；测试 |
| 2.6 | 源 Dataset/子目录身份固定 | 🟡 | Dataset GUID 校验；子目录身份持久化未完整落库 |
| 2.7 | 任务专属 hold/命名前缀/单快照销毁 | ✅ | `app/snapshot/zfs.py`；真实 zfsbox 测试 |
| 2.8 | 任务/仓库级写锁、忙合并 | ✅ | `RemoteSnapshotService` 锁、Web job 锁、调度器忙跳过 |
| 2.9 | 启动放弃旧备份、对账未决提交 | 🟡 | 备份开始/恢复路径有 `interrupt_running_tasks` + `recover_commits`；Web 提供手动全仓库对账；启动不自动全仓库执行 |
| 2.10 | pre/post 快照钩子首版禁用 | ⚪ | 未开放配置/执行入口，符合首版禁用 |

---

## 3. 核心备份逻辑

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 3.1 | 每个普通文件版本独立加密、独立元数据 | ✅ | 每文件 DEK/对象；`file_contents`/`content_segments` |
| 3.2 | 零字节文件无密文对象 | ✅ | 备份/恢复测试空文件 |
| 3.3 | 文件可单独下载、校验、解密 | ✅ | 单文件恢复、浏览器流式下载 |
| 3.4 | 历史版本可恢复 | ✅ | 逻辑视图/历史版本测试 |
| 3.5 | 不同文件无解密依赖、不做跨文件分块去重 | ✅ | 每文件独立 DEK；仅同路径内容复用 |
| 3.6 | 首次全量、后续 `zfs diff` | ✅/🟡 | 代码实现 diff + 全量 fallback；真实 ZFS 仅命令层验证 |
| 3.7 | 有界生产/上传队列、上传 N 时准备 N+1 | ✅ | `BackupExecutor` 生产/上传线程 + 有界 `queue.Queue` |
| 3.8 | 上传后按一次文件信息校验 SHA1 | ✅ | 上传管理器 + 115 真实测试 |
| 3.9 | 删除路径写 DELETE、旧快照仍可恢复 | ✅ | 增量测试、远端测试 |
| 3.10 | 目录增删改/重命名不漏后代 | ✅ | diff 目录/重命名/硬链接自动全量 fallback |
| 3.11 | 明文 SHA1+BLAKE3 比对、属性变化入库 | ✅ | `Fingerprinter`、entry_versions |
| 3.12 | 周期全量 Hash（默认 30 天） | ✅ | `full_hash_interval_days`，到期强制全量测试 |
| 3.13 | 完整扫描确认空源才允许空视图 | ✅ | 空源测试；扫描错误禁止提交 |
| 3.14 | 类型互转、大小写、非 UTF-8 路径 | ✅ | 路径 BLOB/字节；测试覆盖 |
| 3.15 | 硬链接、特殊文件、稀疏文件策略 | ✅/🟡 | 硬链接独立普通文件，FIFO 跳过；真实宿主未验 |
| 3.16 | 权限/ACL/mtime/创建时间 | 🟡 | mode/uid/gid/mtime、POSIX/NFSv4 raw ACL；创建时间差异报告未实现 |

---

## 4. 快照管理

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 4.1 | 远端目录布局/随机对象名 | ✅ | `RemoteLayout`、测试 |
| 4.2 | 逻辑快照完整视图 | ✅ | 链式 BASE→INCREMENTAL、视图重建测试 |
| 4.3 | 保留仅通过 `max_remote_snapshots` | ✅ | 无指定快照删除入口；测试 |
| 4.4 | N 上限、从链首淘汰、N=1 | ✅ | `compact`、`test_backup_honours_retention_limit` |
| 4.5 | 合并保留原内容/属性、更新可达引用 | ✅ | compact 测试；合包对象 GC 测试 |
| 4.6 | 回退窗口/GC 隔离/恢复固定引用 | ✅ | retention 参数、pins、GC 状态测试 |
| 4.7 | 原子提交：清单→SQLite→目录索引→切库 | ✅ | 发布顺序、崩溃恢复测试 |
| 4.8 | 认证目录索引/副本/分叉检测 | 🟡 | 认证、摘要、代次校验；完整分叉/回滚检测未专项真机 |

---

## 5. 客户端加密

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 5.1 | 本地加密、115 不接触明文 | ✅ | 文件/清单/DB 副本均在本地加密 |
| 5.2 | AES-256-GCM、固定记录、独立 DEK | ✅ | `NBFILE1` 格式、随机访问、测试向量 |
| 5.3 | nonce/AAD/记录号/结束记录 | ✅ | `app/crypto/file.py`；篡改测试 |
| 5.4 | 零字节无密文 | ✅ | 备份/恢复测试 |
| 5.5 | 密文对象布局/重建确定性 | ✅ | 加密源可随机访问；上传续传 |
| 5.6 | 密钥导出/恢复包 | ✅ | Argon2id + AES-GCM 恢复包、CLI/Web |
| 5.7 | 密钥版本/轮换 | ⚪ | 需求方确认**禁止密钥替换**；仓库密钥不可变，恢复包仅空白实例导入 |
| 5.8 | 密钥丢失风险提示 | ✅ | Web 设置提示；密钥不可清除 |
| 5.9 | 本地密钥静态保护 | ✅ | 0600 local secret + AES-GCM 密封 |

---

## 6. 115 网盘接口

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 6.1 | OAuth 换码/轮换 refresh/终态处理 | ✅ | 真实 115 token 流程、fake 测试 |
| 6.2 | 目录/列表/分页/固定排序 | ✅ | Open115Client、真实测试 |
| 6.3 | upload/init/resume/get_token | ✅ | 真实 PutObject/Multipart |
| 6.4 | 秒传、sign_check、OSS callback | ✅ | 真实 115 测试 |
| 6.5 | OSS V1 签名/自定义域名/回调 base64 | ✅ | 真实 115 测试 |
| 6.6 | Multipart/ListParts/Abort/续传 | ✅ | 真实 115 + fake 故障 |
| 6.7 | Complete 结果未知对账 | ✅ | fake 故障测试；真实测试 |
| 6.8 | 上传后 SHA1/大小/父目录校验 | ✅ | 上传管理器 + 真实 115 |
| 6.9 | downurl/Range/URL 过期 | ✅ | 真实 Range 测试 |
| 6.10 | 删除按父目录/ID、受理不等于完成 | ✅ | 真实 GC 删除确认 |
| 6.11 | 分片/对象大小预检 | ✅ | 配置预检；5 GiB/账号上限未真机 |
| 6.12 | transfer_config.rate / `x-oss-traffic-limit` | ✅ | UploadManager/OSS |
| 6.13 | 文件打散 | ✅ | 精确 block 边界、真实 115 恢复 |
| 6.14 | 小文件合包 | ✅ | 精确容量/尾包/合包 GC/真实 115 |
| 6.15 | 合包 Range 恢复 | ✅ | 恢复测试 |
| 6.16 | 115 配额/回收站空间释放 | ⚪ | 需求方确认作为可接受设计；未真机验证 |

---

## 7. 本地数据库与索引

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 7.1 | SQLite WAL/批量/缓存/SSD | ✅ | `Database` pragmas、WriteQueue |
| 7.2 | 正式索引/独立账本表设计 | ✅ | `schema.py`、7.2 表全部实现 |
| 7.3 | 临时扫描/工作队列表不落 SQLite | ✅ | 扫描流式/内存队列；候选索引临时库 |
| 7.4 | 大索引查询/分页/复合索引 | ✅ | 1M 路径合成压测；真实 NAS 未测 |
| 7.5 | 完整性检查/checkpoint/vacuum | ✅/🟡 | 切库前检查、CLI、调度器周期；真实大规模未测 |
| 7.6 | 云端加密 SQLite 副本 | ✅ | 发布前上传/认证；真实 115 |
| 7.7 | SQLite 修复/重建/接续 | ✅/🟡 | `repair_index_from_catalog`、Web repair；重建 UI 未完整 |
| 7.8 | 切库原子性/intent/`.prev` | ✅ | DB 测试、SIGKILL 测试 |
| 7.9 | 正式索引不可用时暂停写/GC | ✅ | 恢复/错误路径 |

---

## 8. 远端数据管理

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 8.1 | 远端目录扫描/本地远端比对 | ✅ | `scan_integrity` |
| 8.2 | 文件丢失/损坏检测 | ✅ | 父目录列表 ID/名称/SHA1；缺失/损坏故障 |
| 8.3 | 上传状态/目标身份检查 | ✅ | 上传验证、layout verify |
| 8.4 | 目标目录移动/删除/替换暂停 | ✅ | `RemoteTargetLostError`、layout verify |
| 8.5 | 对象故障登记/受影响路径 | ✅ | `object_faults`、active faults |
| 8.6 | 当前版本缺失对象补传 | ✅ | 缺失对象下次备份重新加密上传测试 |
| 8.7 | 历史版本修复 | ⚪ | 按确认不修复旧版本；不完整历史可清理 |
| 8.8 | 孤立对象/无引用清理 | 🟡 | GC 可达性/旧目录清理；任意孤立对象扫描未完整 |
| 8.9 | 仓库完整性检查 | ✅ | `remote verify` |
| 8.10 | 授权失效账号级 WAIT_AUTH | ✅ | TokenManager/任务阻塞路径 |
| 8.11 | 删除独立任务/双重确认 | ✅ | GC 状态机、`WAIT_DELETE_CONFIRMATION` |
| 8.12 | 不完整历史/无 SQLite 版本清理 | ✅ | catalog SQLite 完整性校验、历史清理测试 |

---

## 9. 恢复功能

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 9.1 | 整份恢复 | ✅ | RestoreExecutor + 真实 115 |
| 9.2 | 单文件/搜索/历史版本 | ✅ | Web 浏览/下载、恢复测试 |
| 9.3 | 目录恢复 | ✅ | prefix restore |
| 9.4 | 不依赖源 NAS | ✅ | 仅远端对象 + SQLite |
| 9.5 | 单文件不下载完整快照 | ✅ | 段/Range 读取 |
| 9.6 | 历史版本独立恢复 | ✅ | 逻辑视图 |
| 9.7 | 密钥/元数据独立备份 | ✅ | 恢复包/SQLite |
| 9.8 | 暂停/继续/取消 | ✅ | 恢复任务控制 |
| 9.9 | 流式解密/有界内存/不落整份临时文件 | ✅ | 直接写目标、浏览器最后段校验 |
| 9.10 | 冲突/失败清单/继续其他路径 | ✅ | RestoreReport |
| 9.11 | 目标盘独占/文件级重启检查点 | ⚪ | 按确认只保留暂停/取消；检查点未实现 |
| 9.12 | 权限/ACL/UID/GID/root755 | ✅/🟡 | POSIX/NFSv4 raw xattr、root 模式；TrueNAS ACL 未真机 |
| 9.13 | 符号链接/空文件/创建时间 | ✅/🟡 | 链接/空文件；创建时间差异报告未实现 |

---

## 10. Web 管理界面

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 10.1 | Dashboard | ✅ | 页面/测试 |
| 10.2 | Backup Tasks 创建/设置/禁用/退役/立即备份 | ✅ | Web 路由/测试 |
| 10.3 | Running Tasks 当前阶段/文件/容量/速度/重试 | 🟡 | 进度/阶段/错误；精确速度/ETA 未完整 |
| 10.4 | Snapshots 浏览/比较/旧侧下载/合并进度 | ✅ | 非相邻比较、下载 |
| 10.5 | Restore 整份/单文件/目录/搜索/历史 | ✅ | 页面/任务 |
| 10.6 | Storage 配额/对象/索引/GC | ✅/🟡 | 基本统计；孤立对象/耗尽预估未完整 |
| 10.7 | Settings 115/密钥/资源/日志/保留/告警/打散合包 | ✅/🟡 | 大部分可 Web；支持直接导入外部 AccessToken + RefreshToken；真实浏览器验证 18 项 UI 操作 |
| 10.8 | 单管理员/PBKDF2/会话/锁定/CSRF/审计 | ✅ | auth/audit 测试 |
| 10.9 | Webhook/SMTP 告警 | ✅ | SMTP 真实发送成功；Webhook 代码/测试 |
| 10.10 | 敏感操作二次确认/审计 | ✅ | 设置/退役/恢复/清理 |
| 10.11 | 115 OAuth 页面流程 | ✅/🟡 | 真实 token/API；完整浏览器 OAuth 回调未自动化 |

---

## 11. 性能与资源

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 11.1 | 大文件/大量小文件/多任务 | ✅/🟡 | 流式/队列；真实百万文件 NAS 未测 |
| 11.2 | 可配置并发 | ✅ | 账号并发/队列/下载并发 |
| 11.3 | 有界内存、无数据临时文件 | ✅ | 加解密/上传/恢复/浏览器流式 |
| 11.4 | 候选上传队列/背压 | ✅ | `queue.Queue(maxsize=upload_queue_max_items)` |
| 11.5 | 内存上限/背压 | 🟡 | 队列/内存预算配置；未做全链路峰值压测 |
| 11.6 | 分片/逻辑块边界 | ✅ | 真实 115/打散合包测试 |
| 11.7 | 百万/千万级索引 | ✅/🟡 | 1M 合成：插入 127.6s、视图 16.3s、DB 284.9MiB；真实扫描未测 |
| 11.8 | 断点续传/重启 | ✅ | 115 resume、SIGKILL 恢复 |

---

## 12. 异常处理与数据安全

| # | 要求 | 状态 | 核对证据/说明 |
|---|---|---|---|
| 12.1 | 任务持久化阶段/错误/检查点 | ✅/🟡 | 任务/账本状态；恢复文件级检查点未做 |
| 12.2 | 暂态错误有界重试 | ✅ | 115 FIFO/指数退避；SIGKILL |
| 12.3 | 未决写入先对账 | ✅ | `recover_commits`、SCAN 清理 |
| 12.4 | 空间不足 ABORTING/清理 | ✅/🟡 | 代码路径；真实配额不足未注入 |
| 12.5 | 断电/重启放弃旧备份 | ✅ | MySQL 无；SIGKILL 测试；宿主断电按接受 fallback |
| 12.6 | 本地 ZFS 不可用/基线缺失 | ✅ | 全量 fallback、环境检查 |
| 12.7 | 读取失败禁止提交 | ✅ | scanner errors 阻断 |
| 12.8 | 网络/OAuth/OSS/complete 结果未知 | ✅ | 重试/对账/fake 测试 |
| 12.9 | SQLite 损坏/副本失败 | ✅ | repair/integrity/测试 |
| 12.10 | 远端对象丢失/损坏 | ✅/🟡 | 检测 + 当前版本重传；历史不修复 |
| 12.11 | 合并/GC 失败/重启 | ✅ | GC 状态、compaction 测试 |
| 12.12 | 密钥错误/缺失 | ✅/⚪ | 密钥不可变/恢复包；无轮换 |
| 12.13 | 恢复中断/冲突/空间不足 | ✅/🟡 | 失败清单/暂停取消；检查点接受缺失 |

---

## 13. 推荐项目架构

| # | 要求 | 状态 | 说明 |
|---|---|---|---|
| 13.1 | 模块分层 | ✅ | `cloud115/snapshot/database/backup/restore/web` |
| 13.2 | API/扫描器/上传器/恢复/调度目录 | ✅ | 现有布局命名不同但职责齐全 |
| 13.3 | migrations/frontend 独立目录 | 🟡 | schema 顺序迁移在代码内；前端为 Jinja 模板而非独立 frontend |

架构差异不是功能缺口。

---

## 14. 开发阶段

| 阶段 | 状态 | 证据/说明 |
|---|---|---|
| Phase 0 直连/TrueNAS 联调 | 🟡 | 115 真实；ZFS 命令级 zfsbox；真实 TrueNAS 文件链路未验 |
| Phase 1 基础备份 | ✅ | 增量/加密/队列/SQLite/恢复 |
| Phase 2 快照系统 | ✅ | 浏览/保留/合并/GC |
| Phase 3 恢复系统 | ✅/⚪ | 文件/目录/整份/历史；检查点接受缺失 |
| Phase 4 管理界面 | ✅ | 页面/认证/审计/告警 |
| Phase 5 稳定性/性能 | 🟡 | SIGKILL、故障注入、1M 合成；真实规模/网络未压测 |

---

## 15. 上线验收（需求文档第 15 节逐项）

| # | 验收项 | 状态 | 证据/备注 |
|---|---|---|---|
| 15.1 | 首次/无变更/内容/元数据/删除恢复点 | ✅ | fake115 + 真实 115 |
| 15.2 | 零字节/记录/签名/超限 | ✅/🟡 | 记录/零字节；5GiB/账号上限未真机 |
| 15.3 | 上传/清单/索引/DB 中断只一个提交 | ✅ | SIGKILL/故障注入 |
| 15.4 | 保留 N=3→1、合包 GC | ✅ | retention/GC 测试 |
| 15.5 | TrueNAS 大/小文件耗时/内存 | 🟡 | 新测试容器完整真实 ZFS/115 小规模链路已通过；百万真实文件/内存峰值未测 |
| 15.6 | 队列上限阻塞/取消/秒传一次校验 | ✅ | 队列/上传测试 |
| 15.7 | 备份重启旧队列放弃/差异失败全量 | ✅ | SIGKILL/全量 fallback |
| 15.8 | 上限 3、调到 1、完整恢复 | ✅ | retention 测试 |
| 15.9 | 合并/提交/GC 故障 | ✅ | remote snapshot 测试 |
| 15.10 | SQLite 副本失败/主库损坏/切库断电 | ✅ | repair/SIGKILL |
| 15.11 | 对象删除补传/历史修复/目标移动 | 🟡 | 当前版本重传、目标校验；历史修复按设计不做 |
| 15.12 | 空间不足/超限/删除受理 | ✅/🟡 | 代码/GC；真实配额未测 |
| 15.13 | 文件/目录/链接互转/坏对象/冲突 | ✅/🟡 | fake/真实恢复；坏对象未全量注入 |
| 15.14 | 无新备份调低上限/恢复固定 | ✅ | retention/pin 测试 |
| 15.15 | 加密向量/错口令/格式版本 | ✅ | crypto/recovery pack 测试 |
| 15.16 | 切库/引用/断电 | ✅ | SIGKILL/recover |
| 15.17 | 恢复落位/属性/检查点断电 | 🟡/⚪ | 恢复测试；文件级检查点按设计不实现 |
| 15.18 | UTC/固定偏移调度/pre-post | ✅ | cron 测试；pre/post 禁用 |
| 15.19 | 目录/清单/副本响应丢失/旧索引删除 | ✅ | remote 故障测试 |
| 15.20 | 属性变化复用/云端 SQLite ACL/链接/块边界 | ✅/🟡 | 打散合包/恢复；TrueNAS NFSv4 未验 |
| 15.21 | 最新镜像下载/非相邻比较/GC pin | ✅ | Web/remote 测试 |
| 15.22 | 大于缓冲文件/无临时文件/末尾校验 | ✅ | 流式恢复/浏览器下载；HTTP 代理内存未压测 |

---

## 16. 部署配置核对

### 快照文件访问路径

`zfs.snapshot_access` 支持 `auto`/`local`/`nfs`/`ssh`；`auto` 依次尝试 NFS 直接挂载、远程 shell 用户 SSHFS 挂载、本地路径。配置项为 `nfs_mount_root`、`ssh_mount_root`，均要求包含 `.zfs/snapshot/<snapshot>`。

### Compose 只暴露两个进入 Web 的参数

以下为历史宿主 Compose 参数。

```bash
NASB_WEB_PUBLISH_ADDR=127.0.0.1
NASB_WEB_PORT=8787
```

Compose 不再向容器传应用环境变量。以下均在 Web `/settings` 配置：

- 会话 Cookie 名、会话有效期
- 登录失败上限/窗口/锁定
- Secure Cookie、信任代理头
- 请求体上限
- 115、ZFS 任务、保留策略、资源/日志、告警、密钥、cron、打散/合包

目录结构固定：

```text
/config        # 配置 + 运行数据
/config/data   # 挂载 ./data
/source/...    # 源 Dataset 只读
/restore       # 恢复目标
```

容器内 Web 监听 `0.0.0.0`，端口由 Compose 的 `NASB_WEB_PORT` 传给 `serve --port`。

### 生产部署前必须确认

- [ ] 真实 TrueNAS/Custom App 中 `/dev/zfs` 与匹配的 OpenZFS 用户态。
- [ ] 源 Dataset 只读 bind mount 到应用容器，`snapshot_mount_path` 可读。
- [ ] 恢复目标独立可写挂载。
- [ ] 管理员密码和仓库密钥已备份；密钥不可变。
- [ ] 115 token/OAuth、SMTP 测试通过。
- [ ] 真实 115 小规模备份/恢复演练。
- [ ] 真实 Dataset 性能/容量测试。

---

## 17. 仍需真实环境验收（不阻塞代码交付，但不能宣称生产验收）

1. **TrueNAS/Custom App 真实部署**：真实 Dataset bind mount + 真实 ZFS 内核/用户态。
2. **完整真实文件链路**：真实 NAS 扫描→Hash→加密→115→恢复。  
   zfsbox 仅完成 ZFS 命令级验证；rootless Docker 无 `CAP_SYS_ADMIN`，无法挂载 zfsbox NFS 到 Python 容器。
3. **真实 NFSv4 ACL/创建时间**：TrueNAS 文件和恢复 Dataset。
4. **真实百万文件 NAS 压测**：当前只有 1M 路径本地 SQLite 合成压测。
5. **115 配额/回收站空间释放**：按需求方确认作为可接受设计，不再列为阻塞；如需运营验收再补测。
6. **宿主断电**：按需求方确认允许 fallback 到未完成/损坏备份；容器内真实 SIGKILL 已覆盖。
7. **SSH zfsbox**：仅测试，生产由 `NASB_ZFS_SSH_TEST=1` 显式门禁禁止；不作为生产路径。

---

## 18. 最终签字建议

- [ ] 代码/文档交付：通过（293 passed, 1 skipped）
- [ ] 真实 115 核心链路：通过（9 passed）
- [ ] 真实 ZFS 命令级：通过（1 passed）
- [x] 真实主机 ZFS + 真实 115 小规模完整链路：通过（新测试容器）
- [x] 真实浏览器 UI（本机 ZFS + 真实 115）：通过
- [ ] 真实 TrueNAS 生产部署/百万规模：**待执行**
- [ ] 生产上线：**暂不签字，完成第 17 节 1–4 项后验收**

# NAS 115 Backup — 核心模块

TrueNAS SCALE → 115 网盘加密备份服务的核心模块实现。本仓库按需求文档实现以下六部分，并把它们组织成可测试、可部署的 Python 服务：

1. **115 网盘上传下载模块**：OAuth/token 轮换、秒传/普通上传、Multipart、断点续传、签名挑战、断点下载、Range 读取、上传后按 SHA1 校验、删除受理与对账。
2. **本地文件指纹模块**：有界内存的 SHA1 + BLAKE3 + 前 128 KiB SHA1，支持稳定身份校验与区间摘要。
3. **ZFS 快照操作模块**：固定 argv 的 `zfs` 适配器，创建/GUID/查询/hold/release/diff/单快照销毁/只读快照路径；附完整 `MockZfsRunner`。
4. **SQLite 模块**：按文档 7.2 的正式索引与独立运行账本、版本迁移、WAL、单写入队列、`integrity_check`、一致性副本、原子切库。
5. **远程快照模块**：加密目录索引/清单/SQLite 副本、代次提交、从链首合并淘汰、SQLite 候选库原子切换、基于 115 删除接口的 GC 与二次确认、恢复固定引用、索引修复。
6. **Web 管理控制台**：单管理员认证、会话、CSRF、登录锁定、审计日志、Dashboard、任务、运行状态、快照浏览/比较、恢复浏览、存储、设置。

> 在六个核心模块之上，本轮补齐了可执行备份/恢复执行器、文件级 AES-256-GCM、`zfs diff` 增量与周期全量校验、文件打散/小文件合包、POSIX/NFSv4 ACL、流式恢复/浏览器下载、崩溃恢复、cron 调度、115 账号级 FIFO 队列，以及 Argon2id 恢复包与本地密钥密封。

---

## 目录

```text
app/
├── api/                 # 预留：业务 API 扩展
├── cloud115/            # 115 OAuth/API、OSS、上传、下载、对象存储适配
├── core/                # 跨模块协议
├── hasher/              # SHA1 + BLAKE3 指纹
├── snapshot/
│   ├── zfs.py           # ZFS 适配器
│   ├── mock.py          # MockZfsRunner
│   ├── catalog.py       # 目录索引/清单格式与加密容器
│   ├── layout.py        # 115 远端目录布局
│   ├── stream.py        # 分记录 AES-256-GCM 流容器
│   └── remote.py        # 远程发布/合并/GC/对账/崩溃恢复
├── database/            # schema/manager/index/ledger
├── crypto/file.py       # 文件级 AES-256-GCM + 随机 DEK 包装
├── backup/              # 扫描器与备份执行器
├── restore/             # 单文件/目录恢复执行器
├── web/                 # FastAPI 控制台、认证、审计、模板
├── utils/               # 原子写、锁、流、脱敏
├── config.py
├── errors.py
└── cli.py
tests/
├── fake115/             # 本地 115 Open API + OSS 仿真服务
├── unit/
└── integration/
```

## 快速开始

```bash
python3.11+ -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'

cp config/config.example.toml config/config.toml
# 编辑 config.toml：ZFS dataset、115 app_id/app_secret/redirect_uri

# 首次初始化目录并设置管理员（也可在网页首次打开时设置）
nasbackup init
nasbackup admin set-password --username admin --password-stdin < /dev/stdin

# 运行控制台（默认 127.0.0.1:8787）
nasbackup serve
```

首次打开 `http://127.0.0.1:8787/` 会进入初始化页面。控制台**只允许一个管理员**；用户名/密码以 PBKDF2-HMAC-SHA256 随机盐哈希保存，服务端只保存会话 Token 的 SHA-256。

### 通过已有 token 快速接入 115

支持从如下格式的 `token.yaml` 导入（文件权限应为 0600）：

```yaml
AccessToken = ...
RefreshToken = ...
ExpiresIn = 7200
```

```bash
nasbackup 115 import-token --file token.yaml
nasbackup 115 status --user-info
```

OAuth 授权码流程：

```bash
nasbackup 115 authorize          # 打印 URL + state
nasbackup 115 exchange --code '<code>' --state '<state>' --expected-state '<state>'
```

Web 设置页同样支持 AppID/AppSecret/回调 URI、授权、强制刷新与状态展示。也可以直接把其他工具取得的 **AccessToken + RefreshToken** 粘贴到“从其他工具导入 token”，不需要在本容器重新走授权码流程；导入会覆盖当前凭据，API 遇到失效 access token 时用 refresh token 轮换。刷新严格串行（进程内 + 文件锁），遵守 60 秒频率限制；`40140116/19/20/37` 终止错误会持久化 `auth_required`，不会无效轮询。

## 各模块说明

### 1. 115 上传下载

- **上传**：密文 SHA1/PREID 由调用方提供，`/open/upload/init` 处理秒传（`status=2`）和 `sign_check` 二次认证（闭区间，大写 SHA1）。普通上传使用调度返回的 endpoint/bucket/object/callback；endpoint 缺失时回退到 `/open/upload/get_token` 的 endpoint。
- **OSS 兼容**：`*.aliyuncs.com` 自动使用 virtual-hosted style（`bucket.endpoint`），115 自定义 HTTPS 域名使用返回的 path-style endpoint，不把 bucket 拼进 Host；`x-oss-callback`/`x-oss-callback-var` 按 OSS 要求 base64 编码。
- **Multipart**：Initiate 时携带 `sequential` 与 `x-oss-enable-sha1`，按序上传，使 OSS 生成 115 入库回调所需的整文件 SHA1。分片大小/数量预检，支持同进程 `pick_code + upload_id` 续传、ListParts 核对、Abort；Complete 响应丢失时**只对账不盲目重试**。
- **上传验收**：每个对象完成后用一次 `/open/folder/get_info`（或完整父目录列表）核对父目录、文件名、大小、密文 SHA1，验证通过才放行下一对象。
- **下载**：`downurl` 后校验身份/大小/SHA1，使用 HTTPS Range 断点续传；URL 过期自动重新获取；服务端忽略 Range 时安全从头重试；结束校验长度和密文 SHA1；支持合包对象的区间读取。
- **删除**：按父目录提交明确文件 ID；受理不等于删除，由远程快照模块做双重确认。
- **账号级 FIFO 执行队列**：同一 115 账号的 API/OSS 请求经过 `FifoRequestScheduler` 串行门闩；HTTP 429、业务限流码和“访问上限”消息触发全局指数退避+抖动，尊重 `Retry-After`。重试预算耗尽返回可恢复错误，备份任务转 `BLOCKED` 并保留快照，不导致进程崩溃。

### 2. 指纹

```python
from app.hasher import Fingerprinter
fp = Fingerprinter().hash_file("/path/to/file")
# fp.size, fp.sha1, fp.blake3, fp.prefix_sha1, fp.prefix_size
```

`hash_region(path, start, end_inclusive)` 用于 115 `sign_check`。读取使用 `O_NOFOLLOW`、固定块大小和前后 `fstat` 身份核对；不把整文件装入内存。

### 3. ZFS

`ZfsAdapter` 只调用固定参数数组，绝不使用 shell。支持：

```text
zfs version
zfs get -H -o value guid/mountpoint/snapdir <dataset>
zfs get -H -p -o value guid/creation <snapshot>
zfs snapshot <dataset>@<name>
zfs list -H -p -o name,guid,creation -t snapshot -d 1 <dataset>
zfs holds -H <snapshot>
zfs hold <tag> <snapshot> / zfs release <tag> <snapshot>
zfs destroy <dataset>@<snapshot>          # 仅单个快照，永不 -r
zfs diff -FH <old> <new>
```

`zfs diff -FH` 解析保留原始字节并解码 libzfs 的 `\0040o`/`\xHH`/`\\` 转义，识别 `+ - M R`、`-F` 文件类型列和硬链接 `(+N)` 列。

SSH 远程 `zfs` 传输（zfsbox）仅用于测试：必须显式设置 `NASB_ZFS_SSH_TEST=1`，否则 `ZfsAdapter` 在初始化时直接拒绝。生产路径不启用 SSH 隧道；生产使用本机 `/dev/zfs` 或受支持的真实挂载部署。

`snapshot_mount_path()` 按 `zfs.snapshot_access` 选择文件访问路径：

```text
auto  -> nfs_mount_root -> ssh_mount_root -> local mount_root
nfs   -> 只使用 nfs_mount_root
ssh   -> 只使用 ssh_mount_root
local -> 只使用容器内 mount_root
```

每个 root 都必须包含 `<root>/.zfs/snapshot/<snapshot>`。这样可以直接挂载 NFS，也可以由远程 shell 用户通过 SSHFS 挂载同一数据集，备份任务无需改变。`snapdir=disabled` 会报告部署故障。hold 失败视为固定失败；销毁前检查残留 hold，拒绝递归销毁。

挂载示例：

```bash
# 直接 NFS 挂载
mount -t nfs4 192.168.137.50:/srv/dockerpool/data /nfs/tank/data

# 远程 shell 用户 + 密钥的 SSHFS 挂载
sshfs -o IdentityFile=/run/secrets/zfs_key -o StrictHostKeyChecking=yes \
  zfsadmin@192.168.137.50:/srv/dockerpool/data /sshfs/tank/data
```

SSH 命令传输仍受 `NASB_ZFS_SSH_TEST=1` 测试门禁保护；NFS/SSHFS 文件访问由部署层挂载，不需要把私钥写入镜像。

无 ZFS 的开发/测试环境使用 `MockZfsRunner`（CLI 语义完整，并会物化快照目录）：

```python
from app.snapshot import ZfsAdapter
from app.snapshot.mock import MockZfsRunner
runner = MockZfsRunner()
runner.set_dataset("tank/test")
adapter = ZfsAdapter(settings.zfs, runner=runner)
```

### 4. SQLite

- 正式索引与运行账本**各自独立数据库**；每个仓库一个索引库，账本也可独立恢复。
- 正式表：`index_meta / paths / files / snapshots / snapshot_entries / entry_versions / file_contents / content_segments / objects`。
- 账本：`tasks / catalog_commits / remote_operations / object_faults / restore_pins / restore_entries / gc_candidates / repository_config`。
- `SCHEMA_VERSION=1`，通过 `PRAGMA user_version` + 顺序迁移；拒绝打开比代码更新的库。
- WAL、`synchronous=FULL`、`cache_size=-262144`、`temp_store=MEMORY`、`foreign_keys=ON`、`busy_timeout`。
- `WriteQueue` 单写线程、有界队列、事务提交/回滚；读连接只读 URI。
- `integrity_check` + `backup_to` 流式一致性副本 + `atomic_switch_to` 原子切库（切前验证、写 intent、保留 `.prev`、失败回滚）。
- 逻辑视图用临时表按 BASE→增量链应用 UPSERT/DELETE；快照比较在 SQL 中完成，并按路径分页；对象可达性由视图 → 内容段计算。

### 5. 远程快照

远端布局（根目录由任务固定的 115 文件夹提供）：

```text
objects/<shard>/<object_id>.bin
manifests/<shard>/<manifest_id>.bin
catalogs/<generation>.bin
database-backups/<generation>-<backup_id>.bin
```

- 目录索引是提交记录，绑定 `repo_id`、代次、提交 ID、上代摘要、SQLite 副本与每个恢复点清单。索引发布后下载并重新认证，成功后才切本地库。主密钥经 HKDF 按 `repo_id` 派生独立仓库密钥，仓库之间不共享内容密钥。
- 清单为 gzip JSONL + 头部/条目计数/SHA-256 尾部；SQLite 副本与清单在配置仓库密钥时使用分记录 AES-256-GCM 流加密（96 位记录号 nonce，AAD 绑定头、记录号、长度、结束标记）。未配置密钥时明文（仅建议开发测试，Web 会明确提示）。
- 保留上限 N：未超过 N 不淘汰；第 N+1 个恢复点提交时从链首合并，把新链首重写为完整 BASE 清单，其余保留相对增量。调低上限自动调度独立合并；合并失败保留旧目录索引。
- 合并在候选索引副本上完成，先发布清单/SQLite 副本/新目录索引，再用 `Database.atomic_switch_to` 切换；失败不影响旧视图。
- GC 只删除有明确远端身份且不在当前索引/回退目录/恢复固定引用中的对象。旧目录索引先删除，再回收其依赖；删除必须同时满足：按 ID 查询不存在 **且** 完整父目录列表不含该 ID；否则进入等待，预算耗尽转 `BLOCKED` 并暂停。
- 恢复固定：`pin_restore` / `pin_restore_snapshot`；Web 浏览器下载期间固定目录索引，结束/断开后释放。
- `repair_index_from_catalog()` 下载当前目录索引引用的 SQLite 副本，校验密文 SHA1、AEAD、`integrity_check` 后原子切回。

### 6. Web 控制台

- 单管理员；PBKDF2 哈希；服务端会话；`HttpOnly`/`SameSite=Lax`/可配置 `Secure`。
- CSRF 双提交 + 服务端会话校验；登录失败按用户名+IP 计数并锁定；所有变更操作必须携带令牌。
- 审计日志独立 JSONL（0600、追加、fsync），记录操作者、时间、动作、目标、结果、IP、脱敏详情。
- 告警日志独立 JSONL；备份完成/失败/阻塞等事件写入，并可按配置的 Webhook 或 SMTP 网关异步推送（失败只记警告，不影响主流程）。SMTP 支持 `starttls`/`ssl`/`none`、用户名密码、逗号分隔收件人，密码用本地 0600 Secret 密封。
- 页面：Dashboard、Backup Tasks、Running Tasks、Snapshots（浏览/任意两点比较/下载旧侧）、Restore（浏览/搜索/历史版本/单文件下载钩子）、Storage、Settings、Audit。
- 安全响应头：CSP、X-Frame-Options、nosniff、Referrer-Policy；管理页面默认仅监听本地，建议反向代理 TLS。
- 敏感操作二次确认：退役任务、调低保留上限、手动合并、修复索引、修改仓库密钥、修改管理员密码。

## 测试

```bash
# 全部单元 + 集成测试（含本地 fake115 与 MockZFS，不访问网络）
python -m pytest -q

# 真机能力（需要真实 115 token；会在指定根目录创建并删除测试文件夹）
nasbackup 115 selftest --multipart

# Mock ZFS + 真实 115 的完整本地边界链路（只 mock ZFS）
NASB_REAL_115=1 python -m pytest tests/integration/test_mock_zfs_pipeline.py -q -s

# Mock ZFS + 真实 115 的备份/增量/恢复执行器
NASB_REAL_115=1 python -m pytest tests/integration/test_backup_restore.py -q -s

# CLI 直接执行备份/恢复
nasbackup keys export --repo REPO_ID --out /secure/nasb.nbkey
nasbackup keys import --repo REPO_ID --file /secure/nasb.nbkey
nasbackup backup run --repo REPO_ID
nasbackup restore run --repo REPO_ID --snapshot SNAPSHOT_ID --target /restore/path

# ZFS 真机检查
nasbackup zfs check --dataset tank/your_dataset

# zfsbox SSH 代理真机命令测试（需 zfsbox 运行）
NASB_ZFS_SSH_TEST=1 \
ZFSBOX_SSH_TARGET=root@192.168.137.50 \
ZFSBOX_SSH_KEY=/home/dsh/projects/115/.zfsbox/data/.zfsbox/state/linux-qemu/id_ed25519 \
ZFSBOX_SSH_PORT=12023 ZFSBOX_DATASET=tank/data \
python -m pytest tests/integration/test_zfsbox_remote.py -q -s

# 新测试容器内完整真实 host ZFS + 真实 115 + 恢复链路
docker exec nasbackup-test bash -lc 'cd /work && NASB_ZFS_SSH_TEST=1 PYTHONPATH=/work python scripts/full_zfs_delivery_test.py'
```

真实 Chromium UI 验收：

```bash
docker exec nasbackup-test bash -lc 'cd /work && NASB_UI_PASSWORD=UiTest-123456 python scripts/ui_browser_acceptance.py'
# 18 checks: login/pages/115 import/web settings/task/snapshot/restore search/download/logout
```

测试容器挂载：

```text
/work                 -> 项目源码/token/测试
/srv/dockerpool/data  -> /data
/srv/dockerpool/backup -> /backup
/srv/dockerpool/data/.zfs/snapshot -> /snapview/.zfs/snapshot (rslave)
```

完整本机 ZFS 结果：`first_files=5`、`first_uploaded=4`、`second_uploaded=1`、`restore_files=5`、`retention_points=1`、`integrity_checked=8`、`zfs-2.2.2`。
```

开发测试会启动本地 `tests.fake115.Fake115Server`，实现 OAuth 轮换、目录 CRUD、秒传/签名挑战、PutObject/Multipart、Range 下载、故障注入、异步删除等；不会向真实 115 上传任何内容。

交付核对清单见 [DELIVERY_CHECKLIST.md](DELIVERY_CHECKLIST.md)；边界条件逐项清单（含已测/未测/范围外）见 [docs/BOUNDARY_CASES.md](docs/BOUNDARY_CASES.md)，测试映射见 [docs/BOUNDARY_TEST_MATRIX.md](docs/BOUNDARY_TEST_MATRIX.md)。当前容器无 `/dev/zfs`、无 ZFS 内核模块且无 `CAP_SYS_MODULE`，真实 img 建池不可行；ZFS 层使用 MockZfsRunner，115 层使用真实账号验证。

### 真机验证记录（本次开发环境）

- 真实 115 账号授权后：用户信息、容量查询通过。
- 300,000 字节随机密文：PutObject 上传 → 按 ID 查询 SHA1/大小 → 全量下载校验 → Range `1000..5999` 校验 → 删除并轮询 `get_info` 确认不存在，全部通过。
- 2,109,497 字节随机密文：`sequential + x-oss-enable-sha1` Multipart 上传 → 115 生成文件 → 全量下载与 Range 校验 → 删除确认，全部通过。
- 真实远程快照链路：创建测试根目录 → 提交 generation 1/2（清单 + SQLite 副本 + 目录索引，仓库密钥加密）→ 将上限调为 1 触发合并为 generation 3 → GC 两次确认删除 7 个候选（旧目录索引、旧 SQLite 副本、旧清单、无引用对象）→ 远端仅保留 `3.bin`，恢复点 1 个；测试结束后清理整个根目录。全程使用真实 115 Open API，未使用 mock。
- Mock ZFS + 真实 115 富树端到端：`NASB_REAL_115=1 pytest tests/integration/test_mock_zfs_pipeline.py` 通过（2 passed，约 111s），覆盖空文件、目录、相对/绝对/悬空链接、硬链接、空格/制表符/非 UTF-8 路径、重命名/删除/仅属性变更、空源视图、加密发布、合并与 GC；测试根目录已清理，根列表无 `nasbackup-` 残留。
- Mock ZFS + 真实 115 备份/恢复执行器：`NASB_REAL_115=1 pytest tests/integration/test_backup_restore.py` 通过（9 passed，约 411s）。覆盖真实 PutObject/Multipart 上传、加密文件对象、增量复用、文件打散、小文件合包、合包 GC、目录/文件恢复、SHA1/BLAKE3 校验、崩溃后恢复目录索引；测试根目录已清理。
- 115 限流：账号级 FIFO 队列 + 指数退避；HTTP 429、业务限流码/“访问上限”消息均重试；重试预算耗尽时备份任务进入 `BLOCKED` 并保留快照，不拖垮进程。
- SMTP 实机：`truenas.lan:4725` 可达，EHLO `posthorn`，无 STARTTLS/AUTH。使用发件人 `3627715856@qq.com`、收件人 `zxcvbnm3057@outlook.com`，通过 NASB `AlertService.send_test()` 发送成功；Web 设置页已保存该配置。
- 新增单元/集成覆盖：`zfs diff` 增量与周期全量、POSIX ACL 采集/恢复/root 模式、流式解密无临时文件、cron 固定偏移/补跑/忙合并、Argon2id 恢复包/错误口令/密封密钥、合并链首 BASE 完整视图。
- Token 轮换：真实 `/open/refreshToken` 成功，轮换后的 access/refresh 均已原子保存。

> 真机测试凭据不会写入仓库；`token.yaml`、`data/` 已在 `.gitignore` 中。仓库内不包含任何真实 token。

## CLI 速查

```text
nasbackup init
nasbackup serve [--host H] [--port P]
nasbackup admin set-password [--username NAME] [--password-stdin]
nasbackup hash PATH [--json]
nasbackup zfs check [--dataset DS]
nasbackup repo list
nasbackup 115 import-token --file token.yaml
nasbackup 115 authorize | exchange --code ... | status --user-info | refresh | selftest
nasbackup remote status|compact|gc|verify|reconcile|cleanup-history|pin|unpin --repo REPO_ID
nasbackup keys export --repo REPO_ID --out /secure/nasb.nbkey
nasbackup keys import --repo REPO_ID --file /secure/nasb.nbkey
nasbackup backup run --repo REPO_ID
nasbackup restore run --repo REPO_ID --snapshot SNAPSHOT_ID --target /restore/path
```

## Docker / TrueNAS 部署

```bash
docker compose build
docker compose up -d
```

Compose 只保留两个用于进入 Web 控制台的变量；115 凭据、仓库、ZFS Dataset、保留策略、资源/日志、会话安全、告警、密钥和 cron 均在 Web `/settings` 或任务设置页配置。

```bash
cp .env.example .env
# 编辑 .env：NASB_WEB_PUBLISH_ADDR、NASB_WEB_PORT
docker compose up -d
```

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `NASB_WEB_PUBLISH_ADDR` | `127.0.0.1` | 宿主机发布地址；仅受信任管理网络改为 `0.0.0.0` |
| `NASB_WEB_PORT` | `8787` | 宿主机/容器发布端口 |

Compose 不再传入应用环境变量。会话 Cookie、会话有效期、登录失败锁定、Secure Cookie、代理头、请求体上限均在 Web `/settings` 的“Web 会话与访问安全”中配置。

容器内监听地址固定为 `0.0.0.0`，数据目录固定为 `/config/data`；Compose 只暴露 `./config` 与 `./data` 挂载。备份计划、资源、日志、115、告警、密钥等均可在 Web `/settings`/任务页配置。

要点：

- `privileged: true` + `/dev/zfs` 是 ZFS ioctl 的前提；源 Dataset 以只读方式挂载，恢复目标单独可写。
- 容器内 `zfs` 用户态版本必须与 TrueNAS 宿主内核模块兼容；Dockerfile 安装 Debian 的 `zfsutils-linux`，生产环境应按宿主补丁版本构建/替换。启动时 `nasbackup zfs check` 会报告工具/设备/Dataset/snapdir 问题。
- 管理端口只绑定受信任网络；在反向代理配置 TLS 后设置 `web.secure_cookies=true` 和 `web.trust_proxy_headers=true`。
- `data/` 必须持久化并挂载到 `/config/data`；`config/` 挂载到 `/config`。恢复包/密钥应保存在 NAS 与 115 之外。
- 115 请求经过账号级 FIFO 队列；`115.api_min_interval_seconds`、`rate_limit_*` 控制请求节奏和指数退避。

## 本轮新增执行能力

- **备份执行器** `app/backup/`：ZFS 快照创建+hold、完整快照扫描、SHA1/BLAKE3 比对、文件级 AES-256-GCM（每文件随机 DEK 包装）、只加密/上传变化文件、候选 SQLite 索引构建、远程清单/副本/目录索引提交、原子切库、按上限自动合并、失败保留旧索引、成功保留当前/上一份任务快照。Web“立即备份”和 `nasbackup backup run` 均走该执行器。
- **恢复执行器** `app/restore/`：单文件、目录/整份恢复、符号链接/空文件、权限/mtime、可选数值 UID/GID、指纹校验、不覆盖冲突、失败清单；Web 单文件下载改用真实解密器，`/restore/run` 支持目录/整份恢复。
- **文件加密 / 打散 / 合包** `app/crypto/file.py` + `app/backup/blocks.py`：每文件随机 DEK；启用打散时按逻辑块上限拆成多个对象；启用小文件合包时按扫描顺序装入同一逻辑块，容量计入 64B 逻辑块头、文件密文头/认证开销；等于上限允许加入，超出先封包、队列结束封尾包。SQLite `content_segments` 记录 file_cipher_offset/object_offset。
- **增量与扫描**：备份执行器优先使用 `zfs diff` 只处理文件/符号链接候选；目录变更、重命名、硬链接拓扑、差异失败或达到 `full_hash_interval_days` 时自动全量核对。未变更路径继承上一恢复点，不重算内容。
- **属性/ACL**：扫描记录 POSIX access/default ACL 与 NFSv4 ACL 原始字节；恢复时按记录的 ACL 类型应用并复核，支持 `root:root/0755` 模式清除影响有效权限的 ACL。
- **流式恢复**：密文 Range 直接流式解密后写入最终目标，不再生成整份临时密文/明文；Web 下载同样有界内存，并且最后一段在完整长度/摘要校验通过后才发送。
- **崩溃恢复**：远程 `recover_commits()` 根据运行账本核对已发布目录索引，下载/验证 SQLite 副本并原子切回；备份执行器启动时自动对账，已提交代次不重复提交。GC `WAIT_DELETE_CONFIRMATION` 状态重启后可继续确认。合并链首转 BASE 时物化完整视图，避免丢失继承条目。
- **调度/任务控制**：内置 5 字段 cron（仅 UTC 或固定 UTC 偏移），支持错过一次补跑、仓库忙时合并、暂停/继续/取消；后台执行器统一承载备份、合并、GC、校验、SQLite 周期维护和恢复。
- **上传流水线**：备份生产者负责扫描/明文 Hash/加密头/合包决策，独立上传线程消费有界队列；队列满阻塞生产者，从而在上传对象 N 时准备 N+1，并避免“小文件后紧跟大文件”时的空等。
- **远端缺失修复**：巡检通过 115 父目录列表的 ID/名称/SHA1 判定丢失/损坏；故障对象的当前路径在下次备份时按当前快照重新加密上传，不伪造历史内容。
- **版本完整性**：一个备份版本必须同时具备完整可读的 SQLite 副本；SQLite 缺失/不完整即整个 catalog 版本无效。未上传 SQLite 的文件上传不是可恢复版本。
- **不完整历史清理**：巡检发现历史恢复点引用缺失/损坏对象时，可显式清除该不完整历史快照；其后继快照自动物化为完整 BASE，重新发布目录索引，旧清单/DB副本/对象进入 GC。历史 catalog 的 SQLite 缺失/不完整时，整个 catalog 版本登记删除；当前 catalog 无效时拒绝自动清理并要求修复/回退。
- **密钥不可变**：仓库密钥首次设置后不可更改、不可清除；恢复包仅可在空白实例导入。丢失恢复包和本地 Secret 后无法恢复。
- **手工会话对账**：Web 设置页提供“全仓库对账”，逐个仓库放弃旧任务、核对已发布目录索引并接替本地切库。
- **SQLite 维护**：调度器按 `db_integrity_interval_days` 自动执行 integrity_check、WAL checkpoint，并按空闲页比例 VACUUM。
- **SMTP 通知**：备份完成/失败、BLOCKED/WAIT_AUTH、GC/历史清理异常通过 SMTP 网关发送；Web 设置页配置主机/端口/TLS/认证/发件人/收件人并提供测试邮件。
- **密钥**：主密钥在运行配置中使用本地 0600 Secret 密封保存；Web/CLI 可导出/导入 Argon2id+AES-256-GCM 恢复包（含 repo_id、远端根目录、已知代次/摘要）。
- **115 公共执行队列** `app/cloud115/scheduler.py`：账号级严格 FIFO 请求门（API+OSS 共用）、全局限流冷却、指数退避+抖动、尊重 Retry-After；429/业务限流重试预算耗尽后返回可恢复错误，备份任务进入 BLOCKED 并保留快照。

仍然**未完成/未验收**：

- 恢复文件级检查点/重启续跑：按当前设计只保留暂停/继续/取消；重启后从头处理未完成的文件。
- KEK 轮换：按设计明确禁止；仓库密钥不可更改/清除，恢复包仅用于空白实例。
- 真实 OpenZFS 宿主：zfsbox SSH 的 `version/GUID/snapshot/hold/diff` 已实机通过；完整备份文件读写链路仍未在 zfsbox 上跑通（rootless Docker 内无 CAP_SYS_ADMIN，无法挂载 zfsbox NFS，Python 容器看不到 guest 快照路径），需要宿主/Custom App 提供可读挂载后复测。NFSv4/创建时间、115 配额/回收站仍待真机。
- 百万文件真实 NAS 扫描：仅完成 1M 路径的本地 SQLite/索引合成压测，未做真实 NAS/115 数据压测。
- 历史版本修复：丢失对象只按“当前快照重新上传”处理，不尝试伪造历史版本；不完整历史快照可显式删除，后继快照重写为完整 BASE。

## 安全说明

- 不在日志/异常消息中输出 access/refresh token、AppSecret、STS、pick_code 等；错误与审计详情统一脱敏。
- Token 文件、运行时配置、审计日志均以 0600 创建；仓库密钥只保存在本地 0600 配置中，丢失将无法解密已加密索引。
- 管理界面默认关闭 OpenAPI/文档；单管理员；会话可有界过期；敏感操作二次确认并审计。
- 115 返回的下载 URL 与 OSS 请求不携带 115 Bearer。
- 远端删除只对已记录父目录+文件 ID 的对象执行；未知对象仅报告，不自动删除。

## 已知限制

- 备份执行器使用 `zfs diff` 文件候选，并对目录/重命名/硬链接/异常自动全量核对；大 Dataset 仍需真实 NAS 压测。
- 1M 路径合成索引：插入 127.6s、全视图 16.3s、10k 增量 5.96s、DB 284.9 MiB；真实扫描/115 配额另计。
- 恢复执行器为流式，但 ACL 只覆盖 Linux `system.posix_acl_*` 与 `system.nfs4_acl` 原始 xattr；TrueNAS 的 NFSv4 工具兼容性需真机验收。创建时间无法设置时目前是静默尽力，尚未形成差异报告。
- 文件打散/小文件合包已接入执行器；仍以固定 64B 逻辑块头、按扫描顺序封包，容量按含认证/布局开销计算。
- 恢复检查点/重启续跑按设计未实现；目标盘独占仍由部署者保证。
- 目录索引/清单格式版本为 1；跨版本升级前应导出恢复包并保留旧 SQLite 副本。
- 115 的 OSS 签名目前实现 V1 header 签名（真实账号已验证）；若平台强制 V4，可在 `OssClient` 中扩展。
- 115 重试预算耗尽后任务进入 `BLOCKED` 并保留快照；长时间全局限流后的自动重排队尚未实现。

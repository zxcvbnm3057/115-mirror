# 实现

| 模块 | 代码入口 | 职责 |
| --- | --- | --- |
| ZFS | [`app/snapshot/zfs.py`](../app/snapshot/zfs.py) | 固定参数执行本地 `zfs`、快照身份和挂载视图检查 |
| 备份 | [`app/backup/engine.py`](../app/backup/engine.py) | 快照创建与清理、扫描、文件指纹、加密上传、候选索引 |
| 恢复 | [`app/restore/engine.py`](../app/restore/engine.py) | 分块读取、解密与完整性校验、目录 FD 路径约束、原子落位 |
| 远端仓库 | [`app/snapshot/remote.py`](../app/snapshot/remote.py)、[`catalog.py`](../app/snapshot/catalog.py)、[`layout.py`](../app/snapshot/layout.py) | 提交、认证目录发现、保留合并、远端退休证明及 GC |
| SQLite | [`app/database/index.py`](../app/database/index.py)、[`ledger.py`](../app/database/ledger.py) | 逻辑索引与运行状态；远端备份可重建恢复所需索引 |
| 密钥 | [`app/crypto/keys.py`](../app/crypto/keys.py)、[`app/web/runtime.py`](../app/web/runtime.py) | 密钥格式校验和本地密封存储 |
| 115 | [`app/cloud115/`](../app/cloud115/) | OAuth、分页、下载、上传、OSS 与请求调度；原始接口文本见[接口资料](reference/115/) |
| Web 和 CLI | [`app/web/routes.py`](../app/web/routes.py)、[`app/cli.py`](../app/cli.py) | 管理页面、任务/维护命令及零状态恢复入口 |
| 两层容器 | [`docker-compose.yml`](../docker-compose.yml)、[`Dockerfile.dind`](../Dockerfile.dind)、[`Dockerfile`](../Dockerfile) | 构建外层和内层镜像、传递设备与挂载、Web 启动前预检 |

现场部署参数集中在 [Compose](../docker-compose.yml)。构建内层镜像时，[应用默认配置](../config/config.example.toml)写入 `/config/config.toml`。常用运维命令和执行位置见[部署](DEPLOYMENT.md)，测试记录见[边界测试](BOUNDARY_TESTS.md)。

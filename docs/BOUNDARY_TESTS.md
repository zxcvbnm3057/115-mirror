# 边界测试

## 本地回归

**开发机或开发容器 Shell，当前目录为项目目录。**

```bash
python -m pip install -e '.[test]'
env -u NASB_REAL_115 python -m pytest -q
```

默认使用 fake 115 和 Mock ZFS，不访问真实账号或宿主池。

| 边界 | 现有测试入口 | 应验证的行为 |
| --- | --- | --- |
| 无密钥与快照归属 | [`test_backup_safety.py`](../tests/unit/test_backup_safety.py)、[`test_zfs.py`](../tests/unit/test_zfs.py) | 无密钥先拒绝；仅清理身份、任务和 hold 可核实的快照 |
| 密钥及 Web/CLI 链路 | [`test_dataset_keys.py`](../tests/unit/test_dataset_keys.py)、[`test_web_console.py`](../tests/integration/test_web_console.py)、[`test_backup_restore.py`](../tests/integration/test_backup_restore.py) | 固定 dataset 密钥、错误密钥拒绝、空状态恢复、GC 预览不修改远端 |
| 备份、恢复和失败后重启 | [`test_backup_restore.py`](../tests/integration/test_backup_restore.py)、[`test_kill9_backup.py`](../tests/integration/test_kill9_backup.py) | 校验文件还原；中断后对账，不重复提交已完成代次 |
| 恢复落位 | [`test_restore_safety.py`](../tests/unit/test_restore_safety.py) | 限制目标路径；冲突不覆盖；校验失败保留旧文件 |
| 远端完整性和回收 | [`test_remote_snapshots.py`](../tests/integration/test_remote_snapshots.py)、[`test_cloud115.py`](../tests/unit/test_cloud115.py) | 核验 catalog 版本、提交与退休记录，保护活动引用，拒绝不完整分页或身份不符 |
| 115 限流和管理页 | [`test_web_console.py`](../tests/integration/test_web_console.py)、[`test_scheduler.py`](../tests/unit/test_scheduler.py)、[`test_cloud115.py`](../tests/unit/test_cloud115.py) | 容量刷新卡住时页面、健康检查和进度仍可用；页面不额外访问 115；退避覆盖后续队列，保留最后一次成功容量 |

## 目标宿主验收（本地回归不能替代）

- 按[部署步骤](DEPLOYMENT.md#3-启动验收和停止)在非生产 dataset 构建镜像并启动。检查 `/dev/zfs` 直通、源目录只读、真实快照视图可读和恢复卷可写。
- 在测试 dataset 实测 `snapshot`、`hold`、`diff`、`release` 和单快照销毁，确认外部快照与 hold 未受影响。
- 用专用 115 根目录跑首次备份、增量、空状态恢复与保留/GC 演练。先预览删除计划，并核对未过期恢复点仍可恢复。

## 历史记录

下列材料解释早期验收过程，不作为当前部署、格式或覆盖率依据：[边界情况记录](history/boundary-cases.md) · [历史测试矩阵](history/boundary-test-matrix.md) · [历史交付核对](history/delivery-checklist.md)。

# NAS 115 Backup

将 Linux/OpenZFS 数据集的只读快照加密备份到 115 网盘，支持增量备份、保留策略、远端垃圾回收和文件恢复。

| 阅读入口 | 内容 |
| --- | --- |
| [需求](docs/REQUIREMENTS.md) | 功能目标、部署约束和验收要求 |
| [设计](docs/DESIGN.md) | 两层 Docker、快照生命周期、远端提交与恢复模型 |
| [实现](docs/IMPLEMENTATION.md) | 代码模块、配置与命令入口、115 接口参考 |
| [部署](docs/DEPLOYMENT.md) | 宿主准备、配置、启动、恢复和维护操作 |
| [边界测试](docs/BOUNDARY_TESTS.md) | 回归用例、已验证范围和真机验收清单 |

## 快速上手

1. 按[部署指南](docs/DEPLOYMENT.md)确认 TrueNAS 宿主支持 `zoned_uid`，准备专用宿主用户、源 dataset 和恢复卷。现场部署参数只需在 [Compose](docker-compose.yml) 中设置。
2. 从宿主回环地址打开 Web 控制台，初始化管理员并配置 115 OAuth，也可导入已有 access/refresh token。
3. 为 dataset 配置一次随机 256 位密钥并离线保存，使用独立的 115 根文件夹创建任务。首次备份后，在独立恢复卷试恢复并核对文件。

灾难恢复只需要**原 dataset 密钥、115 访问权限和远端根文件夹 ID**，不依赖原本的本地 SQLite 或额外恢复口令。操作命令见[部署指南](docs/DEPLOYMENT.md#4-密钥恢复与-gc)。

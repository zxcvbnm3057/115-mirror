# NAS 115 Backup

将 Linux/OpenZFS 数据集的只读快照加密备份到 115 网盘，支持增量备份、保留策略、远端垃圾回收和文件恢复。

此兼容分支使用宿主 rootful Docker 直接运行应用容器。

| 阅读入口 | 内容 |
| --- | --- |
| [需求](docs/REQUIREMENTS.md) | 功能目标、部署约束和验收要求 |
| [设计](docs/DESIGN.md) | ZFS 直连、快照生命周期、远端提交与恢复模型 |
| [实现](docs/IMPLEMENTATION.md) | 代码模块、配置与命令入口、115 接口参考 |
| [部署](docs/DEPLOYMENT.md) | 宿主准备、配置、启动、恢复和维护操作 |
| [边界测试](docs/BOUNDARY_TESTS.md) | 回归用例、已验证范围和真机验收清单 |
| [Home Assistant](homeassistant/README.md) | 只读监控集成、实体说明和告警卡片示例 |

## 快速上手

1. 核对宿主 OpenZFS 版本，准备源 dataset 和恢复卷，再配置并启动 Compose。见[部署指南](docs/DEPLOYMENT.md)。
2. 从宿主回环地址打开 Web 控制台，初始化管理员并配置 115 OAuth，也可导入已有 access/refresh token。
3. 在“新建备份任务”页选择 ZFS 数据集并配置一次随机 256 位密钥（离线保存），使用独立的 115 根文件夹创建任务；删除任务时本机保存的密钥会同步删除。首次备份后，在独立恢复卷试恢复并核对文件。

灾难恢复只需要**原 dataset 密钥、115 访问权限和远端根文件夹 ID**，不依赖原本的本地 SQLite 或额外恢复口令。操作命令见[部署指南](docs/DEPLOYMENT.md#4-密钥恢复与-gc)。

## Home Assistant 监控

仓库根目录提供 HACS 可安装的 Home Assistant 自定义集成 `custom_components/nasbackup_monitor`，按 `urlbase` + Bearer Token 轮询只读接口 `/api/monitor`，为每个同步任务创建状态实体，并提供离线、失败任务和 115 冷却告警卡片示例。

### HACS 安装

1. HACS → 集成 → 右上角三个点 → **自定义仓库**。
2. 添加 `https://github.com/zxcvbnm3057/115-mirror`，类别选 **Integration**。
3. 搜索 **NAS 115 Backup Monitor** 并下载。
4. 重启 Home Assistant，在 **设置 → 设备与服务 → 添加集成** 中配置服务地址和 Bearer Token。

完整的配置参数、实体列表、卡片示例和排障说明见 [homeassistant/README.md](homeassistant/README.md)。

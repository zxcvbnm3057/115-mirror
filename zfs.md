# Rootless Docker 远程 ZFS 操作方案

## 1. 目标

在不加载宿主机 ZFS Kernel Module 的情况下，让现有 Python Docker 容器能够执行 `zfs`、`zpool` 命令。

采用独立部署的 **zfsbox 容器 + SSH 代理** 实现 ZFS 操作隔离。

## 2. 架构

```text
宿主机（不加载 ZFS 模块）
│
├── Python Docker 容器（现有）
│   ├── Python 3.14
│   ├── OpenSSH Client
│   └── SSH 调用 zfs / zpool
│
└── zfsbox Docker 容器（独立部署）
    ├── QEMU Linux VM
    ├── OpenZFS Kernel Module
    ├── zfs / zpool
    └── img 模拟磁盘
         └── ZFS Pool
```

通信链路：

```text
Python Container
      │
      │ SSH
      ▼
zfsbox Container
      │
      ▼
Linux VM
      │
      ▼
OpenZFS
```

## 3. 部署要求

### zfsbox 容器

- 独立部署，不修改现有 Python 容器。
- 使用 QEMU 启动内部 Linux VM。
- 在 VM 内加载 OpenZFS 模块。
- 使用 `.img` 文件模拟 ZFS 磁盘。
- 提供 SSH 命令执行入口。

### Python 容器

- 保留现有 Python 3.14 镜像。
- 安装 OpenSSH Client。
- 配置 SSH 私钥及主机指纹。
- 不安装 ZFS Kernel Module。
- 不需要访问宿主机 `/dev/zfs`。

## 4. 命令调用

Python 通过 SSH 执行远程命令：

```python
import subprocess

def zfs_command(*args):
    return subprocess.run(
        ["ssh", "zfsbox", "zfs", *args],
        capture_output=True,
        text=True,
        check=True
    ).stdout

def zpool_command(*args):
    return subprocess.run(
        ["ssh", "zfsbox", "zpool", *args],
        capture_output=True,
        text=True,
        check=True
    ).stdout

print(zpool_command("list"))
print(zfs_command("list"))
```

## 5. 安全控制

- 使用独立 SSH 用户 `zfsclient`。
- 使用 SSH 公钥认证。
- 通过 `authorized_keys` 配置 Forced Command。
- 使用命令网关限制允许执行的 ZFS 操作。
- 不向 Python 容器开放 Guest VM 的 root SSH 权限。
- 不共享 Docker Socket 或宿主机 ZFS 设备。

## 6. 预期效果

| 项目 | 实现方式 |
|---|---|
| ZFS 运行环境 | zfsbox 内部 Linux VM |
| 模拟磁盘 | Raw `.img` 文件 |
| ZFS 命令执行 | SSH 远程调用 |
| Python 接入 | subprocess + SSH |
| 宿主机 ZFS 模块 | 不需要 |
| Python 容器 ZFS 模块 | 不需要 |
| 容器间存储共享 | 不需要 |
| 权限隔离 | SSH 独立账号 + 命令白名单 |

## 7. 注意事项

1. SSH 命令网关需要正确处理参数转义，不能直接拼接未经校验的命令字符串。
2. ZFS 命令的标准输出、标准错误和退出码需要完整返回。
3. `.img` 文件由 zfsbox 独占管理，避免其他进程直接修改。
4. zfsbox VM 必须先完成启动和 ZFS 初始化，Python 才能执行命令。
5. SSH 端口仅在 Docker 内部网络开放。

**最终方案：Python 容器通过 SSH 调用独立 zfsbox 容器中的 ZFS 命令，由 zfsbox 内部 VM 实际执行所有 ZFS 操作。**
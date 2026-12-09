# ZFS 直连部署

目标宿主为 TrueNAS SCALE `25.10.8`（`zfs-2.3.9-1`、`zfs-kmod-2.3.9-1`）。使用 rootful Docker。容器以 root 运行，拥有特权和宿主 `/dev/zfs`，应按宿主级权限管理。源目录只读挂载。

## 1. 准备宿主

**TrueNAS 宿主管理员 Shell。** 首次验收选测试 dataset，并按现场替换路径。

```sh
midclt call system.version
zfs version
zfs get mountpoint,mounted,snapdir tank/photos
findmnt -no PROPAGATION --target /mnt/tank/photos
test -c /dev/zfs
install -d -m 0700 /mnt/tank/nasbackup-state /mnt/tank/nasbackup-restore
```

确认源已挂载，`snapdir` 为 `hidden` 或 `visible`，挂载传播包含 `shared`。必要时在宿主执行 `zfs set snapdir=hidden tank/photos`。若传播不包含 `shared`，先确认 `/mnt/tank/photos` 确实是该 dataset 的独立挂载点，再在宿主执行 `mount --make-shared /mnt/tank/photos`，重启后复核。状态、恢复目录放在源 dataset 之外。

## 2. 填写 Compose

在 [docker-compose.yml](../docker-compose.yml) 的 `x-nasbackup` 填写 `dataset`、`source`、`data`、`restore`。`source` 必须等于 ZFS 报告的实际挂载点。镜像从 Debian 13 安装 [zfsutils-linux](https://packages.debian.org/trixie/zfsutils-linux) 用户态二进制包；内核模块由 TrueNAS 宿主提供。

## 3. 启动、验收和停止

**TrueNAS 宿主管理员 Shell，项目目录。** `docker compose exec` 后的 `nasbackup` 在应用容器内运行。预检失败时先看日志。Web 默认地址为 `http://127.0.0.1:8787`。

```sh
docker compose config
docker compose up -d --build
docker compose logs --tail 100 nasbackup
docker compose exec nasbackup nasbackup --config /config/config.toml zfs check
```

**TrueNAS 宿主管理员 Shell，项目目录。** 停止服务。

```sh
docker compose down
```

## 4. 密钥、恢复与 GC

**NASBackup Web。** 初始化管理员，授权 115，录入 dataset 密钥。也可在可信工作站运行 `openssl rand -hex 32` 生成密钥并离线保存。

**在 TrueNAS 宿主项目目录 Shell 输入，`nasbackup` 子命令在应用容器内执行。** `/restore/recovered` 是容器路径。恢复与 GC 前停用同一仓库的其他实例，准备原密钥、115 授权和远端根文件夹 ID。

```sh
docker compose exec nasbackup nasbackup --config /config/config.toml keys set --dataset tank/photos
docker compose exec nasbackup nasbackup --config /config/config.toml restore run --remote-root-id 115_FOLDER_ID --target /restore/recovered
docker compose exec nasbackup nasbackup --config /config/config.toml remote gc --remote-root-id 115_FOLDER_ID
```

GC 默认预览。核对结果后追加 `--confirm-remote-gc` 执行删除。

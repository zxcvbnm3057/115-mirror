# DinD 部署

## 1. 宿主检查

**TrueNAS 宿主管理员 Shell。** 以下示例用 `tank/photos`，首次验收请换成测试 dataset。第 1、2 步在同一 Shell 执行。

```sh
nasb_dataset=tank/photos
midclt call system.version
zfs version
zfs get -H -o value zoned_uid "$nasb_dataset"
```

目标版本为 TrueNAS SCALE `25.10.8`、`zfs-2.3.9-1` 和 `zfs-kmod-2.3.9-1`。**`zoned_uid` 查询失败就停止。** 原版 25.10.8 缺少该属性。[TrueNAS ZFS 源码](https://github.com/truenas/zfs/blob/release/25.10.8/include/sys/fs/zfs.h)

开启部署前，核实运行中的宿主模块支持 `zoned_uid` 且包含适用的安全修复。[CVE-2026-79619](https://github.com/advisories/GHSA-5v2p-vxxv-r62r)

## 2. 创建用户并授权

**TrueNAS Web。** 在 **Credentials → Users → Add** 创建 `nbackup`，分配专用主组，禁用密码登录，Shell 选 `nologin`。在源 dataset 的 ACL 中授予该用户读取和目录遍历权限。

**TrueNAS 宿主管理员 Shell。** 记录 UID/GID，核对两组连续 65,536 个 subordinate ID 的起点及范围。缺少分配记录时，按站点的 ID 分配流程核准后再继续。

```sh
nasb_user=nbackup
nasb_uid=$(id -u "$nasb_user")
nasb_gid=$(id -g "$nasb_user")
id "$nasb_user"
awk -F: -v user="$nasb_user" -v uid="$nasb_uid" \
  '$1 == user || $1 == uid {print FILENAME, $0}' /etc/subuid /etc/subgid
zfs get mountpoint,mounted,snapdir "$nasb_dataset"
zpool get delegation "${nasb_dataset%%/*}"
```

确认源已挂载、挂载点在 `/mnt/` 下、`delegation=on`、`snapdir` 为 `hidden` 或 `visible`。如需调整 `snapdir`，由宿主管理员执行 `zfs set snapdir=hidden "$nasb_dataset"`。

**TrueNAS 宿主管理员 Shell。** 只对选定的 dataset 委派权限。按现场路径预建两个专用目录，均放在源 dataset 之外。以下设备权限命令适用于支持 POSIX ACL 的设备。

```sh
zfs set zoned_uid="$nasb_uid" "$nasb_dataset"
zfs allow -l -u "$nasb_user" snapshot,hold,release,diff,destroy,mount "$nasb_dataset"
install -d -m 0700 -o "$nasb_uid" -g "$nasb_gid" \
  /mnt/tank/nasbackup-state /mnt/tank/nasbackup-restore
setfacl -m "u:$nasb_uid:rw" /dev/zfs
runuser -u "$nasb_user" -- test -r /dev/zfs
runuser -u "$nasb_user" -- test -w /dev/zfs
```

宿主重启后复核设备权限。

## 3. 启动、验收和停止

**TrueNAS 宿主项目目录。** 编辑 `x-nasbackup`，填写 `uid`、`gid`、`subuid`、`subgid`、`dataset`、`source`、`data`、`restore`。`source` 填实际 ZFS 挂载点。`openzfs-ref` 填与宿主模块匹配的已核验 40 位提交。满足第 1 步后将 `kernel-security` 改为 `verified`。部署配置只需这一份 Compose。[docker-compose.yml](../docker-compose.yml)

**TrueNAS 宿主管理员 Shell，项目目录。** 启动后检查日志，预检失败就停止。Web 默认地址为 `http://127.0.0.1:8787`。

```sh
COMPOSE_DISABLE_ENV_FILE=1 docker compose config
COMPOSE_DISABLE_ENV_FILE=1 docker compose up --build -d
COMPOSE_DISABLE_ENV_FILE=1 docker compose logs --tail 100 dind
```

**在宿主 Shell 输入。** `nasbackup zfs check` 和 `docker exec nasbackup` 后的命令在内层容器执行。将 `tank/not-delegated` 换为实际存在且未授权的 dataset。宿主查询应成功，内层查询应失败。

```sh
sh scripts/compose-dind.sh nasbackup zfs check
zfs list -H -o name tank/not-delegated
COMPOSE_DISABLE_ENV_FILE=1 docker compose exec dind docker exec nasbackup \
  /usr/local/sbin/zfs list -H -o name tank/not-delegated
```

**TrueNAS 宿主管理员 Shell。** 停止服务。

```sh
COMPOSE_DISABLE_ENV_FILE=1 docker compose down
```

## 4. 密钥、恢复与 GC

**NASBackup Web。** 初始化管理员、授权 115，录入 dataset 密钥。可在可信工作站 Shell 执行 `openssl rand -hex 32` 生成密钥，离线保存。

**在 TrueNAS 宿主项目目录 Shell 输入，命令在内层容器执行。** 恢复与 GC 前停用同一仓库的其他实例，准备原密钥、115 授权和根文件夹 ID。`/restore/recovered` 是内层路径。

```sh
sh scripts/compose-dind.sh nasbackup keys set --dataset tank/photos
sh scripts/compose-dind.sh nasbackup restore run --remote-root-id 115_FOLDER_ID --target /restore/recovered
sh scripts/compose-dind.sh nasbackup remote gc --remote-root-id 115_FOLDER_ID
```

GC 默认预览。核对结果后追加 `--confirm-remote-gc` 才执行删除。

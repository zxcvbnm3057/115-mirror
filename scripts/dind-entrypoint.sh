#!/bin/sh
set -eu
fail() { printf 'NASBackup DinD: %s\n' "$*" >&2; exit 1; }

[ "$NASB_ACK_KERNEL_SECURITY" = verified ] || fail 'confirm the vendor kernel security patch before allowing ZFS device access'
[ "$(id -u)" = "$NASB_HOST_UID" ] && [ "$(id -g)" = "$NASB_HOST_GID" ] &&
    [ "$(id -u)" != 0 ] || fail 'launcher must run as the selected non-root UID/GID'
# Fail if the outer Engine itself remapped IDs into a non-initial user namespace.
awk 'NR == 1 && $1 == 0 && $2 == 0 && $3 == 4294967295 {ok=1} END {exit !ok}' /proc/self/uid_map ||
    fail 'outer container must use the rootful host user namespace'
export NASB_OUTER_USERNS NASB_ZFS_MOCK=false NASB_ZFS_BINARY=/usr/local/sbin/zfs NASB_WEB_RESTORE_ROOT=/restore
NASB_OUTER_USERNS=$(readlink /proc/self/ns/user)
[ -c /dev/zfs ] && [ -r /dev/zfs ] && [ -w /dev/zfs ] || fail 'selected account cannot read/write /dev/zfs'
case "$NASB_SOURCE_DIR" in /mnt/*) ;; *) fail 'source must be a mounted dataset root below /mnt' ;; esac
[ -d "$NASB_SOURCE_DIR" ] && [ "$NASB_SOURCE_DIR" = "$(realpath "$NASB_SOURCE_DIR")" ] ||
    fail 'use a canonical absolute dataset path'
case "$NASB_SOURCE_DIR" in *,*) fail 'dataset mount path contains a comma' ;; esac
[ -w /deploy-input/data ] && [ -w /deploy-input/restore ] || fail 'data and restore roots must be writable'

unset DOCKER_CONTEXT DOCKER_TLS DOCKER_TLS_VERIFY DOCKER_CERT_PATH DOCKERD_ROOTLESS_ROOTLESSKIT_FLAGS
export DOCKER_HOST=unix:///home/rootless/run/docker.sock
# A literal dockerd first argument bypasses the upstream entrypoint's default
# TCP listener construction. It still starts non-root dockerd via RootlessKit.
/usr/local/bin/dockerd-entrypoint.sh dockerd --rootless \
    --host="$DOCKER_HOST" --feature containerd-snapshotter=false --storage-driver=vfs &
daemon_pid=$!
pid_alive() { kill -0 "$daemon_pid" 2>/dev/null; }
shutdown() {
    trap - EXIT INT TERM
    if pid_alive; then
        timeout 25 docker stop --time 20 nasbackup >/dev/null 2>&1 || :
        kill -TERM "$daemon_pid" 2>/dev/null || :
        wait "$daemon_pid" || :
    fi
}
trap shutdown EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
attempt=0
until info=$(docker info --format '{{range .SecurityOptions}}{{println .}}{{end}}' 2>/dev/null); do
    pid_alive || fail 'rootless daemon exited; inspect the DinD logs'
    attempt=$((attempt + 1))
    [ "$attempt" -lt 60 ] || fail 'rootless daemon did not start within 60s'
    sleep 1
done
printf '%s\n' "$info" | grep -Fxq 'name=rootless' || fail 'nested daemon did not report rootless mode'

# Remove only this managed service, not other inner state. Do not use an
# inner restart policy: each outer start must redo the acceptance probe.
if docker container inspect nasbackup >/dev/null 2>&1; then
    docker rm -f nasbackup >/dev/null
fi
docker build --build-arg "NASB_OPENZFS_REF=$NASB_OPENZFS_REF" \
    --tag nasbackup-inner:local /inner-build

inner_create() {
    docker run --name nasbackup --pull=never --user 0:0 \
        --cap-drop ALL --cap-add FOWNER --cap-add SYS_ADMIN \
        --security-opt no-new-privileges:true \
        --device /dev/zfs:/dev/zfs:rw \
        --env NASB_HOST_UID --env NASB_HOST_GID --env NASB_OUTER_USERNS \
        --env NASB_ZFS_BINARY --env NASB_ZFS_MOCK --env NASB_WEB_RESTORE_ROOT \
        --env NASB_ZFS_DATASET --env NASB_SOURCE_DIR \
        --mount type=bind,source=/deploy-input/data,target=/config/data \
        --mount type=bind,source=/deploy-input/restore,target=/restore \
        --mount "type=bind,source=$NASB_SOURCE_DIR,target=$NASB_SOURCE_DIR,readonly" \
        "$@"
}

# Verify the actual OCI runtime, scoped ZFS operations, and snapshot content
# inside an identically constrained temporary container before publishing Web.
inner_create --rm --network none --entrypoint python nasbackup-inner:local \
    /usr/local/libexec/dind-app-check.py

inner_create --detach --publish 0.0.0.0:8787:8787 \
    --health-cmd "python -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/healthz', timeout=4)\"" \
    --health-interval 15s --health-timeout 5s --health-retries 4 nasbackup-inner:local
docker logs --follow nasbackup &
logs_pid=$!
docker wait nasbackup >/home/rootless/run/nasbackup.status &
wait "$!" || fail 'lost connection to the nested app'
IFS= read -r status </home/rootless/run/nasbackup.status || fail 'missing application exit status'
kill "$logs_pid" 2>/dev/null || :
wait "$logs_pid" 2>/dev/null || :
fail "application stopped (exit $status)"

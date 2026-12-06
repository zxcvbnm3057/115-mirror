#!/bin/sh
set -eu
fail() { printf 'DinD identity: %s\n' "$*" >&2; exit 1; }
uid=$1 gid=$2 subuid=$3 subgid=$4
for n in "$uid" "$gid" "$subuid" "$subgid"; do
    case "$n" in ''|0*|*[!0-9]*) fail 'expected nonzero decimal IDs without leading zeros' ;; esac
    [ "${#n}" -le 10 ] && [ "$n" -lt 4294967295 ] || fail 'ID out of range'
done
for start in "$subuid" "$subgid"; do
    [ "$start" -le 4294901759 ] || fail 'subordinate range out of bounds'
done
[ "$uid" -lt "$subuid" ] || [ "$uid" -ge "$((subuid + 65536))" ] || fail 'UID overlaps subordinate range'
[ "$gid" -lt "$subgid" ] || [ "$gid" -ge "$((subgid + 65536))" ] || fail 'GID overlaps subordinate range'

# Only alter the image account. Reject numeric collisions with base image accounts.
awk -F: -v n="$uid" '$3 == n && $1 != "rootless" {exit 1}' /etc/passwd || fail 'UID collides with a base account'
awk -F: -v n="$gid" '$3 == n && $1 != "rootless" {exit 1}' /etc/group || fail 'GID collides with a base group'
sed -i "/^rootless:/s/^\(rootless:[^:]*:\)[0-9]*:[0-9]*:/\1$uid:$gid:/" /etc/passwd
sed -i "/^rootless:/s/^\(rootless:[^:]*:\)[0-9]*:/\1$gid:/" /etc/group
test "$(id -u rootless)" = "$uid" && test "$(id -g rootless)" = "$gid" || fail 'could not rewrite image account'
printf 'rootless:%s:65536\n' "$subuid" > /etc/subuid
printf 'rootless:%s:65536\n' "$subgid" > /etc/subgid
mkdir -p /home/rootless/run /home/rootless/.local/share/docker
chown -R "$uid:$gid" /home/rootless
chmod 0700 /home/rootless /home/rootless/run /home/rootless/.local/share/docker

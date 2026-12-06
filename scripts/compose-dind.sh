#!/bin/sh
# An explicit local rootful host Engine; never fall back to another endpoint.
set -eu
fail() { printf 'NASBackup compose: %s\n' "$*" >&2; exit 1; }
repo=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
unset DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS DOCKER_TLS_VERIFY DOCKER_CERT_PATH
export COMPOSE_DISABLE_ENV_FILE=1
socket=/var/run/docker.sock

action=${1:-}
case "$action" in
    config) ;; # Allow static Compose rendering without contacting the Engine.
    up|down|ps|logs|stop|nasbackup)
        [ -S "$socket" ] && [ "$(stat -c %u -- "$socket")" = 0 ] ||
            fail 'expected the local root-owned Docker Engine socket'
        security=$(docker --host "unix://$socket" info --format '{{range .SecurityOptions}}{{println .}}{{end}}') ||
            fail 'could not reach the local host Engine'
        if printf '%s\n' "$security" | grep -Fxq 'name=rootless'; then
            fail 'host Engine must be rootful; only the nested Engine is rootless'
        fi
        ;;
    *) fail 'usage: sh scripts/compose-dind.sh {config|up|down|ps|logs|stop|nasbackup} [options]' ;;
esac

if [ "$action" = nasbackup ]; then
    shift
    if [ -t 0 ] && [ -t 1 ]; then
        set -- exec dind docker exec -it nasbackup nasbackup --config /config/config.toml "$@"
    else
        set -- exec -T dind docker exec -i nasbackup nasbackup --config /config/config.toml "$@"
    fi
fi

exec docker --host "unix://$socket" compose --project-directory "$repo" \
    --file "$repo/docker-compose.yml" "$@"

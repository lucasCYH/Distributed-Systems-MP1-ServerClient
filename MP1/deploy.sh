#!/usr/bin/env bash
# MP1 only: sync + build MP1, start/stop the MP1 server on the VMs.
# usage: MP1/deploy.sh {deploy|start|stop} [id]   (runnable from any directory)
set -u

cd "$(dirname "$0")"

EXCLUDE_OPTS=(
    --exclude='*.o'
    --exclude='bins/'
    --exclude='logs/'
)

RSYNC_SSH="ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
DOMAIN="cluster-vm"
HOSTS=($(seq 1 10))
USER="cluster_user"
DIR=Distributed-Systems
BIN=server

host_of() { echo "${USER}@${DOMAIN}-${HOSTS[$(($1 - 1))]}.example.internal"; }

ids() {
    if [ -n "${1:-}" ]; then
        echo "$1"
    else
        seq 1 "${#HOSTS[@]}"
    fi
}

deploy() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "mkdir -p ~/$DIR/MP1" \
            && rsync -az --delete "${EXCLUDE_OPTS[@]}" -e "$RSYNC_SSH" ./ "$target:~/$DIR/MP1/" \
            && $SSH "$target" "make -C ~/$DIR/MP1" >/dev/null \
            && echo "[ok]   deploy id=$id" || echo "[FAIL] deploy id=$id"
        ) &
    done
    wait
}

start() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            # Run from the repo root: REMOTE_MACHINES_PATH is "MP1/config/machines-remote.txt".
            $SSH "$target" "{ cd ~/$DIR && nohup ./MP1/bins/$BIN -i $id; } >/dev/null 2>&1 </dev/null &" \
            && echo "[ok]   start id=$id" || echo "[FAIL] start id=$id"
        ) &
    done
    wait
}

stop() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "pkill -9 -u \$(id -un) -x $BIN; true" \
            && echo "[ok]   stop id=$id" || echo "[FAIL] stop id=$id"
        ) &
    done
    wait
}

case "${1:-}" in
    deploy)    deploy "${2:-}" ;;
    start)     start  "${2:-}" ;;
    stop)      stop   "${2:-}" ;;
    *) echo "usage: $0 {deploy|start|stop} [id]" >&2; exit 1 ;;
esac

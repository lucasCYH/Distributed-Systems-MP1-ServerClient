#!/usr/bin/env bash
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

EXCLUDE_OPTS=(
    --exclude='.git'
    --exclude='*.o'
    --exclude='bin/'
    --exclude='bins/'
    --exclude='logs/'
    --exclude='.venv'
    --exclude='.DS_Store'
)

RSYNC_SSH="ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
DOMAIN="cluster-vm"
HOSTS=($(seq 1 10))
USER="cluster_user"
DIR=Distributed-Systems
BIN=mp2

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
            $SSH "$target" "mkdir -p ~/$DIR" \
            && rsync -az --delete "${EXCLUDE_OPTS[@]}" -e "$RSYNC_SSH" "$SCRIPT_DIR/" "$target:~/$DIR/" \
            && $SSH "$target" "make -C ~/$DIR/MP2 clean && make -C ~/$DIR/MP2 && ln -sfn ~/$DIR/MP2 ~/MP2" >/dev/null \
            && $SSH "$target" "make -C ~/$DIR/MP1 clean && make -C ~/$DIR/MP1 && ln -sfn ~/$DIR/MP1 ~/MP1" >/dev/null \
            && echo "[ok]   deploy id=$id" || echo "[FAIL] deploy id=$id" \
        ) &
    done
    wait
}

start() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "cd ~/$DIR && mkdir -p MP2/logs && : > cmd$id.txt && { nohup sh -c 'tail -f cmd$id.txt | ./MP2/bins/$BIN -i $id' > MP2/logs/stdout$id.log 2>&1 < /dev/null & }" \
            && echo "[ok]   start id=$id" || echo "[FAIL] start id=$id"
        ) &
    done
    wait
}

stop() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "pkill -9 -u \$(id -un) -x $BIN; pkill -9 -u \$(id -un) -x server; pkill -9 -u \$(id -un) -f 'tail -f cmd'; true" \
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

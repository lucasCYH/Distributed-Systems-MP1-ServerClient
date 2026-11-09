#!/usr/bin/env bash
set -u

# Script lives in deploy/, so the repo root is one level up.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

EXCLUDE_OPTS=(
    --exclude='.git'
    --exclude='*.o'
    --exclude='bin/'
    --exclude='bins/'
    --exclude='logs/'
    --exclude='.storage/'
    --exclude='.venv'
    --exclude='.DS_Store'
)

RSYNC_SSH="ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
DOMAIN="cluster-vm"
HOSTS=($(seq 1 10))
USER="cluster_user"
DIR=Distributed-Systems
BIN=mp3

host_of() { echo "${USER}@${DOMAIN}-${HOSTS[$(($1 - 1))]}.example.internal"; }

ids() {
    if [ -n "${1:-}" ]; then
        echo "$1"
    else
        seq 1 "${#HOSTS[@]}"
    fi
}

# Deploy also wipes MP3/.storage (data + saved mode) and the node logs
# (MP3/logs/*.log, logs/machine.*.log), so new code starts clean.
# Stop the nodes first; a node that is still running is skipped.
deploy() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            if $SSH "$target" "pgrep -u \$(id -un) -x $BIN" >/dev/null; then
                echo "[SKIP] deploy id=$id: mp3 is running, run '$0 stop' first"; exit 0
            fi
            $SSH "$target" "mkdir -p ~/$DIR" \
            && rsync -az --delete "${EXCLUDE_OPTS[@]}" -e "$RSYNC_SSH" "$ROOT_DIR/" "$target:~/$DIR/" \
            && $SSH "$target" "rm -rf ~/$DIR/MP3/.storage ~/$DIR/MP3/logs/*.log ~/$DIR/logs/machine.*.log" \
            && $SSH "$target" "make -C ~/$DIR/MP3 clean && make -C ~/$DIR/MP3 && ln -sfn ~/$DIR/MP3 ~/MP3" >/dev/null \
            && $SSH "$target" "make -C ~/$DIR/MP1 clean && make -C ~/$DIR/MP1 && ln -sfn ~/$DIR/MP1 ~/MP1" >/dev/null \
            && echo "[ok]   deploy id=$id" || echo "[FAIL] deploy id=$id" \
        ) &
    done
    wait
}

# MP3 opens MP3/config, MP3/.storage and logs/ relative to the cwd,
# so it must run from ~/$DIR. Send CLI commands by appending to MP3/cmd<id>.txt.
start() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "cd ~/$DIR && mkdir -p MP3/logs && : > MP3/cmd$id.txt && { nohup sh -c 'tail -f MP3/cmd$id.txt | ./MP3/bin/$BIN -i $id --cli' > MP3/logs/stdout$id.log 2>&1 < /dev/null & }" \
            && echo "[ok]   start id=$id" || echo "[FAIL] start id=$id"
        ) &
    done
    wait
}

stop() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "pkill -9 -u \$(id -un) -x $BIN; pkill -9 -u \$(id -un) -x server; pkill -9 -u \$(id -un) -f 'tail -f MP3/cmd'; true" \
            && echo "[ok]   stop id=$id" || echo "[FAIL] stop id=$id"
        ) &
    done
    wait
}

# No arguments: deploy to all machines.
case "${1:-deploy}" in
    deploy)    deploy "${2:-}" ;;
    start)     start  "${2:-}" ;;
    stop)      stop   "${2:-}" ;;
    *) echo "usage: $0 [deploy|start|stop] [id]   (default: deploy to all)" >&2; exit 1 ;;
esac

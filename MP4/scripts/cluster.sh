#!/usr/bin/env bash
# Cluster management script for MP4 (10 CS VMs).
# Usage:
#   ./MP4/scripts/cluster.sh deploy [id]      # Sync repo & compile MP1 + MP4 on VMs
#   ./MP4/scripts/cluster.sh fetch_data       # Download & unzip MP4-data.zip on all VMs
#   ./MP4/scripts/cluster.sh start [id]       # Start MP1 server, MP3 DKVS, and rs_agent
#   ./MP4/scripts/cluster.sh stop [id]        # Stop all MP1/MP3/MP4 processes
#   ./MP4/scripts/cluster.sh status           # Show running processes on all VMs

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

USER="${VM_USER:-cluster_user}"
DOMAIN="cluster-vm"
HOSTS=($(seq 1 10))
DIR="Distributed-Systems"

SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
RSYNC_SSH="ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"

EXCLUDE_OPTS=(
    --exclude='.git'
    --exclude='*.o'
    --exclude='bin/'
    --exclude='bins/'
    --exclude='logs/'
    --exclude='.venv'
    --exclude='.DS_Store'
)

host_of() {
    echo "${USER}@${DOMAIN}-${HOSTS[$(($1 - 1))]}.example.internal"
}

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
            && rsync -az --delete "${EXCLUDE_OPTS[@]}" -e "$RSYNC_SSH" "$REPO_ROOT/" "$target:~/$DIR/" \
            && $SSH "$target" "make -C ~/$DIR/MP1 && make -C ~/$DIR/MP4" >/dev/null \
            && echo "[ok]   deploy id=$id" || echo "[FAIL] deploy id=$id"
        ) &
    done
    wait
}

fetch_data() {
    local url="<DATASET_URL>/MP4-data.zip"
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "mkdir -p ~/$DIR/MP4/data && cd ~/$DIR/MP4/data && curl -fsSL -o MP4-data.zip '$url' && unzip -o MP4-data.zip >/dev/null" \
            && echo "[ok]   fetch_data id=$id" || echo "[FAIL] fetch_data id=$id"
        ) &
    done
    wait
}

start() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "cd ~/$DIR && mkdir -p logs MP4/logs && \
                nohup ./MP1/bins/server -i $id > logs/mp1_server_$id.log 2>&1 < /dev/null & \
                : > cmd_mp3_$id.txt && \
                nohup sh -c 'tail -f cmd_mp3_$id.txt | ./MP4/bin/mp3 -i $id --cli' > logs/mp3_$id.log 2>&1 < /dev/null & \
                nohup ./MP4/bin/rs_agent -i $id > logs/rs_agent_$id.log 2>&1 < /dev/null &" \
            && echo "[ok]   start id=$id" || echo "[FAIL] start id=$id"
        ) &
    done
    wait
    echo "Tip: on VM1, send 'consistency_mode eventual_norr' to cmd_mp3_1.txt if needed for N=3, R=2, W=2."
}

stop() {
    for id in $(ids "${1:-}"); do
        (
            target=$(host_of "$id")
            $SSH "$target" "pkill -9 -u \$(id -un) -x mp3; pkill -9 -u \$(id -un) -x rs_agent; pkill -9 -u \$(id -un) -x rs_leader; pkill -9 -u \$(id -un) -x rs_worker; pkill -9 -u \$(id -un) -x rs_source; pkill -9 -u \$(id -un) -x server; pkill -9 -u \$(id -un) -f 'tail -f cmd_mp3'; true" \
            && echo "[ok]   stop id=$id" || echo "[FAIL] stop id=$id"
        ) &
    done
    wait
}

status() {
    for id in $(ids "${1:-}"); do
        target=$(host_of "$id")
        echo "--- VM$id ($target) ---"
        $SSH "$target" "pgrep -a -u \$(id -un) -f 'mp3|rs_agent|rs_leader|rs_worker|rs_source|MP1/bins/server' || echo '(none)'"
    done
}

case "${1:-}" in
    deploy)     deploy "${2:-}" ;;
    fetch_data) fetch_data "${2:-}" ;;
    start)      start "${2:-}" ;;
    stop)       stop "${2:-}" ;;
    status)     status ;;
    *)
        echo "Usage: $0 {deploy|fetch_data|start|stop|status} [id]" >&2
        exit 1
        ;;
esac

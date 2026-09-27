#!/usr/bin/env bash
# usage: ./cluster.sh {deploy|start|stop|status|collect}
set -u

REPO="git@github.com:lucasCYH/Distributed-Systems-MP1-ServerClient"
DIR=MP2
HOSTS=($(seq 1 10))
DOMAIN="cluster-vm"
SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
SCP="scp -o BatchMode=yes -o ConnectTimeout=5"
USER="cluster_user"


deploy() {
  local EXCLUDE_OPTS=(
    --exclude='.git'
    --exclude='*.o'
    --exclude='bins/'
    --exclude='logs/'
  )
  local RSYNC_SSH="ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
  for h in "${HOSTS[@]}"; do
    (
      target="${USER}@${DOMAIN}-${h}.example.internal"
      $SSH "$target" "mkdir -p ~/$DIR" >/dev/null 2>&1 && \
      rsync -az --delete "${EXCLUDE_OPTS[@]}" \
        -e "$RSYNC_SSH" \
        ./ "$target:~/$DIR/" && \
      $SSH "$target" "cd ~/$DIR && make clean && make" \
      && echo "[ok]   $h" || echo "[FAIL] $h"
    ) &
  done
  wait
}


start() {
  if [ -z "${1:-}" ]; then
    id=1
    for h in "${HOSTS[@]}"; do
      (
        target="${USER}@${DOMAIN}-${h}.example.internal"
        $SSH "$target" "{ cd ~/$DIR && nohup ./bins/mp2 -i $id --remote; } >/dev/null 2>&1 </dev/null &" \
          && echo "[start] $h id=$id" || echo "[FAIL] $h"
      ) &
      id=$((id+1))
    done
  else
    target_id=$1
    h=${HOSTS[$((target_id - 1))]}
    target="${USER}@${DOMAIN}-${h}.example.internal"
    $SSH "$target" "{ cd ~/$DIR && nohup ./bins/mp2 -i $target_id --remote; } >/dev/null 2>&1 </dev/null &" \
      && echo "[start] $h id=$target_id" || echo "[FAIL] $target_id"
  fi
  wait
}

stop() {
  if [ -z "${1:-}" ]; then
    for h in "${HOSTS[@]}"; do
      target="${USER}@${DOMAIN}-${h}.example.internal"
      $SSH "$target" "pkill -u \$USER -9 -f mp2 2>/dev/null || true" &
    done
    wait
    echo "done"
  else
    target_id=$1
    h=${HOSTS[$((target_id - 1))]}
    target="${USER}@${DOMAIN}-${h}.example.internal"
    $SSH "$target" "pkill -u \$USER -9 -f mp2 2>/dev/null || true" \
      && echo "[stop] $h id=$target_id" || echo "[FAIL] $target_id"
  fi
  wait
}

case "${1:-}" in
  deploy)    deploy ;;
  start)     start "${2:-}" ;;
  stop)      stop "${2:-}";;
  push_logs) push_logs;;
  *) echo "usage: $0 {deploy|start|stop}"; exit 1 ;;
esac
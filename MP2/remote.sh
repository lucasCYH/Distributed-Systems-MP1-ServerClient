#!/usr/bin/env bash
# usage: ./cluster.sh {deploy|start|stop|status|collect}
set -u

REPO="git@github.com:lucasCYH/Distributed-Systems-MP1-ServerClient"
DIR=Distributed-Systems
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
      $SSH "$target" "cd ~/$DIR && make -C MP2 clean && make -C MP2" \
      && echo "[ok]   $h" || echo "[FAIL] $h"
    ) &
  done

  ./dispatch_log
  wait
}

start() {
  if [ -z "${1:-}" ]; then
  id=1
  for h in "${HOSTS[@]}"; do
    (
      $SSH cluster-vm-${h}.example.internal "{ cd ~/$DIR && nohup ./MP2/bins/mp2 -i $id --remote; } >/dev/null 2>&1 </dev/null &" \
        && echo "[start] $h id=$id" || echo "[FAIL] $h"
    ) &
    id=$((id+1))
  done
  else
  target=$1
  $SSH cluster-vm-${HOSTS[$((target - 1))]}.example.internal "{ cd ~/$DIR && nohup ./bins/main -i $target; } >/dev/null 2>&1 </dev/null &" \
        && echo "[start] ${HOSTS[$((target - 1))]} id=$target" || echo "[FAIL] $target"
  fi
  wait
}

stop() {
  if [ -z "${1:-}" ]; then
  for h in "${HOSTS[@]}"; do
    (
      $SSH cluster-vm-${h}.example.internal "pkill -9 -u \$USER -x main >/dev/null 2>&1 || true"
      echo "[stop] $h"
    ) &
  done
  else
    target=$1
    $SSH cluster-vm-${HOSTS[$((target - 1))]}.example.internal "pkill -9 -u \$USER -x main  >/dev/null 2>&1 || true" \
    && echo "[stop] ${HOSTS[$((target - 1))]} id=$target" || echo "[FAIL] $target"
  fi
  wait

  pkill -f \"./bins/main\"
}

case "${1:-}" in
  deploy)    deploy ;;
  start)     start "${2:-}" ;;
  stop)      stop "${2:-}";;
  push_logs) push_logs;;
  *) echo "usage: $0 {deploy|start|stop}"; exit 1 ;;
esac
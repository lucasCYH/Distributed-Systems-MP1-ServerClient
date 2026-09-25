EXCLUDE_OPTS=(
    --exclude='.git'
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

for h in "${HOSTS[@]}"; do
(
    target="${USER}@${DOMAIN}-${h}.example.internal"
    rsync -az --delete "${EXCLUDE_OPTS[@]}" -e "$RSYNC_SSH" ./ "$target:~/$DIR/" \
      && $SSH "$target" "cd ~/$DIR && make -C MP2 clean && make -C MP2" \
      || echo "FAILED: $h"
) & done
wait
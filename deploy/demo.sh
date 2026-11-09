#!/usr/bin/env bash
# Demo helpers. Source this on your LAPTOP:  source deploy/demo.sh
# Uses the same VM hostnames as deploy/MP3.sh; no ~/.ssh/config needed.
# One shared ssh connection per VM (ControlMaster) keeps the helpers fast.

DIR=Distributed-Systems
IDS=(1 2 3 4 5 6 7 8 9 10)

SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null
          -o LogLevel=ERROR -o ControlMaster=auto -o "ControlPath=$HOME/.ssh/cm-%C" -o ControlPersist=30m)
vmhost() { printf 'cluster_user@cluster-vm-%02d.example.internal' "$1"; }
vssh() { ssh "${SSH_OPTS[@]}" "$@"; }

# k <id> <command...>   send one CLI command to node <id>
k() {
    local id=$1; shift
    vssh "$(vmhost "$id")" "cat >> ~/$DIR/MP3/cmd$id.txt" <<< "$*"
}

# kall <command...>     send the same command to all 10 nodes
kall() {
    for i in "${IDS[@]}"; do k "$i" "$@" & done
    wait
}

# klog <id> [n]         last n lines of node <id> stdout
klog() {
    local id=$1 n=${2:-30}
    vssh "$(vmhost "$id")" "tail -n $n ~/$DIR/MP3/logs/stdout$id.log"
}

# kwatch <id>           follow node <id> stdout
kwatch() {
    local id=$1
    vssh "$(vmhost "$id")" "tail -f ~/$DIR/MP3/logs/stdout$id.log"
}

# kdo <id> <shell...>   run a shell command on node <id>
kdo() {
    local id=$1; shift
    vssh "$(vmhost "$id")" "cd ~/$DIR && $*"
}

# kkill <id>            kill -9 the node process (crash, keeps disk)
kkill() {
    local id=$1
    vssh "$(vmhost "$id")" "pkill -9 -u \$(id -un) -x mp3; pkill -9 -u \$(id -un) -f 'tail -f MP3/cmd'; true"
    echo "[killed] $id"
}

# kup <id>              restart node <id>, preserving ~/Distributed-Systems/MP3/.storage
kup() { ./deploy/MP3.sh start "$1"; }

# kps                   which nodes are alive
kps() {
    for i in "${IDS[@]}"; do
        printf '%2d: ' "$i"
        vssh "$(vmhost "$i")" "pgrep -c -x mp3; true"
    done
}

# kwipe                 delete all persisted KV data on all nodes (nodes must be stopped)
kwipe() {
    for i in "${IDS[@]}"; do
        vssh "$(vmhost "$i")" "rm -rf ~/$DIR/MP3/.storage ~/$DIR/MP3/logs/*.log" &
    done
    wait
    echo "[wiped] storage + logs"
}

# kmem                  membership size seen by every node
kmem() {
    kall list_mem >/dev/null
    sleep 1
    for i in "${IDS[@]}"; do
        printf '%2d: ' "$i"
        vssh "$(vmhost "$i")" "grep -c '^10\.' ~/$DIR/MP3/logs/stdout$i.log | tail -1"
    done
}

# kdiff <id> <fetched> <original>   diff on node <id>
kdiff() {
    local id=$1 a=$2 b=$3
    vssh "$(vmhost "$id")" "diff '$a' '$b' && echo '*** IDENTICAL ***' || echo '*** DIFFERENT ***'"
}

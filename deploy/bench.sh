#!/usr/bin/env bash
# Read-repair benchmark for the report: eventual consistency with and without
# read repair, R = W = 1, N = 5, 1 KiB values, 10 clients (one per VM),
# 50% get / 50% put, 99% of ops on 10 hot keys, 100,000 preloaded keys.
#
# On the VMs (deploy this code and start the nodes first):
#   ./deploy/MP3.sh deploy && ./deploy/MP3.sh stop && ./deploy/MP3.sh start
#   ./deploy/bench.sh
# On this laptop, 10 local nodes on 127.0.0.1-10 (quick check of the pipeline):
#   LOCAL=1 SECS=10 KEYS=2000 ./deploy/bench.sh
#
# Knobs (environment): KEYS=100000  SECS=180 (per mode)  CLIENTS=1 (per VM)
#   THREADS=8 (preload threads per VM)  SKIP_PRELOAD=1 (reuse loaded keys)
# Output: MP3/bench/results/<run id>/ with results.txt, summary.txt,
#   throughput.png and latency.png.
#
# The run starts with `consistency_mode eventual-noRR`, which wipes the data
# if the cluster was in strong mode. The bench itself sets R = W = 1 only for
# its own clients; the nodes keep their mode.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KEYS=${KEYS:-100000}
SECS=${SECS:-180}
CLIENTS=${CLIENTS:-1}
THREADS=${THREADS:-8}
NODES=(1 2 3 4 5 6 7 8 9 10)
RID=$(date +%Y%m%d-%H%M%S)
OUT="$ROOT/MP3/bench/results/$RID"

if [ "${LOCAL:-0}" = 1 ]; then
    LDIR="$ROOT/MP3/bin/bench-local"
    BIN="$ROOT/MP3/bin/mp3"
    send() { echo "$2" >> "$LDIR/vm$1/MP3/cmd$1.txt"; }
    grep_out() { grep -aF "$2" "$LDIR/vm$1/MP3/logs/stdout$1.log" || true; }
    stop_local() { pkill -f "^tail -f $LDIR/" || true; }   # nodes exit when their stdin closes
    start_local() {
        stop_local
        rm -rf "$LDIR"
        local cfg="" k d
        for k in "${NODES[@]}"; do cfg+="$k 127.0.0.$k $((19300 + k))"$'\n'; done
        for k in "${NODES[@]}"; do
            d="$LDIR/vm$k"
            mkdir -p "$d/MP2/config" "$d/MP3/config" "$d/MP3/logs"
            printf %s "$cfg" > "$d/MP2/config/machines-remote.txt"
            printf %s "$cfg" > "$d/MP3/config/machines-remote.txt"
            : > "$d/MP3/cmd$k.txt"
            (cd "$d" && nohup sh -c "tail -f $d/MP3/cmd$k.txt | $BIN -i $k --cli" \
                > "$d/MP3/logs/stdout$k.log" 2>&1 < /dev/null &)
            [ "$k" = 1 ] && sleep 1.5   # introducer first
        done
        sleep 6
    }
    [ -x "$BIN" ] || make -C "$ROOT/MP3" >/dev/null
    echo "starting 10 local nodes in $LDIR"
    start_local
    trap stop_local EXIT
else
    # Nodes must be started with `MP3.sh start`, which reads commands from MP3/cmd<id>.txt.
    source "$ROOT/deploy/demo.sh"   # k, vssh, vmhost, DIR
    send() { k "$1" "$2"; }
    grep_out() { vssh -n "$(vmhost "$1")" "grep -aF '$2' ~/$DIR/MP3/logs/stdout$1.log" || true; }
fi

send_all() { local id; for id in "${NODES[@]}"; do send "$id" "$1" & done; wait; }

# wait_all <text> <timeout s>: wait until every node printed a line with <text>, then print those lines
wait_all() {
    local text=$1 deadline=$((SECONDS + $2)) id missing
    while :; do
        missing=()
        for id in "${NODES[@]}"; do [ -n "$(grep_out "$id" "$text")" ] || missing+=("$id"); done
        [ ${#missing[@]} -eq 0 ] && break
        if [ $SECONDS -ge $deadline ]; then echo "timed out; no answer from VM ${missing[*]}" >&2; return 1; fi
        sleep 3
    done
    for id in "${NODES[@]}"; do grep_out "$id" "$text"; done
}

mkdir -p "$OUT"
echo "run $RID: KEYS=$KEYS SECS=$SECS clients=$((CLIENTS * ${#NODES[@]}))"

send 1 "consistency_mode eventual-noRR"
sleep 3

if [ -z "${SKIP_PRELOAD:-}" ]; then
    echo "preloading $KEYS keys ..."
    send_all "bench preload $KEYS $THREADS $RID-load"
    wait_all "[bench] preload id=$RID-load " 7200 | tee "$OUT/preload.txt"
fi

for m in noRR RR; do
    echo "running $m for $SECS s ..."
    send_all "bench run $m $SECS $KEYS $CLIENTS $RID-$m"
    sleep "$SECS"
    wait_all "[bench] result id=$RID-$m " 300 | tee -a "$OUT/results.txt"
done

uv run "$ROOT/MP3/bench/plot.py" "$OUT/results.txt" "$OUT" | tee "$OUT/summary.txt"
echo "plots in $OUT"

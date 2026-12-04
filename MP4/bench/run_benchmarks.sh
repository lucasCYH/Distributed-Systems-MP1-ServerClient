#!/usr/bin/env bash
# Run all 4 RainStorm vs Spark Streaming benchmark experiments (3 trials each) on VM1.
# Prerequisite:
#   1) MP4 cluster started (10 VMs) & mp3 switched to eventual-noRR (N=3, R=2, W=2)
#   2) Spark Standalone cluster started on 10 VMs (~/spark/sbin/start-master.sh + workers)
#   3) MP4/bench_data generated identically on all 10 VMs via generate_datasets.py
#
# Usage (on VM1 inside ~/Distributed-Systems):
#   TRIALS=3 TASKS=3 ./MP4/bench/run_benchmarks.sh

set -u

TRIALS="${TRIALS:-3}"
TASKS="${TASKS:-5}"
SPARK_CORES=$((TASKS * 2))
MASTER_URL="${SPARK_MASTER:-spark://10.0.0.1:7077}"
DATA_ROOT="$(pwd)/MP4/bench_data"
OUT_LOG="MP4/bench/raw_results.txt"
RUN_TAG="$(date +%Y%m%d_%H%M%S)"

mkdir -p MP4/bench
: > "$OUT_LOG"

run_rainstorm_exp() {
    local exp="$1"
    local trial="$2"
    local src="$3"
    local op1="$4"
    local args1="$5"
    local op2="$6"
    local args2="$7"
    local dest="bench_${RUN_TAG}_${exp}_t${trial}"

    echo "=== [RainStorm] Exp=${exp} Trial=${trial}/${TRIALS} ==="
    local out
    out=$(printf "wait_done\nterminate_run\nquit\n" | ./MP4/bin/rs_leader \
        RainStorm 2 "$TASKS" \
        "$op1" "$args1" \
        "$op2" "$args2" \
        "$src" "$dest" \
        true false 0)
    echo "$out" | sed 's/^> *//' | grep "^RESULT|" | sed "s|${dest}|${exp}|" | tee -a "$OUT_LOG"
    sleep 2
}

run_spark_exp() {
    local exp="$1"
    local trial="$2"
    local input_dir="$3"

    echo "=== [Spark] Exp=${exp} Trial=${trial}/${TRIALS} ==="
    local out
    out=$(~/spark/bin/spark-submit \
        --master "$MASTER_URL" \
        --executor-memory 1500m \
        --total-executor-cores "$SPARK_CORES" \
        MP4/bench/spark_apps.py \
        --exp "$exp" \
        --input-dir "file://${input_dir}" \
        --out-dir "/tmp/spark_bench_${exp}_t${trial}" \
        --tasks "$TASKS" 2>/dev/null)
    echo "$out" | grep "^RESULT|" | tee -a "$OUT_LOG"
    sleep 2
}

for trial in $(seq 1 "$TRIALS"); do
    # Dataset 1: Roadway Sign Assets (~100 MB)
    run_rainstorm_exp "1A" "$trial" "${DATA_ROOT}/ds1_signs.csv" \
        "./MP4/bin/op_filter" "SIGN_REGULATORY --key-col 2" \
        "./MP4/bin/op_aggregate" ""
    run_spark_exp "1A" "$trial" "${DATA_ROOT}/ds1_signs_parts"

    run_rainstorm_exp "1B" "$trial" "${DATA_ROOT}/ds1_signs.csv" \
        "./MP4/bin/op_filter" "Sign" \
        "./MP4/bin/op_transform" "--cols 0-2"
    run_spark_exp "1B" "$trial" "${DATA_ROOT}/ds1_signs_parts"

    # Dataset 2: Synthetic Web Access Logs (~100 MB)
    run_rainstorm_exp "2A" "$trial" "${DATA_ROOT}/ds2_weblogs.csv" \
        "./MP4/bin/op_filter" "ERROR --key-col 3" \
        "./MP4/bin/op_aggregate" ""
    run_spark_exp "2A" "$trial" "${DATA_ROOT}/ds2_weblogs_parts"

    run_rainstorm_exp "2B" "$trial" "${DATA_ROOT}/ds2_weblogs.csv" \
        "./MP4/bin/op_filter" "/api/" \
        "./MP4/bin/op_transform" "--cols 0-2"
    run_spark_exp "2B" "$trial" "${DATA_ROOT}/ds2_weblogs_parts"
done

echo "All benchmarks finished! Raw results saved to ${OUT_LOG}:"
cat "$OUT_LOG"

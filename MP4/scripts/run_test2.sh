#!/usr/bin/env bash
# Test 2: Application 1 (Filter + AggregateByKey) on Dataset 1, with worker kill (~10s).
# Run from repo root (~/Distributed-Systems) on VM1.
# Once running, use Leader CLI commands: list_tasks -> kill_task <vm> <pid> -> final_stage_output <DEST_FILE>
# Usage:
#   PATTERN_A="Bicycle" COL_N=2 DEST_FILE="t2_out" ./MP4/scripts/run_test2.sh

set -u

PATTERN_A="${PATTERN_A:-Bicycle}"
COL_N="${COL_N:-2}"
SRC_FILE="${SRC_FILE:-MP4/data/dataset1.csv}"
DEST_FILE="${DEST_FILE:-test2_out}"
RATE="${RATE:-100}"
TASKS="${TASKS:-3}"

./MP4/bin/rs_leader \
    RainStorm 2 "$TASKS" \
    ./MP4/bin/op_filter "$PATTERN_A --key-col $COL_N" \
    ./MP4/bin/op_aggregate "" \
    "$SRC_FILE" "$DEST_FILE" \
    true false "$RATE"

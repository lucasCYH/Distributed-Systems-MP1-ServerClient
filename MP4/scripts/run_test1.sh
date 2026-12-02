#!/usr/bin/env bash
# Test 1: Application 1 (Filter + AggregateByKey) on Dataset 1, no failures.
# Run from repo root (~/Distributed-Systems) on VM1.
# Usage:
#   PATTERN_A="Bicycle" COL_N=2 DEST_FILE="t1_out" ./MP4/scripts/run_test1.sh

set -u

PATTERN_A="${PATTERN_A:-Bicycle}"
COL_N="${COL_N:-2}"
SRC_FILE="${SRC_FILE:-MP4/data/dataset1.csv}"
DEST_FILE="${DEST_FILE:-test1_out}"
RATE="${RATE:-100}"
TASKS="${TASKS:-3}"

./MP4/bin/rs_leader \
    RainStorm 2 "$TASKS" \
    ./MP4/bin/op_filter "$PATTERN_A --key-col $COL_N" \
    ./MP4/bin/op_aggregate "" \
    "$SRC_FILE" "$DEST_FILE" \
    true false "$RATE"

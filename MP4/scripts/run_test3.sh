#!/usr/bin/env bash
# Test 3: Application 2 (Filter + Transform fields 0-2) on Dataset 2 with Autoscaling.
# Run from repo root (~/Distributed-Systems) on VM1.
# Usage:
#   PATTERN_B="Sign" RATE=150 LW=20 HW=45 DEST_FILE="t3_out" ./MP4/scripts/run_test3.sh

set -u

PATTERN_B="${PATTERN_B:-Sign}"
SRC_FILE="${SRC_FILE:-MP4/data/dataset2.csv}"
DEST_FILE="${DEST_FILE:-test3_out}"
RATE="${RATE:-150}"
LW="${LW:-20}"
HW="${HW:-45}"
TASKS="${TASKS:-3}"

./MP4/bin/rs_leader \
    RainStorm 2 "$TASKS" \
    ./MP4/bin/op_filter "$PATTERN_B" \
    ./MP4/bin/op_transform "--cols 0-2" \
    "$SRC_FILE" "$DEST_FILE" \
    false true "$RATE" "$LW" "$HW"

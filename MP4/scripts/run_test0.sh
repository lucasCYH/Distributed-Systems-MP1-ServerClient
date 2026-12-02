#!/usr/bin/env bash
# Test 0 (Pre-test): Application 0 (Identity) on Dataset 1, exactly_once=true, INPUT_RATE=200.
# Run from repo root (~/Distributed-Systems) on VM1.
# Configurable env vars: SRC_FILE, DEST_FILE, RATE, TASKS

set -u

SRC_FILE="${SRC_FILE:-MP4/data/dataset1.csv}"
DEST_FILE="${DEST_FILE:-test0_out}"
RATE="${RATE:-200}"
TASKS="${TASKS:-3}"

./MP4/bin/rs_leader \
    RainStorm 1 "$TASKS" \
    ./MP4/bin/op_identity "" \
    "$SRC_FILE" "$DEST_FILE" \
    true false "$RATE"

#!/usr/bin/env python3
"""
Deterministic dataset generator for MP4 RainStorm vs Spark Streaming benchmarks.
Generates two ~100 MB datasets with a fixed random seed so running this script on
all 10 VMs produces byte-identical datasets locally on every VM.

Dataset 1 (ds1_signs): Expanded Austin Roadway Sign Assets CSV (derived from MP4/data/dataset2.csv).
Dataset 2 (ds2_weblogs): Synthetic Web Server Access Log CSV.

Each dataset is written as:
  - <out_dir>/<name>.csv              (single file for RainStorm Source)
  - <out_dir>/<name>_parts/part_*.csv (10 chunk files for Spark Structured Streaming file source)
"""

import argparse
import os
import random


def generate_dataset1(seed_csv: str, out_dir: str, target_mb: int, seed: int) -> None:
    rng = random.Random(seed)
    lines = []
    if os.path.exists(seed_csv):
        with open(seed_csv, "r", encoding="utf-8", errors="ignore") as f:
            header = f.readline()  # skip header
            for ln in f:
                ln = ln.strip()
                if ln:
                    lines.append(ln)
    if not lines:
        # Fallback synthetic roadway sign rows if seed CSV is absent
        codes = ["R7-9A", "D11-1", "R3-17", "R4-4", "R7-9", "R7-201P", "R9-5", "P1", "D3-1"]
        cats = ["SIGN_REGULATORY", "SIGN_GUIDE", "SIGN_WARNING", "SIGN_POLE"]
        subs = ["Bicycle", "Parking", "Street Name", "Pedestrian", "Speed Limit"]
        for i in range(1000):
            c = codes[i % len(codes)]
            cat = cats[i % len(cats)]
            sub = subs[i % len(subs)]
            lines.append(
                f'"{10000+i}","{20000+i}",{c},SIGN MESSAGE {i},Sign Post,18 x 24 in,'
                f'{cat},{sub},NE,1.0,2.0,1.0,QC Complete,,,,2022 Jan 01 12:00:00 AM,'
                f'2023 Jan 01 12:00:00 PM,2024 Jan 01 12:00:00 PM,30.26,-97.74,POINT (-97.74 30.26)'
            )

    target_bytes = target_mb * 1024 * 1024
    parts_dir = os.path.join(out_dir, "ds1_signs_parts")
    os.makedirs(parts_dir, exist_ok=True)
    single_path = os.path.join(out_dir, "ds1_signs.csv")

    num_parts = 10
    part_files = [
        open(os.path.join(parts_dir, f"part_{p:02d}.csv"), "w", encoding="utf-8")
        for p in range(num_parts)
    ]

    written = 0
    rows = 0
    with open(single_path, "w", encoding="utf-8") as sf:
        while written < target_bytes:
            base = lines[rng.randrange(len(lines))]
            row = base + "\n"
            sf.write(row)
            part_files[rows % num_parts].write(row)
            written += len(row)
            rows += 1

    for pf in part_files:
        pf.close()

    print(f"[ds1_signs] generated {rows} rows ({written / (1024*1024):.1f} MiB) in {out_dir}")


def generate_dataset2(out_dir: str, target_mb: int, seed: int) -> None:
    rng = random.Random(seed + 100)
    methods = ["GET", "POST", "PUT", "DELETE"]
    endpoints = [
        "/api/v1/orders",
        "/api/v1/users",
        "/api/v1/search",
        "/api/v1/checkout",
        "/api/v1/inventory",
        "/static/app.js",
        "/static/main.css",
        "/healthz",
    ]
    levels = ["INFO", "INFO", "INFO", "WARN", "ERROR"]
    agents = [
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/537.36 Chrome/120.0",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Firefox/121.0",
        "curl/8.4.0 benchmark-client-node-cluster-stream-analytics-workload",
    ]

    target_bytes = target_mb * 1024 * 1024
    parts_dir = os.path.join(out_dir, "ds2_weblogs_parts")
    os.makedirs(parts_dir, exist_ok=True)
    single_path = os.path.join(out_dir, "ds2_weblogs.csv")

    num_parts = 10
    part_files = [
        open(os.path.join(parts_dir, f"part_{p:02d}.csv"), "w", encoding="utf-8")
        for p in range(num_parts)
    ]

    written = 0
    rows = 0
    with open(single_path, "w", encoding="utf-8") as sf:
        while written < target_bytes:
            ts = f"2026-12-01T{rows % 24:02d}:{(rows // 24) % 60:02d}:{(rows // 1440) % 60:02d}"
            ip = f"10.0.{(rows // 256) % 256}.{rows % 256}"
            method = methods[rng.randrange(len(methods))]
            ep = endpoints[rng.randrange(len(endpoints))]
            lvl = levels[rng.randrange(len(levels))]
            status = 500 if lvl == "ERROR" else (404 if lvl == "WARN" else 200)
            nbytes = rng.randint(128, 65536)
            ua = agents[rng.randrange(len(agents))]
            row = f"{ts},{ip},{method},{ep},{lvl},{status},{nbytes},{ua},req_id={rows:09d}\n"
            sf.write(row)
            part_files[rows % num_parts].write(row)
            written += len(row)
            rows += 1

    for pf in part_files:
        pf.close()

    print(f"[ds2_weblogs] generated {rows} rows ({written / (1024*1024):.1f} MiB) in {out_dir}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out-dir", default="MP4/bench_data")
    parser.add_argument("--seed-csv", default="MP4/data/dataset2.csv")
    parser.add_argument("--size-mb", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    generate_dataset1(args.seed_csv, args.out_dir, args.size_mb, args.seed)
    generate_dataset2(args.out_dir, args.size_mb, args.seed)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
Spark Structured Streaming benchmark applications matching RainStorm's 4 experiments:
  - 1A: Dataset 1 (ds1_signs)   Filter("SIGN_REGULATORY") + AggregateByKey(col 2)
  - 1B: Dataset 1 (ds1_signs)   Filter("Sign")            + Transform(cols 0-2)
  - 2A: Dataset 2 (ds2_weblogs) Filter("ERROR")           + AggregateByKey(col 3)
  - 2B: Dataset 2 (ds2_weblogs) Filter("/api/")           + Transform(cols 0-2)

Usage:
  ~/spark/bin/spark-submit --master spark://10.0.0.1:7077 \
      MP4/bench/spark_apps.py --exp 1A --input-dir file:///home/cluster_user/Distributed-Systems/MP4/bench_data/ds1_signs_parts \
      --out-dir /tmp/spark_out_1a --tasks 3
"""

import argparse
import shutil
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, expr, split


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--exp", required=True, choices=["1A", "1B", "2A", "2B"])
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--tasks", type=int, default=3)
    args = parser.parse_args()

    ckpt_dir = args.out_dir + "_ckpt"
    out_path = args.out_dir + "_out"
    shutil.rmtree(ckpt_dir, ignore_errors=True)
    shutil.rmtree(out_path, ignore_errors=True)

    spark = (
        SparkSession.builder
        .appName(f"MP4_Spark_Bench_{args.exp}")
        .config("spark.sql.shuffle.partitions", str(args.tasks))
        .config("spark.default.parallelism", str(args.tasks))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Read streaming text lines from the input directory
    raw = spark.readStream.format("text").load(args.input_dir)

    if args.exp == "1A":
        # Stage 1: Filter lines containing "SIGN_REGULATORY"
        # Stage 2: Group by column 2 (MUTCD Code) and count
        filtered = raw.filter(col("value").contains("SIGN_REGULATORY"))
        # Parse CSV columns properly using Spark's built-in from_csv / regex split
        cols = split(col("value"), ",")
        result = filtered.select(cols.getItem(2).alias("group_key")).groupBy("group_key").count()
        output_mode = "complete"
    elif args.exp == "1B":
        # Stage 1: Filter lines containing "Sign"
        # Stage 2: Transform -> extract fields 0-2
        filtered = raw.filter(col("value").contains("Sign"))
        cols = split(col("value"), ",")
        result = filtered.select(
            concat_ws(",", cols.getItem(0), cols.getItem(1), cols.getItem(2)).alias("out_line")
        )
        output_mode = "append"
    elif args.exp == "2A":
        # Stage 1: Filter lines containing "ERROR"
        # Stage 2: Group by column 3 (endpoint) and count
        filtered = raw.filter(col("value").contains("ERROR"))
        cols = split(col("value"), ",")
        result = filtered.select(cols.getItem(3).alias("group_key")).groupBy("group_key").count()
        output_mode = "complete"
    else:  # 2B
        # Stage 1: Filter lines containing "/api/"
        # Stage 2: Transform -> extract fields 0-2 (timestamp, ip, method)
        filtered = raw.filter(col("value").contains("/api/"))
        cols = split(col("value"), ",")
        result = filtered.select(
            concat_ws(",", cols.getItem(0), cols.getItem(1), cols.getItem(2)).alias("out_line")
        )
        output_mode = "append"

    total_output_rows = [0]

    def write_batch(batch_df, batch_id):
        if output_mode == "complete":
            # Sum of per-key counts equals the exact number of matching tuples aggregated
            row = batch_df.agg({"count": "sum"}).collect()[0]
            total_output_rows[0] = int(row[0] or 0)
            batch_df.write.mode("overwrite").csv(out_path)
        else:
            cnt = batch_df.count()
            total_output_rows[0] += cnt
            batch_df.write.mode("append").csv(out_path)

    t0 = time.monotonic()
    query = (
        result.writeStream
        .outputMode(output_mode)
        .foreachBatch(write_batch)
        .option("checkpointLocation", ckpt_dir)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    elapsed = time.monotonic() - t0

    out_tuples = total_output_rows[0]
    tps = out_tuples / elapsed if elapsed > 0 else 0.0
    print(f"RESULT|spark|{args.exp}|out_tuples={out_tuples}|elapsed_sec={elapsed:.3f}|tps={tps:.2f}")

    spark.stop()


if __name__ == "__main__":
    main()

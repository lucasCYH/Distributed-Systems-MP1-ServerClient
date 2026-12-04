# RainStorm (MP4)

Distributed stream-processing framework built on MP1 (distributed log grep),
MP2 (gossip membership / failure detection), and MP3 (DKVS with N=3, R=2, W=2,
1 MiB max value size). Supports up to 3 stages, arbitrary external operators
over stdin/stdout, exactly-once semantics under task failures, and autoscaling.

## Build

From the repo root (or `make` inside `MP4/`):

```sh
make -C MP1 && make -C MP4
```

Produces `MP4/bin/{mp3,rs_agent,rs_leader,rs_worker,rs_source,op_identity,op_filter,op_aggregate,op_transform}`.

## Cluster Setup

Machines are listed in `MP4/config/machines-remote.txt` as `id ip port`.
Machine 1 is the introducer and leader.

```sh
./MP4/scripts/cluster.sh deploy      # sync repo to all 10 VMs and build MP1 + MP4
./MP4/scripts/cluster.sh fetch_data  # push & unzip MP4-data.zip into MP4/data/ on all VMs
./MP4/scripts/cluster.sh start [id]  # start MP1 server, MP3 DKVS, and rs_agent
./MP4/scripts/cluster.sh status      # check running processes across all 10 VMs
./MP4/scripts/cluster.sh stop  [id]  # stop all MP1/MP3/MP4 processes
```

Switch DKVS to Eventual consistency (`N=3, R=2, W=2`) on VM1:

```sh
echo "consistency_mode eventual-noRR" >> cmd_mp3_1.txt
```

## Run

Run from the repo root on VM1:

```sh
./MP4/bin/rs_leader \
  RainStorm <Nstages> <Mtasks_per_stage> \
  <op1_exe> <op1_args> ... <opNstages_exe> <opNstages_args> \
  <input_src_file> <DKVS_dest_file> \
  <exactly_once:true|false> <autoscale_enabled:true|false> \
  <INPUT_RATE> [<LW> <HW>]
```

Parameterized demo scripts (configurable via env vars):

```sh
DEST_FILE=t0_out ./MP4/scripts/run_test0.sh
PATTERN_A=Bicycle COL_N=2 DEST_FILE=t1_out ./MP4/scripts/run_test1.sh
PATTERN_A=Bicycle COL_N=2 DEST_FILE=t2_out ./MP4/scripts/run_test2.sh
PATTERN_B=Sign RATE=150 LW=20 HW=45 DEST_FILE=t3_out ./MP4/scripts/run_test3.sh
```

Leader CLI commands (stdin): `list_tasks`, `kill_task <vm_id> <pid>`,
`dump_log <vm_id> <pid> <filename>`, `final_stage_output <DKVS_dest_file>`,
`terminate_run`, `quit`.

## Query Audit Trails

Each run creates new timestamped files in `logs/leader_*.log`, `logs/source_*.log`,
and `logs/worker_*.log` (ISO local timestamps). Query across all 10 VMs via MP1:

```sh
./MP1/bins/client
grep TASK_RESTART
grep AUTOSCALE
grep REJECTED_DUP
```

## Benchmarks (RainStorm vs. Spark Streaming)

```sh
./MP4/bench/setup_spark.sh install        # install Spark 4.1.3 on all 10 VMs
./MP4/bench/setup_spark.sh start          # start Spark Standalone Master + 10 Workers
./MP4/bench/setup_spark.sh gen_data 200   # generate two 200 MiB datasets on all VMs
TRIALS=3 ./MP4/bench/run_benchmarks.sh    # run 4 experiments x 3 trials on VM1
python3 MP4/bench/plot_results.py         # summarize & generate SVG/PNG plots
./MP4/bench/setup_spark.sh stop
```

## Test

Unit and integration tests (`test_dkvs_client`, `test_agent_leader`, `test_pipeline`,
`test_exactly_once`, `test_autoscaling`):

```sh
make -C MP4 test
```

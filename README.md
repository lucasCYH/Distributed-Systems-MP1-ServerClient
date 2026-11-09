# Distributed Heartbeat

MP3 is a replicated key-value store built on MP2 (see [MP3](#mp3-replicated-key-value-store) below).
MP2 is a gossip-based membership protocol (optional suspicion mode).
MP1 is a distributed grep used to query every machine's MP2 log.

## Build

```sh
make -C MP1 && make -C MP2
```

## Run

Machines are listed in `MP2/config/machines-remote.txt` as `id ip port`.
Machine 1 is the introducer and must be running for others to join.

```sh
./deploy.sh deploy      # sync the repo to all 10 hosts and build MP1 + MP2
./deploy.sh start [id]  # start servers (all, or one)
./deploy.sh stop  [id]  # stop servers
```

`MP1/deploy.sh {deploy|start|stop} [id]` does the same for the MP1 grep server only.

MP2 commands (stdin): `list_mem`, `list_self`, `join`, `leave`,
`switch {suspect, nosuspect}`, `display_suspects`, `display_protocol`, `set_drop_rate <0-100>`.

## Query logs

Each MP2 node writes `logs/machine.<id>.log`. Run the MP1 client from the repo root,
then type a grep command; it runs on every machine and prints matches plus a per-machine count
(`end` to quit):

```sh
./MP1/bins/client
grep INFO       # joins, leaves, mode switches
grep WARN       # failures (FAIL) and suspicions (SUSPECT)
grep ERROR      # socket / bind errors, ...
```

## Test

Local tests, 127.0.0.1 with ports 9081+:

```sh
./MP2/tests/test_normal_moves.sh   # join / leave / list_mem / list_self
./MP2/tests/test_suspect.sh        # switch suspect/nosuspect, display_suspects
```

---

# MP3: replicated key-value store

Consistent-hashing ring, 5 replicas per key, modes `strong` (R = W = 3),
`eventual-noRR` and `eventual-RR` (R = W = 2). Run everything from the repo root.

## Build

```sh
make -C MP3        # MP3/bin/mp3
```

## Test

```sh
make -C MP3 test_demo                   # demo Tests 1-3 on 10 local nodes
make -C MP3 test_demo ARGS="--seed 42"  # repeat a demo run
```

The demo test uses 127.0.0.1-10. On macOS add them once:
`for i in $(seq 2 10); do sudo ifconfig lo0 alias 127.0.0.$i up; done`

## Run

```sh
./deploy/MP3.sh deploy [id]  # sync and build on the VMs (stop nodes first)
./deploy/MP3.sh start  [id]  # runs ./MP3/bin/mp3 -i <id> --cli on each VM
./deploy/MP3.sh stop   [id]
```

MP3 commands (stdin): `put <key> <file>`, `get <key> <file>`, `ls <key>`, `liststore`,
`getfromreplica <VM> <key> <file>`, `multiput <key> <VM1> ... <VMn>`,
`consistency_mode {strong, eventual-noRR, eventual-RR}`, `list_mem`, `list_mem_ids`.

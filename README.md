# Distributed Heartbeat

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

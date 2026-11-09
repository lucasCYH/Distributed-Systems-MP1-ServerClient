#pragma once
#include <istream>
#include <node.hpp>

// `bench` CLI command, for the read-repair experiment in the report:
//   bench preload <nkeys> [threads] [id]
//       put this VM's share of bench_0 .. bench_<nkeys-1> (1 KiB each), waiting for all replicas
//   bench run <noRR|RR> <secs> <nkeys> [clients] [id]
//       closed-loop clients, eventual consistency with R = W = 1:
//       50% get / 50% put, 99% of ops on the 10 hot keys bench_0 .. bench_9
// Each prints one "[bench] ... id=<id>" line when done. The bench uses its own
// KVStore, so the node's own mode and R/W are left alone.
void benchCommand(std::istream& args, MembershipList* ml, int self_id, int nvms);

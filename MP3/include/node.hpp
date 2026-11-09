#pragma once
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <logger.hpp>
#include <mutex>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

using TimePoint = std::chrono::steady_clock::time_point;

enum MachineState : uint8_t {
  Dead = 0,
  Alive = 1,
  Suspicious = 2,
  Unknown = 3,
  Left = 4,
};

enum PROTOCOL_MODE { GOSSIP, GOSSIP_S };

struct FailureTimeouts {
  std::chrono::milliseconds live{1800};
  std::chrono::milliseconds Suspicious{1000};
  std::chrono::milliseconds dead{4000};
};

struct SuspectRecord {
  std::string ip;
  std::string port;
  std::string time_str;
};

class Node {
public:
  std::string ip;
  std::string port;
  long heartbeat{0};
  int node_id{-1};
  uint64_t ring_id;
  MachineState state{MachineState::Unknown};
  TimePoint last_update{};
  std::string encode();
  static Node decode(std::string);
};

class MembershipList {
public:
  std::vector<Node> nodes;
  Node this_node;
  std::vector<SuspectRecord> suspect_history;
  std::vector<Node> ring_nodes;

  MembershipList(std::string ip, std::string port, Logger &logger);

  void initiate(std::string ip, std::string port);
  void list_mem();
  void display_suspects();
  void record_suspect(const std::string &ip, const std::string &port);
  void list_self();
  Node get_self();
  void join();
  void leave();
  void list_mem_ids();
  std::vector<Node> get_replicas(std::string key);
  // Returns true if some nodes are suspected.
  bool update(const std::vector<Node> &arrive, const std::string &sender);
  void close_suspicious();
  std::vector<Node> get_random_k_members(int k);
  std::vector<Node> copy_memlist();
  std::string encode();
  void increment_self_heartbeat();
  void check_timeouts(const FailureTimeouts &timeout, PROTOCOL_MODE mode);
  // Parses a gossip/join message body; malformed entries are logged and
  // skipped.
  std::vector<Node> decode(std::string &s);
  int get_node_id_from_config(const std::string& ip, const std::string& port);
  static uint64_t hash(std::string ip);

private:
  // Heartbeat, recvMessage and main all use this same resource.
  mutable std::mutex mu_;
  Logger &logger; // owned by GossipEngine
};

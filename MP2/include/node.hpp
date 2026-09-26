#pragma once
#include <algorithm>
#include <cstdint>
#include <mutex>
#include <ctime>
#include <chrono>
#include <iostream>
#include <logger.hpp>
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
};

enum PROTOCOL_MODE { GOSSIP, GOSSIP_S };

// How long a member may go without a heartbeat bump before we act on it.
struct FailureTimeouts {
  std::chrono::milliseconds live{2000};       // Alive -> Suspicious (GOSSIP_S) or Dead (GOSSIP)
  std::chrono::milliseconds Suspicious{2000}; // Suspicious -> Dead
  std::chrono::milliseconds dead{4000};       // Dead -> removed from the list
};

class Node {
public:
  std::string ip;
  std::string port;
  // Heartbeat counter, bumped only by the node itself (once per heartbeat
  // round). Starts at the join time in epoch ms, so a restarted node's counter
  // is always ahead of anything its previous incarnation ever gossiped.
  long heartbeat{0};
  MachineState state{MachineState::Unknown};
  TimePoint last_update{};
  std::string encode();
  static Node decode(std::string);
};

class MembershipList {
public:
  std::vector<Node> nodes;
  Node this_node;

  MembershipList(std::string ip, std::string port, Logger &logger);

  void initiate(std::string ip, std::string port);
  void list_mem();
  void display_suspects();
  void list_self();
  Node get_self();
  void join();
  void leave();
  void update(const std::vector<Node> &arrive, const std::string &sender);
  void close_suspicious();
  std::vector<Node> get_random_k_members(int k);
  std::string encode();
  void increment_self_heartbeat();
  void check_timeouts(const FailureTimeouts &timeout, PROTOCOL_MODE mode);
  // Parses a gossip/join message body; malformed entries are logged and skipped.
  std::vector<Node> decode(std::string &s);

private:
  // Heartbeat, recvMessage and main.cpp all use this same resource.
  mutable std::mutex mu_;
  Logger &logger; // owned by GossipEngine
};

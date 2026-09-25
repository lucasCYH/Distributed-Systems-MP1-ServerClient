#pragma once
#include <algorithm>
#include <cstdint>
#include <mutex>
#include <ctime>
#include <chrono>
#include <iostream>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

// using namespace std;
using TimePoint = std::chrono::steady_clock::time_point;

enum MachineState : uint8_t {
  Dead = 0,
  Alive = 1,
  Suspicious = 2,
  Unknown = 3,
};

// Wire-format parsing helpers. Gossip packets arrive from the network and from
// nodes running older builds, so parsing must never throw: an exception escaping
// a gossip/recv thread calls std::terminate and takes the whole node down.
namespace wire {

// true + port in `out` only for a decimal 1..65535.
inline bool parse_port(const std::string &s, int &out) {
  if (s.empty() || s.size() > 5 ||
      s.find_first_not_of("0123456789") != std::string::npos)
    return false;
  int p = 0;
  for (char c : s)
    p = p * 10 + (c - '0');
  if (p <= 0 || p > 65535)
    return false;
  out = p;
  return true;
}

inline bool parse_port(const std::string &s) {
  int ignored = 0;
  return parse_port(s, ignored);
}

// Dotted quad, so header tokens like "MODE:0:0" / "TYPE:JOIN" can never be
// mistaken for an address.
inline bool valid_ipv4(const std::string &s) {
  int octets = 0, digits = 0, value = 0;
  for (char c : s) {
    if (c == '.') {
      if (digits == 0 || value > 255)
        return false;
      ++octets;
      digits = 0;
      value = 0;
    } else if (c >= '0' && c <= '9') {
      if (++digits > 3)
        return false;
      value = value * 10 + (c - '0');
    } else {
      return false;
    }
  }
  return octets == 3 && digits > 0 && value <= 255;
}

inline bool parse_timestamp(const std::string &s, long &out) {
  if (s.empty() || s.size() > 19 ||
      s.find_first_not_of("0123456789") != std::string::npos)
    return false;
  out = 0;
  for (char c : s)
    out = out * 10 + (c - '0');
  return true;
}

inline bool valid_state(const std::string &s) {
  return s.size() == 1 && s[0] >= '0' && s[0] <= '3';
}

} // namespace wire

class Node {
public:
  std::string ip;
  std::string port;
  long timestamp{0};
  MachineState state{MachineState::Unknown};
  TimePoint last_update{};
  std::string encode();
  static Node decode(std::string);
};

class MembershipList {
public:
  std::vector<Node> nodes;
  Node this_node;

  MembershipList(std::string ip, std::string port);
  explicit MembershipList(std::vector<Node> nodes): nodes {std::move(nodes)} {}

  // mu_ 讓 copy/move 一律不可行，這裡明寫出來，誤用時錯誤訊息才會指到這行
  // 而不是「implicitly declared copy ctor is deleted」。
  MembershipList(const MembershipList &) = delete;
  MembershipList &operator=(const MembershipList &) = delete;
  MembershipList(MembershipList &&) = delete;
  MembershipList &operator=(MembershipList &&) = delete;

  void initiate(std::string ip, std::string port);
  void list_mem();
  void display_suspects();
  void list_self();
  std::vector<Node> get_nodes() {
    std::lock_guard<std::mutex> lk(mu_);
    return nodes;
  }
  Node get_self();
  void join();
  void leave();
  // 只吃 node 清單，不吃 MembershipList：MembershipList 帶 mutex，不可複製
  // 也不可 move，用值回傳/傳遞會逼編譯器去找被刪掉的 copy ctor。
  void update(const std::vector<Node> &arrive);
  std::vector<Node> get_random_k_members(int k);
  std::string encode();
  void increment_self_heartbeat();
  void check_timeouts(std::chrono::milliseconds, std::chrono::milliseconds);
  static std::vector<Node> decode(std::string &s);
  static MachineState deserialize(std::string &s);
  // Builds a Node from four wire tokens; false (and `out` untouched) if
  // they are not a well-formed entry.
  static bool parse_entry(const std::string &ip, const std::string &port,
                          const std::string &timestamp,
                          const std::string &state, Node &out);

private:
  // nodes/this_node 被 recv thread、heartbeat thread、main thread 同時碰，
  // 每個 public method 都必須在這把鎖底下操作。
  mutable std::mutex mu_;
};

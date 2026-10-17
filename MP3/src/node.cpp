#include <algorithm>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <gossip.hpp>
#include <machine.hpp>
#include <SHA1.hpp>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <node.hpp>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>


using namespace std;

static string id(const Node &node) { return node.ip + ":" + node.port; }

bool cmp(const Node& a, const Node& b) {
  return a.ring_id < b.ring_id;
}

static string get_current_time_str() {
  auto now = chrono::system_clock::now();
  auto t = chrono::system_clock::to_time_t(now);
  auto ms = chrono::duration_cast<chrono::milliseconds>(
                now.time_since_epoch()) %
            1000;
  ostringstream ss;
  ss << put_time(localtime(&t), "%F %T") << "."
     << setfill('0') << setw(3) << ms.count();
  return ss.str();
}

MembershipList::MembershipList(string ip, string port, Logger &logger)
    : logger(logger) {
  this->initiate(ip, port);
}

void MembershipList::record_suspect(const string &ip, const string &port) {
  suspect_history.push_back({ip, port, get_current_time_str()});
}

void MembershipList::initiate(string ip, string port) {
  std::lock_guard<std::mutex> lk(mu_);
  this_node.ip = ip;
  this_node.port = port;
  this_node.heartbeat =
      static_cast<long>(chrono::duration_cast<chrono::milliseconds>(
                            chrono::system_clock::now().time_since_epoch())
                            .count());
  this_node.state = MachineState::Alive;
  this_node.ring_id = hash(ip);
  this_node.node_id = get_node_id_from_config(ip, port);
  nodes.push_back(this_node);
  ring_nodes.push_back(this_node);
  suspect_history.clear();
}

void MembershipList::list_mem() {
  std::lock_guard<std::mutex> lk(mu_);
  for (Node &node : nodes) {
    if (node.state == MachineState::Dead || node.state == MachineState::Left)
      continue;
    std::cout << node.ip << " " << node.port << " " << node.heartbeat
              << std::endl;
  }
}

void MembershipList::list_mem_ids() {
  std::lock_guard<std::mutex> lk(mu_);
  for (Node &node: ring_nodes) {
    std::cout << node.ring_id << " " << node.ip << " " << node.port << " " << node.heartbeat
              << std::endl;
  }
}

void MembershipList::list_self() {
  std::lock_guard<std::mutex> lk(mu_);
  std::cout << this_node.ip << " " << this_node.port << " "
            << this_node.heartbeat << std::endl;
}

Node MembershipList::get_self() {
  std::lock_guard<std::mutex> lk(mu_);
  return this_node;
}

std::vector<Node> MembershipList::get_replicas(std::string key) {
  uint64_t key_id = SHA1::hash64(key);
  int N = 5;
  std::vector<Node> replicaList;

  if (ring_nodes.empty()) return replicaList;

  // 1. find the first node which ring_id >= key_id
  size_t start_idx = 0;
  for (size_t i = 0; i < ring_nodes.size(); ++i) {
    if (ring_nodes[i].ring_id >= key_id) {
      start_idx = i;
      break;
    }
  }

  // 2. collect N nodes clockwise
  for (size_t i = 0; i < static_cast<size_t>(N) && i < ring_nodes.size(); ++i) {
    replicaList.push_back(ring_nodes[(start_idx + i) % ring_nodes.size()]);
  }

  return replicaList;
}

vector<Node> MembershipList::get_random_k_members(int k) {
  std::lock_guard<std::mutex> lk(mu_);
  int n = static_cast<int>(nodes.size());
  if (n <= 0 || k <= 0)
    return {};
  k = min(k, n);
  std::vector<int> idx(n);
  std::iota(idx.begin(), idx.end(), 0);
  static std::mt19937 rng(std::random_device{}());
  std::shuffle(idx.begin(), idx.end(), rng);
  idx.resize(k);

  vector<Node> out;
  for (int i : idx) {
    out.push_back(nodes[i]);
  }
  return out;
}

// Higher rank -> update
static int state_rank(MachineState s) {
  switch (s) {
  case MachineState::Left:
    return 3;
  case MachineState::Dead:
    return 2;
  case MachineState::Suspicious:
    return 1;
  default:
    return 0;
  }
}

// Order:
// Alive, timestamp + 1
// Dead, timestamp
// Suspicious, timestamp
// Alive, timestamp
// Mode: GOSSIP, GOSSIP_S
bool MembershipList::update(const vector<Node> &arrive, const string &sender) {
  int suspected = false;
  std::lock_guard<std::mutex> lk(mu_);
  auto now = chrono::steady_clock::now();

  for (const Node &in : arrive) {
    if (in.ip == this_node.ip && in.port == this_node.port) {
      if (in.state == MachineState::Suspicious)
        suspected = true;
      continue;
    }

    auto it = std::find_if(nodes.begin(), nodes.end(), [&](const Node &n) {
      return n.ip == in.ip && n.port == in.port;
    });

    

    // found new neighbor
    if (it == nodes.end()) {
      if (in.state == MachineState::Alive ||
          in.state == MachineState::Suspicious) {
        Node fresh = in;
        fresh.last_update = now;
        fresh.ring_id = SHA1::hash64(fresh.ip);
        fresh.node_id = get_node_id_from_config(fresh.ip, fresh.port);
        nodes.push_back(fresh);

        auto ring_it = std::find_if(ring_nodes.begin(), ring_nodes.end(), [&](const Node &n) {
        return n.ip == in.ip && n.port == in.port;
        });
        if (ring_it == ring_nodes.end()) {
          ring_nodes.push_back(fresh);
          std::sort(ring_nodes.begin(), ring_nodes.end(), &cmp);
        }
    

        if (in.state == MachineState::Suspicious) {
          record_suspect(in.ip, in.port);
          logger.warn("SUSPECT " + id(in) + " src=" + sender);
        } else {
          logger.info("JOIN " + id(in) + " src=" + sender);
        }
      }
      continue;
    }

    // found new neighbor (add to ring)
    

    bool newer = in.heartbeat > it->heartbeat;
    bool worse = in.heartbeat == it->heartbeat &&
                 state_rank(in.state) > state_rank(it->state);
    if (it->state == MachineState::Dead || it->state == MachineState::Left)
      continue;
    if (newer || worse) {
      if (in.state == MachineState::Left)
        logger.info("LEAVE " + id(in) + " src=" + sender);
      else if (in.state == MachineState::Suspicious &&
               it->state != MachineState::Suspicious) {
        record_suspect(in.ip, in.port);
        logger.warn("SUSPECT " + id(in) + " src=" + sender);
      }
      else if (in.state == MachineState::Alive &&
               it->state == MachineState::Suspicious)
        logger.info("UNSUSPECT " + id(in) + " src=" + sender);
      else if (in.state == MachineState::Dead)
        logger.warn("FAIL " + id(in) + " src=" + sender);
      it->heartbeat = in.heartbeat;
      it->state = in.state;
      it->last_update = now;
    }
  }
  return suspected;
}

void MembershipList::increment_self_heartbeat() {
  std::lock_guard<std::mutex> lk(mu_);
  ++this_node.heartbeat;
  this_node.state = MachineState::Alive;
  for (Node &node : nodes) {
    if (node.ip == this_node.ip && node.port == this_node.port) {
      node.heartbeat = this_node.heartbeat;
      node.last_update = chrono::steady_clock::now();
      node.state = MachineState::Alive;
      break;
    }
  }
}

void MembershipList::check_timeouts(const FailureTimeouts &timeout,
                                    PROTOCOL_MODE mode) {
  std::lock_guard<std::mutex> lk(mu_);
  auto now = chrono::steady_clock::now();

  for (Node &node : nodes) {
    if (node.ip == this_node.ip && node.port == this_node.port)
      continue; // never time out ourselves
    auto dur = now - node.last_update;
    if (node.state == MachineState::Alive && dur > timeout.live) {
      node.last_update = now;
      if (mode == PROTOCOL_MODE::GOSSIP_S) {
        node.state = MachineState::Suspicious;
        record_suspect(node.ip, node.port);
        string msg = "SUSPECT " + id(node);
        logger.warn(msg);
        std::cout << msg << std::endl;
      } else {
        node.state = MachineState::Dead;
        logger.warn("FAIL " + id(node) + " src=local");
      }
    } else if (node.state == MachineState::Suspicious &&
               dur > timeout.Suspicious) {
      node.state = MachineState::Dead;
      node.last_update = now;
      logger.warn("FAIL " + id(node) + " src=local");
    }
  }

  nodes.erase(std::remove_if(nodes.begin(), nodes.end(),
                             [&](const Node &node) {
                               bool expired =
                                   (node.state == MachineState::Dead ||
                                    node.state == MachineState::Left) &&
                                   now - node.last_update > timeout.dead;
                               if (expired)
                                 logger.info("REMOVE " + id(node));
                               return expired;
                             }),
              nodes.end());
}

void MembershipList::display_suspects() {
  std::lock_guard<std::mutex> lk(mu_);
  for (const auto &record : suspect_history) {
    std::cout << record.ip << " " << record.port << " " << record.time_str
              << std::endl;
  }
}

void MembershipList::close_suspicious() {
  std::lock_guard<std::mutex> lk(mu_);
  auto now = chrono::steady_clock::now();
  for (Node &node : nodes) {
    if (node.state == MachineState::Suspicious) {
      // Fresh timeout window, otherwise it is marked Dead on the next round.
      node.state = MachineState::Dead;
      node.last_update = now;
      logger.info("UNSUSPECT " + id(node) + " reason=nosuspect");
    }
  }
}

void MembershipList::join() {
  std::lock_guard<std::mutex> lk(mu_);
  this_node.state = MachineState::Alive;
  for (Node &node : nodes) {
    if (node.ip == this_node.ip && node.port == this_node.port) {
      node.state = MachineState::Alive;
      return;
    }
  }
  nodes.push_back(this_node);
  logger.info("JOIN self " + id(this_node));
}

void MembershipList::leave() {
  std::lock_guard<std::mutex> lk(mu_);
  ++this_node.heartbeat;
  this_node.state = MachineState::Left;
  for (Node &node : nodes) {
    if (node.ip == this_node.ip && node.port == this_node.port) {
      node.heartbeat = this_node.heartbeat;
      node.state = MachineState::Left;
      break;
    }
  }
  logger.info("LEAVE self " + id(this_node));
}

string Node::encode() {
  return this->ip + " " + this->port + " " + to_string(this->heartbeat) + " " +
         to_string(this->state);
}

Node Node::decode(string node_str) {
  stringstream ss(node_str);
  Node out;
  int state = MachineState::Unknown;
  if (ss >> out.ip >> out.port >> out.heartbeat >> state)
    out.state = static_cast<MachineState>(state);
  out.last_update = chrono::steady_clock::now();
  return out;
}

string MembershipList::encode() {
  std::lock_guard<std::mutex> lk(mu_);
  string mess;
  for (Node &node : nodes) {
    mess += node.encode();
    mess += " ";
  }
  return mess;
}

vector<Node> MembershipList::decode(string &s) {
  stringstream ss(s);
  string line, tok;
  // Skip MODE: TYPE:JOIN
  if (s.rfind("MODE:", 0) == 0 || s.rfind("TYPE:", 0) == 0)
    getline(ss, line);

  vector<string> tokens;
  while (ss >> tok)
    tokens.push_back(tok);

  vector<Node> out;
  for (size_t i = 0; i < tokens.size(); i += 4) {
    string entry = tokens[i];
    for (size_t j = i + 1; j < i + 4 && j < tokens.size(); j++)
      entry += " " + tokens[j];
    Node node = Node::decode(entry);
    if (node.state == MachineState::Unknown) {
      logger.warn("bad entry: \"" + entry + "\"");
      continue;
    }
    out.push_back(node);
  }
  return out;
}

uint64_t MembershipList::hash(std::string key) {
  return SHA1::hash64(key);
}

int MembershipList::get_node_id_from_config(const std::string& ip, const std::string& port) {
    static auto configs = read_all_machine_config(); // 只在第一次呼叫時讀檔
    for (const auto& cfg : configs) {
        if (cfg.ip == ip && cfg.port == port) {
            return cfg.id;
        }
    }
    return -1;
}
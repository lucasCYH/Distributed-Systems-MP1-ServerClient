#include <csignal>
#include <cstring>
#include <fstream>
#include <gossip.hpp>
#include <iostream>
#include <logger.hpp>
#include <machine.hpp>
#include <storage.hpp>
#include <kv_coordinator.hpp>
#include <kv_server.hpp>
#include <sstream>
#include <string>
#include <future>
#include <random>
#include <SHA1.hpp>

using namespace std;

extern std::string INTRODUCER_IP;
extern std::string INTRODUCER_PORT;

struct Options {
  int machine_id = -1;
  bool remote = false;
  string config_path = REMOTE_MACHINES_PATH;
};

// Returns an error message, or "" on success.
static string parse_args(int argc, char **argv, Options &opt) {
  for (int i = 1; i < argc; ++i) {
    string arg = argv[i];
    bool has_value = i + 1 < argc;
    if (arg == "-i" && has_value) {
      opt.machine_id = atoi(argv[++i]);
    } else if ((arg == "-c" || arg == "--config") && has_value) {
      opt.config_path = argv[++i];
    } else if (arg == "--remote") {
      opt.remote = true;
    } else {
      return "bad argument: " + arg;
    }
  }
  if (opt.machine_id < 0)
    return "missing -i <machine_id>";
  return "";
}

// CLI Command Handlers (Refactored for Readability)

static void handle_getfromreplica(stringstream &ss, GossipEngine &gossipengine, KVCoordinator &kvCoordinator) {
  string vm_addr, key, local_file;
  if (ss >> vm_addr >> key >> local_file) {
    string ip = vm_addr;
    int target_tcp_port = 0;
    size_t colon_pos = vm_addr.find(":");
    if (colon_pos != string::npos) {
      ip = vm_addr.substr(0, colon_pos);
      target_tcp_port = stoi(vm_addr.substr(colon_pos + 1));
    } else {
      for (const auto &n : gossipengine.member_list.nodes) {
        if (n.ip == ip) {
          target_tcp_port = stoi(n.port) + 500;
          break;
        }
      }
    }

    if (target_tcp_port == 0) {
      cout << "Could not resolve port for VM: " << vm_addr << endl;
    } else {
      CoordinageGetResult res = kvCoordinator.get_from_replica(ip, target_tcp_port, key);

      if (!res.success) {
        cout << "getfromreplica failed: " << res.error_msg << endl;
      } else if (res.not_found) {
        cout << "Key '" << key << "' NOT FOUND on " << vm_addr << endl;
      } else {
        ofstream ofs(local_file, ios::binary);
        if (!ofs) {
          cout << "Failed to open local file: " << local_file << endl;
        } else {
          ofs.write(res.value.data(), res.value.size());
          ofs.close();
          cout << "Successfully retrieved " << key << " (" << res.value.size() 
               << " bytes, tag <" << res.tag.timestamp << ", " << res.tag.process_id << ">) to " << local_file << endl;
        }
      }
    }
  } else {
    cout << "Usage: getfromreplica <VM_address> <key> <local_file_name>" << endl;
  }
}

static void handle_put(stringstream &ss, KVCoordinator &kvCoordinator, Logger &logger) {
  string key, local_file;
  if (ss >> key >> local_file) {
    ifstream ifs(local_file, ios::binary);
    if (!ifs) {
      cout << "Failed to open local file: " << local_file << endl;
    } else {
      stringstream buffer;
      buffer << ifs.rdbuf();
      string value = buffer.str();
      ifs.close();

      // check size (related to instruction, the biggest support size is 1MiB(1048576 bytes))
      if (value.size() > 1048576) {
        cout << "Error: File size exceeds limit." << endl;
      } else {
        uint64_t key_id = SHA1::hash64(key);
        logger.info("CLI put initiate key=" + key + " key_id=" + to_string(key_id));
        PutResult res = kvCoordinator.put(key, value);

        if (res.success) {
          logger.info("CLI put OK key=" + key + " acks=" + to_string(res.written_vms.size()));
          cout << "PUT Status: OK" << endl;
          cout << "Key ID: " << key_id << endl;
          cout << "Acknowledged by " << res.written_vms.size() << " nodes:" << endl;

          for (const auto &vm : res.written_vms) {
            cout << "  - " << vm << endl;
          }
        } else {
          logger.error("CLI put FAILED key=" + key + " err=" + res.error_msg);
          cout << "PUT Status: FAILED (" << res.error_msg << ")" << endl;
        }
      }
    }
  } else {
    cout << "Usage: put <key> <localfilename>" << endl;
  }
}

static void handle_get(stringstream &ss, KVCoordinator &kvCoordinator, Logger &logger) {
  string key, local_file;
  if (ss >> key >> local_file) {
    logger.info("CLI get initiate key=" + key);
    CoordinageGetResult res = kvCoordinator.get(key);

    if (!res.success) {
      logger.error("CLI get FAILED key=" + key + " err=" + res.error_msg);
      cout << "GET Status: FAILED (" << res.error_msg << ")" << endl;
    } else if (res.not_found) {
      logger.info("CLI get NOT_FOUND key=" + key);
      cout << "GET Status: NOT_FOUND" << endl;
    } else {
      ofstream ofs(local_file, ios::binary);
      if (!ofs) {
        cout << "Failed to open local file to write: " << local_file << endl;
      } else {
        ofs.write(res.value.data(), res.value.size());
        ofs.close();

        logger.info("CLI get OK key=" + key + " tag=<" + to_string(res.tag.timestamp) + "," + to_string(res.tag.process_id) + "> bytes=" + to_string(res.value.size()));
        cout << "GET Status: OK" << endl;
        cout << "Version Tag: <" << res.tag.timestamp << ", " << res.tag.process_id << ">" << endl;
        cout << "Saved " << res.value.size() << " bytes to " << local_file << endl;
      }
    }
  } else {
    cout << "Usage: get <key> <localfilename>" << endl;
  }
}

static void handle_consistency_mode(stringstream &ss, Storage &storage, GossipEngine &gossipengine,
                                    KVCoordinator &kvCoordinator, const machine_config &cfg, Logger &logger) {
  string new_mode_str;
  if (ss >> new_mode_str) {
    if (new_mode_str != "strong" && new_mode_str != "eventual-noRR" && new_mode_str != "eventual-RR") {
      cout << "Usage: consistency_mode {strong, eventual-noRR, eventual-RR}" << endl;
    } else {
      ConsistencyMode old_mode = kvCoordinator.get_mode();
      ConsistencyMode new_mode;
      if (new_mode_str == "strong") new_mode = ConsistencyMode::STRONG;
      else if (new_mode_str == "eventual-noRR") new_mode = ConsistencyMode::EVENTUAL_NO_RR;
      else new_mode = ConsistencyMode::EVENTUAL_RR;

      bool need_clear = (old_mode == ConsistencyMode::STRONG && new_mode != ConsistencyMode::STRONG) ||
                        (old_mode != ConsistencyMode::STRONG && new_mode == ConsistencyMode::STRONG);

      if (need_clear) {
        storage.clear_all();
      }
      kvCoordinator.set_mode(new_mode);

      KVMessage broadcast_req;
      broadcast_req.type = MessageType::SET_MODE_REQ;
      broadcast_req.key = new_mode_str;
      broadcast_req.value = need_clear ? "clear" : "keep";

      vector<string> success_vms;
      vector<string> failed_vms;

      for (const auto &node : gossipengine.member_list.nodes) {
        int target_tcp_port = stoi(node.port) + 500;
        if (node.ip == cfg.ip && node.port == cfg.port) {
          success_vms.push_back(node.ip + ":" + to_string(target_tcp_port) + " (self)");
          continue;
        }

        KVMessage resp;
        // broadcast to other machine on ring
        bool ok = KVCoordinator::call_rpc(node.ip, target_tcp_port, broadcast_req, resp, 1000);
        if (ok && resp.status == ResponseStatus::OK) {
          success_vms.push_back(node.ip + ":" + to_string(target_tcp_port));
        } else {
          failed_vms.push_back(node.ip + ":" + to_string(target_tcp_port));
        }
      }

      logger.info("consistency_mode switched to: " + new_mode_str);
      // output success message
      cout << "Consistency mode switched to: " << new_mode_str << endl;
      if (need_clear) {
        cout << "Note: Data and version metadata cleared across cluster (Strong <-> Eventual transition)." << endl;
      }
      cout << "Synchronized nodes (" << success_vms.size() << "/" << gossipengine.member_list.nodes.size() << "):" << endl;
      for (const auto &vm : success_vms) {
        cout << "  - " << vm << endl;
      }
      if (!failed_vms.empty()) {
        cout << "Unreachable nodes (" << failed_vms.size() << "):" << endl;
        for (const auto &vm : failed_vms) {
          cout << "  - " << vm << " (FAILED/TIMEOUT)" << endl;
        }
      }
    }
  } else {
    cout << "Usage: consistency_mode {strong, eventual-noRR, eventual-RR}" << endl;
  }
}

static bool resolve_vm_target(const string &token, GossipEngine &gossipengine, string &out_ip, int &out_port) {
  // input with vm[1-10]
  string cleaned = token;
  if (cleaned.rfind("VM", 0) == 0 || cleaned.rfind("vm", 0) == 0) {
    cleaned = cleaned.substr(2);
  }
  bool is_num = !cleaned.empty() && all_of(cleaned.begin(), cleaned.end(), ::isdigit);
  if (is_num) {
    int target_id = stoi(cleaned);
    for (const auto &n : gossipengine.member_list.nodes) {
      // second condition is for local testing
      if (n.node_id == target_id || stoi(n.port) == 19080 + target_id) {
        out_ip = n.ip;
        out_port = stoi(n.port) + 500;
        return true;
      }
    }
  }

  // input with ip address with port
  size_t colon = token.find(":");
  if (colon != string::npos) {
    out_ip = token.substr(0, colon);
    int p = stoi(token.substr(colon + 1));
    out_port = (p < 15000) ? (p + 500) : p;
    return true;
  }

  // input with pure ip address
  for (const auto &n : gossipengine.member_list.nodes) {
    if (n.ip == token) {
      out_ip = n.ip;
      out_port = stoi(n.port) + 500;
      return true;
    }
  }
  return false;
}

static void put_to_vm(string vm_name, string key, GossipEngine &gossipengine,
                         KVCoordinator &kvCoordinator, const machine_config &cfg) {
    string target_ip;
    int target_tcp_port = 0;
    if (!resolve_vm_target(vm_name, gossipengine, target_ip, target_tcp_port)) {
        cout << "  - VM [" << vm_name << "]: FAILED (Cannot resolve address)" << endl;
        return;
    }
    
    string payload = "Payload from Client [" + vm_name + "] Salt=" + to_string(rand() % 100000);
    
    // if target is itself, call local coordinator
    int self_tcp_port = stoi(cfg.port) + 500;
    if (target_ip == cfg.ip && target_tcp_port == self_tcp_port) {
        PutResult pr = kvCoordinator.put(key, payload);
        cout << "  - VM [" << vm_name << "]: " << (pr.success ? "OK (Self PUT)" : "FAILED") << endl;
        return;
    }
    
    // if target is other vm, send RPC to that VM
    KVMessage req;
    req.type = MessageType::MULTIPUT_TRIGGER_REQ;
    req.key = key;
    req.value = payload;
    // get response from target VM
    KVMessage resp;
    bool ok = KVCoordinator::call_rpc(target_ip, target_tcp_port, req, resp, 4000);
    if (ok && resp.status == ResponseStatus::OK) {
        cout << "  - VM [" << vm_name << "]: OK (Remote PUT completed)" << endl;
    } else {
        cout << "  - VM [" << vm_name << "]: FAILED / Timeout" << endl;
    }
}

static void handle_multiput(stringstream &ss, GossipEngine &gossipengine, KVCoordinator &kvCoordinator, const machine_config &cfg, Logger &logger) {
  string key;
  if (!(ss >> key)) {
    cout << "Usage: multiput <key> <VM1> <VM2> ..." << endl;
    return;
  }

  vector<string> vms;
  string token;
  while(ss >> token) {
    vms.push_back(token);
  }

  if (vms.empty()) {
    cout << "Please input at least one target VM." << endl;
    return;
  }

  cout << ">>> Launching concurrent PUTs on key '" << key << "' from " << vms.size() << " client VMs..." << endl;
  logger.info("CLI multiput initiate key=" + key + " clients=" + to_string(vms.size()));

  vector<thread> threads;
  for (const string &vm : vms) {
    threads.emplace_back(put_to_vm, vm, key, ref(gossipengine), ref(kvCoordinator), ref(cfg));
  }

  for (auto &t : threads) {
    if (t.joinable()) {
      t.join();
    }
  }

  cout << "Finished all multiput operations.\n" << endl;
  logger.info("CLI multiput finished on key=" + key);
}

int main(int argc, char **argv) {
  std::signal(SIGPIPE, SIG_IGN);

  Options opt;
  string err = parse_args(argc, argv, opt);

  // Machine 1 is the introducer
  machine_config cfg;
  int port;
  try {
    machine_config intro = read_machine_config(1, opt.config_path);
    INTRODUCER_IP = intro.ip;
    INTRODUCER_PORT = intro.port;
    cfg = read_machine_config(opt.machine_id, opt.config_path);
    port = stoi(cfg.port);
  } catch (const exception &e) {
    cerr << "setup failed: " << e.what() << endl;
    return 1;
  }

  Logger logger("logs/machine." + to_string(cfg.id) + ".log");

  GossipEngine gossipengine(cfg.ip, port, cfg.id);
  gossipengine.start();

  string dir = "data/machine_" + to_string(cfg.id);
  Storage storage(dir);
  storage.recover();

  KVServer kvServer(port + 500, storage, &logger);

  kvServer.start();

  KVCoordinator kvCoordinator(gossipengine.member_list, cfg.id);

  kvServer.set_mode_callback([&](const string &new_mode_str, bool need_clear) {
    (void)need_clear;
    if (new_mode_str == "strong") {
      kvCoordinator.set_mode(ConsistencyMode::STRONG);
    }
    else if (new_mode_str == "eventual-noRR") {
      kvCoordinator.set_mode(ConsistencyMode::EVENTUAL_NO_RR);
    }
    else if (new_mode_str == "eventual-RR") {
      kvCoordinator.set_mode(ConsistencyMode::EVENTUAL_RR);
    }
  });

  kvServer.set_mode_multiput([&](const string &k, const string &v) -> bool {
    PutResult res = kvCoordinator.put(k, v);
    return res.success;
  });

  string line;

  while (opt.remote) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }
  while (getline(cin, line)) {
    size_t first = line.find_first_not_of(" \t\r\n");
    if (first == string::npos)
      continue;
    size_t last = line.find_last_not_of(" \t\r\n");
    line = line.substr(first, (last - first + 1));

    stringstream ss(line);
    string command;
    ss >> command;

    if (command == "end" || command == "exit" || command == "quit") {
      break;
    } else if (command == "list_mem") {
      gossipengine.list_mem();
    } else if (command == "list_self") {
      gossipengine.list_self();
    } else if (command == "join") {
      gossipengine.join();
    } else if (command == "leave") {
      gossipengine.leave();
    } else if (command == "display_suspects" || command == "display_suspect") {
      gossipengine.display_suspect();
    } else if (command == "switch") {
      string subcmd;
      if (ss >> subcmd) {
        if (subcmd == "suspect" || subcmd == "nosuspect") {
          gossipengine.switch_mode(subcmd);
        } else {
          cout << "Usage: switch [{suspect, nosuspect}]" << endl;
        }
      }
    } else if (command == "display_protocol") {
      gossipengine.display_protocol();
    } else if (command == "set_drop_rate") {
      int rate = 0;
      if (ss >> rate) {
        gossipengine.set_drop_rate(rate / 100.0f);
      } else {
        cout << "Usage: set_drop_rate <0-100>" << endl;
      }
    } else if (command == "list_mem_ids") {
      gossipengine.list_mem_ids();
    } else if (command == "ls") {
        string key;
        if (ss >> key) {
          uint64_t key_id = SHA1::hash64(key);
          cout << "Key ID: " << key_id << endl;
          auto replicas = gossipengine.member_list.get_replicas(key);
          for (const auto &node : replicas) {
            cout << node.ip << ":" << node.port << " (Ring ID: " << node.ring_id << ")" << endl;
          }
        } else {
          cout << "Usage: ls <key>" << endl;
        }
    } else if (command == "liststore") {
      uint64_t self_ring_id = gossipengine.member_list.this_node.ring_id;
      vector<string> keys = storage.get_all_keys();
      cout << "=== Local Storage (Node Ring ID: " << self_ring_id << ") ===" << endl;
      cout << "Total Keys: " << keys.size() << endl;
      for (const auto &k : keys) {
        uint64_t key_id = SHA1::hash64(k);
        cout << "Key: " << k << " | Key ID: " << key_id << " | Local Ring ID: " << self_ring_id << endl;
      }

      cout << endl;
    } else if (command == "getfromreplica") {
      handle_getfromreplica(ss, gossipengine, kvCoordinator);
    } else if (command == "put") {
      handle_put(ss, kvCoordinator, logger);
    } else if (command == "get") {
      handle_get(ss, kvCoordinator, logger);
    } else if (command == "consistency_mode") {
      handle_consistency_mode(ss, storage, gossipengine, kvCoordinator, cfg, logger);
    } else if (command == "multiput") {
      handle_multiput(ss, gossipengine, kvCoordinator, cfg, logger);
    }
    else {
      cout << "Command Invalid: " << command << endl;
    }
  }

  gossipengine.stop();
  kvServer.stop();

  return 0;
}
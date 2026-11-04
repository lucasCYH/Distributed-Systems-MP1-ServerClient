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

int main(int argc, char **argv) {
  std::signal(SIGPIPE, SIG_IGN);

  Logger logger("logs/main.log");

  Options opt;
  string err = parse_args(argc, argv, opt);

  // Machine 1 is the introducer.
  machine_config cfg;
  int port;
  try {
    machine_config intro = read_machine_config(1, opt.config_path);
    INTRODUCER_IP = intro.ip;
    INTRODUCER_PORT = intro.port;
    cfg = read_machine_config(opt.machine_id, opt.config_path);
    port = stoi(cfg.port);
  } catch (const exception &e) {
    logger.error(string("setup failed: ") + e.what());
    return 1;
  }

  GossipEngine gossipengine(cfg.ip, port, cfg.id);
  gossipengine.start();

  string dir = "data/machine_" + to_string(cfg.id);
  Storage storage(dir);
  storage.recover();

  KVServer kvServer(port + 500, storage);

  kvServer.start();

  KVCoordinator kvCoordinator(gossipengine.member_list, cfg.id);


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
      string vm_addr, key, local_file;
      if (ss >> vm_addr >> key >> local_file) {
        string ip = vm_addr;
        int target_tcp_port = 0;
        size_t colon_pos = vm_addr.find(":");
        if (colon_pos != string::npos) {
          ip = vm_addr.substr(0, colon_pos);
          target_tcp_port = stoi(vm_addr.substr(colon_pos+1));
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
            if (! ofs) {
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
    else if (command == "put") {
      string key, local_file;
      if (ss >> key >> local_file) {
        ifstream ifs(local_file, ios::binary);
        if (!ifs) {
          cout << "Failed to open local file: " << local_file << endl;
        }
        else {
          stringstream buffer;
          buffer << ifs.rdbuf();
          string value = buffer.str();
          ifs.close();

          // check size (related to instruction, the biggest support size is 1MiB(1048576 bytes))
          if (value.size() > 1048576) {
            cout << "Error: File size exceeds limit." << endl;
          }
          else {
            uint64_t key_id = SHA1::hash64(key);
            PutResult res = kvCoordinator.put(key, value);


            if (res.success) {
              cout << "PUT Status: OK" << endl;
              cout << "Key ID: " << key_id << endl;
              cout << "Acknowledged by " << res.written_vms.size() << " nodes:" << endl;

              for (const auto &vm : res.written_vms) {
                cout << "  - " << vm << endl;
              }
            }
            else {
              cout << "PUT Status: FAILED (" << res.error_msg << ")" << endl;
            }
          }
        }
      }
    }
    else if (command == "get") {
      string key, local_file;
      if (ss >> key >> local_file) {
        CoordinageGetResult res = kvCoordinator.get(key);

        if (! res.success) {
          cout << "GET Status: FAILED (" << res.error_msg << ")" << endl;
        }
        else if (res.not_found) {
          cout << "GET Status: NOT_FOUND" << endl;
        }
        else {
          ofstream ofs(local_file, ios::binary);
          if (!ofs) {
            cout << "Failed to open local file to write: " << local_file << endl;
          }
          else {
            ofs.write(res.value.data(), res.value.size());
            ofs.close();

            cout << "GET Status: OK" << endl;
            cout << "Version Tag: <" << res.tag.timestamp << ", " << res.tag.process_id << ">" << endl;
            cout << "Saved " << res.value.size() << " bytes to " << local_file << endl;
          }
        }
      }
    }
    else {
      cout << "Command Invalid: " << command << endl;
    }
  }

  gossipengine.stop();
  kvServer.stop();

  return 0;
}
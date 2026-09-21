#include <node.hpp>
#include <gossip.hpp>
#include <machine.hpp>
#include <string>
#include <iostream>
#include <sstream>
#include <fstream>
#include <cstring>

using namespace std;

extern std::string INTRODUCER_IP;
extern std::string INTRODUCER_PORT;

int main(int argc, char **argv) {
  int machine_id = -1;
  std::string machine_path = "";
  bool remote_flag = false;

  // Parse command-line arguments
  for (int i = 1; i < argc; ++i) {
    if (strcmp(argv[i], "-i") == 0) {
      if (i + 1 >= argc) {
        printf("-i requires a machine id\n");
        return 1;
      }
      machine_id = atoi(argv[++i]);
    } else if (strcmp(argv[i], "--remote") == 0) {
      remote_flag = true;
    } else if (strcmp(argv[i], "-c") == 0 || strcmp(argv[i], "--config") == 0) {
      if (i + 1 >= argc) {
        printf("%s requires a config file path\n", argv[i]);
        return 1;
      }
      machine_path = argv[++i];
    } else {
      printf("Unknown argument: %s\n", argv[i]);
      printf("Usage: %s -i <machine_id> [--remote] [-c <config_file>]\n", argv[0]);
      return 1;
    }
  }

  if (machine_id < 0) {
    printf("Usage: %s -i <machine_id> [--remote] [-c <config_file>]\n", argv[0]);
    return 1;
  }

  if (machine_path.empty()) {
    if (remote_flag) {
      machine_path = "config/machines-remote.txt";
    } else {
      // Check local machines-remote.txt first
      ifstream test_local("machines-remote.txt");
      if (test_local.is_open()) {
        machine_path = "machines-remote.txt";
      } else {
        machine_path = "config/machines-remote.txt";
      }
    }
  }

  // Set introducer IP & port from machine ID 1 in config
  try {
    struct machine_config intro_cfg = read_machine_config(1, machine_path);
    INTRODUCER_IP = intro_cfg.ip;
    INTRODUCER_PORT = intro_cfg.port;
  } catch (...) {
    // Keep default 127.0.0.1:9080 if machine 1 not found
  }

  // Load this machine's config
  struct machine_config cfg = read_machine_config(machine_id, machine_path);
  GossipEngine gossipengine(cfg.ip, stoi(cfg.port), cfg.id);
  
  gossipengine.start();

  string line;
  while (getline(cin, line)) {
    size_t first = line.find_first_not_of(" \t\r\n");
    if (first == string::npos) continue;
    size_t last = line.find_last_not_of(" \t\r\n");
    line = line.substr(first, (last - first + 1));

    stringstream ss(line);
    string command;
    ss >> command;

    if (command == "end" || command == "exit" || command == "quit") {
      break;
    } else if (command == "list_mem") {
      cout << gossipengine.list_mem() << endl;
    } else if (command == "list_self") {
      cout << gossipengine.list_self() << endl;
    } else if (command == "join") {
      gossipengine.join();
    } else if (command == "leave") {
      gossipengine.leave();
    } else if (command == "display_suspects") {
      cout << gossipengine.display_suspect() << endl;
    } else if (command == "switch") {
      string subcmd;
      if (ss >> subcmd) {
        if (subcmd == "suspect" || subcmd == "nosuspect") {
          gossipengine.switch_mode(subcmd);
        } else {
          cout << "Usage: switch [{suspect, nosuspect}]" << endl;
        }
      } else {
        // 只打 switch 依然符合（toggle）
        gossipengine.switch_mode();
      }
    } else if (command == "display_protocol") {
      cout << gossipengine.display_protocol() << endl;
    } else if (command == "set_drop_rate") {
      int rate = 0;
      if (ss >> rate) {
        gossipengine.set_drop_rate(rate);
      } else {
        cout << "Usage: set_drop_rate <0-100>" << endl;
      }
    } else {
      cout << "Command Invalid: " << command << endl;
    }
  }

  gossipengine.stop();
  return 0;
}
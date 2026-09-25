#include "machine.hpp"

#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

using namespace std;

static ifstream open_config_file(const string &path) {
  ifstream file(path);
  if (file.is_open())
    return file;

  // Fallback checks
  if (path != "machines-remote.txt") {
    file.open("machines-remote.txt");
    if (file.is_open())
      return file;
  }
  if (path != "config/machines-remote.txt") {
    file.open("config/machines-remote.txt");
    if (file.is_open())
      return file;
  }
  if (path != "../config/machines-remote.txt") {
    file.open("../config/machines-remote.txt");
    if (file.is_open())
      return file;
  }
  if (path != "../machines-remote.txt") {
    file.open("../machines-remote.txt");
    if (file.is_open())
      return file;
  }
  return file;
}

vector<machine_config> read_all_machine_config(const string &path) {
  ifstream file = open_config_file(path);
  if (!file.is_open())
    throw runtime_error("cannot open machine config: " + path);

  string line, ip, port;
  vector<machine_config> machine_list;
  int id;

  while (getline(file, line)) {
    stringstream ss(line);
    if (!(ss >> id >> ip >> port))
      continue; // skip blank/malformed lines
    machine_config cfg;
    cfg.id = id;
    cfg.ip = ip;
    cfg.port = port;
    machine_list.emplace_back(cfg);
  }
  return machine_list;
}

machine_config read_machine_config(int id, const string &path) {
  vector<machine_config> configs = read_all_machine_config(path);
  for (const machine_config &cfg : configs) {
    if (cfg.id == id)
      return cfg;
  }
  throw runtime_error("no machine with id " + to_string(id) + " in " + path);
}

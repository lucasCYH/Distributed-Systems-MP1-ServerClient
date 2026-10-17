#pragma once
#include <atomic>
#include <chrono>
#include <logger.hpp>
#include <node.hpp>
#include <string>
#include <thread>

class GossipProtocol {

public:
  void set_to(PROTOCOL_MODE mode);
  // Checks if the message contains "MODE".
  // Returns true when the local mode changed.
  bool check_and_update_mode(const std::string &message);
  std::string encode();

  std::atomic<int> version{0};
  std::atomic<PROTOCOL_MODE> mode{PROTOCOL_MODE::GOSSIP};
};

class GossipEngine {
private:
  Logger logger;

public:
  MembershipList member_list;
  std::atomic<bool> is_running{false};
  std::thread recv_thread;
  std::thread heartbeat_thread;

  GossipEngine(std::string ip, int port, int machine_id = 1)
      : logger("logs/machine." + std::to_string(machine_id) + ".log"),
        member_list(ip, std::to_string(port), logger) {
    gossip_proto.set_to(GOSSIP);
    gossip_proto.version = 0;
    logger.info("Initiate logger.");
  }

  void start();
  void leave();
  void join();
  void stop();
  void list_mem();
  void list_self();
  void display_suspect();
  void display_protocol();
  void set_drop_rate(float);
  // The user switch protocal on this machine.
  void switch_mode(const std::string &mode_str);
  bool should_drop_incoming_message(std::string, float drop_rate);
  // When this node receive data from another node with a newer version.
  void on_mode_received(const std::string &message);
  void list_mem_ids();

private:
  int listen_fd{-1};
  void heartbeat();
  void sendMessage(std::string message);
  void recvMessage();
  float drop_rate{0.0f};
  GossipProtocol gossip_proto;
  FailureTimeouts timeouts;
};

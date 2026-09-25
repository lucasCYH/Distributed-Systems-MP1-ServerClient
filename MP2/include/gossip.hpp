#pragma once
#include <atomic>
#include <chrono>
#include <node.hpp>
#include <logger.hpp>
#include <string>
#include <thread>

enum PROTOCOL_MODE
{
  GOSSIP,
  GOSSIP_S
};

constexpr std::chrono::milliseconds TIMEOUT_INTERVAL{10000};
class GossipProtocol
{

public:
  void set_to(PROTOCOL_MODE mode)
  {
    if (mode != this->mode.load())
    {
      this->mode = mode;
      ++version;
    }
  }
  void update(int version, PROTOCOL_MODE mode)
  {
    if (version > this->version.load())
    {
      this->version = version;
      this->mode = mode;
    }
  }
  void check_and_update_mode(std::string &message)
  {
    if (message.rfind("MODE:", 0) == 0)
    {
      std::istringstream iss(message);
      std::string first_line;
      if (std::getline(iss, first_line))
      {
        std::stringstream mss(first_line);
        std::string tag, mode_str, ver_str;
        if (std::getline(mss, tag, ':') && std::getline(mss, mode_str, ':') &&
            std::getline(mss, ver_str, ':'))
        {
          try
          {
            mode = static_cast<PROTOCOL_MODE>(std::stoi(mode_str));
            version = std::stoi(ver_str);
          }
          catch (...)
          {
          }
        }
      }
    }
  }

  std::string encode()
  {
    return "MODE:" + std::to_string(static_cast<int>(mode.load())) + ":" +
           std::to_string(version.load()) + "\n";
  }

  std::atomic<int> version{0};
  std::atomic<PROTOCOL_MODE> mode{PROTOCOL_MODE::GOSSIP};
};

class GossipEngine
{
public:
  MembershipList member_list;
  std::atomic<bool> is_running{false};
  std::thread recv_thread;
  std::thread heartbeat_thread;

  GossipEngine(std::string ip, int port, int machine_id = 1)
      : member_list(ip, std::to_string(port)),
        logger("logs/machine." + std::to_string(machine_id) + ".log")
  {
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
  void switch_mode();
  void switch_mode(const std::string &mode_str);
  void switch_mode(PROTOCOL_MODE mode);
  bool should_drop_incoming_message(std::string, float drop_rate);

private:
  // 建構子：初始化本機 IP、Port、機器 ID（用於 machine.i.log）
  int listen_fd{-1};
  void heartbeat();
  // 向 introducer 報到。single 是單次嘗試，with_retry 會退避重試。
  bool try_join_introducer();
  bool join_introducer_with_retry();
  void sendMessage(std::string message);
  void recvMessage();
  std::atomic<float> drop_rate{0.0f};
  std::chrono::milliseconds live_timeout{TIMEOUT_INTERVAL};
  std::chrono::milliseconds sus_timeout{TIMEOUT_INTERVAL};
  GossipProtocol gossip_proto;
  Logger logger;
};

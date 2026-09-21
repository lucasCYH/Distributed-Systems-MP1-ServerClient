# include <string>
# include <node.hpp>
# include <atomic>
# include <thread>


class GossipEngine {
  public:
  MembershipList member_list;
  std::atomic<bool> is_running{false};
  std::thread recv_thread;
  std::thread heartbeat_thread;
  GossipEngine(std::string ip, int port, int machine_id = 1)
      : member_list(ip, port, 0, machine_id, ProtocolMode::GOSSIP) {
      // timestamp 填 0 會自動抓取當前 epoch 毫秒作為版本號
  }
  
  void start();
  void leave();
  void join();
  void stop();
  std::string list_mem();
  std::string list_self();
  std::string display_suspect();
  std::string display_protocol();
  void set_drop_rate(int k);
  void switch_mode();
  void switch_mode(const std::string& mode_str);
  void switch_mode(ProtocolMode mode);

  private:
  // 建構子：初始化本機 IP、Port、機器 ID（用於 machine.i.log）
  int listen_fd = {-1};
  void heartbeat();
  void sendMessage(std::string message);
  void recvMessage();
};


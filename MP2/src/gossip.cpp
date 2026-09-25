#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <gossip.hpp>
#include <logger.hpp>
#include <mutex>
#include <netdb.h>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#define BACKLOG 20
#define K 3

std::string INTRODUCER_IP = "10.0.0.1";
std::string INTRODUCER_PORT = "9080";

void GossipEngine::list_mem() { member_list.list_mem(); }

void GossipEngine::list_self() { member_list.list_self(); }

void GossipEngine::display_suspect() { member_list.display_suspects(); }

void GossipEngine::display_protocol() {
  std::string out;
  switch (gossip_proto.mode) {
  case PROTOCOL_MODE::GOSSIP:
    out = "GOSSIP";
    break;
  case PROTOCOL_MODE::GOSSIP_S:
    out = "GOSSIP_S";
    break;

  default:
    break;
  }
  std::cout << out << std::endl;
}

void GossipEngine::set_drop_rate(float r) { drop_rate = r; }

void GossipEngine::switch_mode() {
  if (is_running) {
    sendMessage(gossip_proto.encode() + member_list.encode());
  }
}

void GossipEngine::switch_mode(const std::string &mode_str) {
  if (mode_str == "suspect" || mode_str == "GOSSIP_S") {
    this->gossip_proto.set_to(PROTOCOL_MODE::GOSSIP_S);
  } else if (mode_str == "nosuspect" || mode_str == "GOSSIP") {
    this->gossip_proto.set_to(PROTOCOL_MODE::GOSSIP);
  } else {
    throw std::invalid_argument(
        "Variable mode_str invalid for GossipEngine::switch_mode.");
  }
  if (is_running) {
    sendMessage(gossip_proto.encode() + member_list.encode());
  }
}

bool GossipEngine::should_drop_incoming_message(std::string _,
                                                float drop_rate) {
  if (drop_rate <= 0.0)
    return false;
  return false;
  static thread_local std::mt19937 gen{std::random_device{}()};
  std::uniform_real_distribution<double> dist(0.0, 1.0);
  return dist(gen) < drop_rate;
}

void GossipEngine::switch_mode(PROTOCOL_MODE mode) {
  gossip_proto.set_to(mode);
  if (is_running) {
    sendMessage(gossip_proto.encode() + member_list.encode());
  }
}

void GossipEngine::heartbeat() {
  while (is_running) {
    // 最後一道防線：從這裡逃出去的例外沒人接，等於 std::terminate。
    // 寧可掉一輪 heartbeat，也不要整個 node 死掉。
    try {
      member_list.increment_self_heartbeat();
      member_list.check_timeouts(live_timeout, sus_timeout);

      std::string message = gossip_proto.encode() + member_list.encode();
      sendMessage(message);
    } catch (const std::exception &e) {
      logger.error(std::string("heartbeat round failed: ") + e.what());
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
}

void GossipEngine::start() {
  if (is_running)
    return;
  is_running = true;

  recv_thread = std::thread(&GossipEngine::recvMessage, this);
  heartbeat_thread = std::thread(&GossipEngine::heartbeat, this);

  // If this node is not the introducer, notify introducer of join
  Node node = member_list.get_self();
  if (node.ip != INTRODUCER_IP || node.port != INTRODUCER_PORT)
    join_introducer_with_retry();
}

// 單次向 introducer 報到。true = JOIN 已送出且拿回名冊。
// connect 失敗最常見的兩個原因都是暫時性的：整批節點同時啟動時 introducer 的
// listen() 還沒起來（ECONNREFUSED），以及第一個 SYN 被丟掉（Linux 要等 ~1s 才
// 重傳）。所以這裡只回報成敗，重試交給呼叫端。
bool GossipEngine::try_join_introducer() {
  int intro_port = 0;
  if (!wire::parse_port(INTRODUCER_PORT, intro_port)) {
    logger.error("bad introducer port: " + INTRODUCER_PORT);
    return false;
  }

  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0) {
    logger.error(std::string("join: socket() failed: ") + std::strerror(errno));
    return false;
  }

  // 1s 而不是原本的 200ms：要蓋得住一次 SYN 重傳，不然單一丟包就直接判死。
  timeval timeout = timeval{1, 0};
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

  sockaddr_in server_addr{};
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(static_cast<uint16_t>(intro_port));
  inet_pton(AF_INET, INTRODUCER_IP.c_str(), &server_addr.sin_addr);

  const std::string target = INTRODUCER_IP + ":" + INTRODUCER_PORT;
  logger.info("try to connect: " + target);
  if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) != 0) {
    // 原本這裡沒有 else 分支，失敗是完全靜默的，log 只停在 "try to connect:"。
    logger.error("connect " + target + " failed: " + std::strerror(errno));
    close(sock);
    return false;
  }

  std::string message = "TYPE:JOIN\n" + member_list.get_self().encode();
  logger.info("Send message: " + message);
  send(sock, message.c_str(), message.size(), 0);
  shutdown(sock, SHUT_WR);

  char reply_buf[65536];
  std::string reply_data;
  ssize_t n_read;
  while ((n_read = recv(sock, reply_buf, sizeof(reply_buf), 0)) > 0)
    reply_data.append(reply_buf, n_read);
  close(sock);

  if (reply_data.empty()) {
    // 連上了卻沒拿到名冊，等於沒加入叢集，照樣要重試。
    logger.error("no membership reply from " + target);
    return false;
  }

  gossip_proto.check_and_update_mode(reply_data);
  member_list.update(MembershipList::decode(reply_data));
  return true;
}

// 退避重試：200ms 起跳每次加倍，6 次共約 6.2s，足夠蓋過整批節點同時啟動的時間差。
bool GossipEngine::join_introducer_with_retry() {
  constexpr int kAttempts = 6;
  auto backoff = std::chrono::milliseconds(200);
  for (int attempt = 1; attempt <= kAttempts; ++attempt) {
    if (try_join_introducer()) {
      logger.info("joined introducer on attempt " + std::to_string(attempt));
      return true;
    }
    if (attempt < kAttempts) {
      std::this_thread::sleep_for(backoff);
      backoff *= 2;
    }
  }
  logger.error("giving up joining introducer after " +
               std::to_string(kAttempts) + " attempts");
  return false;
}

void GossipEngine::leave() {
  member_list.leave();
  sendMessage(gossip_proto.encode() + member_list.encode());
  GossipEngine::stop();
}

void GossipEngine::join() {
  logger.info("join");
  if (!is_running) {
    member_list.join();
    start();
    return;
  }
  Node node = member_list.get_self();
  if (node.ip != INTRODUCER_IP || node.port != INTRODUCER_PORT)
    join_introducer_with_retry();
}

void GossipEngine::stop() {
  if (!is_running)
    return;
  is_running = false;

  if (listen_fd >= 0) {
    shutdown(listen_fd, SHUT_RDWR);
    close(listen_fd);
    listen_fd = -1;
  }
  if (recv_thread.joinable())
    recv_thread.join();
  if (heartbeat_thread.joinable())
    heartbeat_thread.join();
}

void GossipEngine::sendMessage(std::string message) {
  // this is for testing

  std::vector<Node> member = member_list.get_random_k_members(K);
  // logger.info("Ready to send: " + to_string(member.size()));

  for (size_t i = 0; i < member.size(); i++) {
    int peer_port = 0;
    if (!wire::parse_port(member[i].port, peer_port)) {
      // 名冊裡不該有這種 entry，但真的出現時要丟掉，不是讓 stoi 丟例外把
      // heartbeat thread 炸掉（未捕捉的例外 = std::terminate = 整個 node 死）
      logger.warn("skip peer with bad port: " + member[i].ip + ":" +
                  member[i].port);
      continue;
    }

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0)
      continue;

    timeval timeout = timeval{0, 200000};

    // recv timeout: returns error if not receiving data
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    // send timeout: returns error if cant send the data. ex. Buffer is full.
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    sockaddr_in server_addr{};
    // This address can utilize UDP, TCP to transport data.
    server_addr.sin_family = AF_INET;
    // host to network short
    server_addr.sin_port = htons(static_cast<uint16_t>(peer_port));
    // IP to binary format
    // inet_pton(AF_INET, machine_cfg[machine_id].ip.c_str(),
    // &server_addr.sin_addr);
    inet_pton(AF_INET, member[i].ip.c_str(), &server_addr.sin_addr);

    // connect
    // connect to remote server via the given fd
    // 1. bind to a socket if haven't.
    // 2. TCP handshake
    // success -> open to send/recv, fail -> return -1, errno
    if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) ==
        0) {
      // logger.info("sendMessage: " + message);
      send(sock, message.c_str(), message.size(), 0);
      // For now, the socket can only read data from the remote server
      shutdown(sock, SHUT_WR);

    } else {
      perror((member[i].port + " failed\n").c_str());
    }

    close(sock);
  }
}

void GossipEngine::recvMessage() {
  int target_fd;
  struct addrinfo hints;
  struct addrinfo *res;

  memset(&hints, 0, sizeof(hints));
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;
  int rv = getaddrinfo(NULL, member_list.get_self().port.c_str(), &hints, &res);
  if (rv != 0) {
    printf("getaddrinfo fails: %d\n", rv);
    return;
  }

  listen_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);

  timeval to{2, 0};
  setsockopt(listen_fd, SOL_SOCKET, SO_SNDTIMEO, &to, sizeof(to));

  if (listen_fd == -1)
    printf("Socket creation fails: %d\n", errno);

  int opt = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

  bind(listen_fd, res->ai_addr, res->ai_addrlen);

  freeaddrinfo(res);

  listen(listen_fd, BACKLOG);
  if (fcntl(listen_fd, F_SETFD, FD_CLOEXEC) == -1)
    printf("fcntl FD_CLOEXEC fails: %d\n", errno);

  while (is_running) {
    sockaddr_in client_addr{};
    socklen_t client_len = sizeof(client_addr);
    target_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
    if (target_fd < 0)
      continue;
    char client_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, sizeof(client_ip));
    std::string sender_info = std::string(client_ip) + ":" +
                              std::to_string(ntohs(client_addr.sin_port));

    char buffer[65536];
    std::string result;
    ssize_t bytes_read;

    while ((bytes_read = recv(target_fd, buffer, sizeof(buffer), 0)) > 0) {
      result.append(buffer, bytes_read);
    }

    if (should_drop_incoming_message(sender_info, drop_rate)) {
      close(target_fd);
      continue;
    }

    try {
      if (result.rfind("TYPE:JOIN", 0) == 0) {
        std::vector<Node> new_nodes= MembershipList::decode(result);
        // member_list.update(MembershipList::decode(result));
        
        logger.info("Member List size: " + std::to_string(member_list.get_nodes().size()));
        logger.info("MemberList update:" + std::to_string(new_nodes.size())); 
        for (Node& node: new_nodes) {
          logger.info("MemberList add:" + node.encode());
        }
        member_list.update(new_nodes);

        // 回覆當前完整成員名冊給加入的新節點（附帶當前叢集模式）
        std::string reply = gossip_proto.encode() + member_list.encode();
        logger.info("Ready to send" + reply + " INFO");
        send(target_fd, reply.c_str(), reply.size(), 0);
        close(target_fd);
      } else {
        close(target_fd);
        gossip_proto.check_and_update_mode(result);
        member_list.update(MembershipList::decode(result));
      }
    } catch (const std::exception &e) {
      // 同上：壞掉的封包只該丟掉這一個封包，不該讓 recv thread terminate
      logger.error(std::string("dropping bad packet from ") + sender_info +
                   ": " + e.what());
    }
  }
}
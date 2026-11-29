#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <fcntl.h>
#include <gossip.hpp>
#include <logger.hpp>
#include <mutex>
#include <netdb.h>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>
#include <vector>

#define BACKLOG 20
#define K 3

std::string INTRODUCER_IP = "10.0.0.1";
// GOSSIP: 9080, grep server: 9081
std::string INTRODUCER_PORT = "9080";

void GossipProtocol::set_to(PROTOCOL_MODE mode) {
  if (mode != this->mode.load()) {
    this->mode = mode;
    ++version;
  }
}

bool GossipProtocol::check_and_update_mode(const std::string &message) {
  if (message.rfind("MODE:", 0) != 0)
    return false;
  std::istringstream iss(message);
  std::string first_line;
  if (!std::getline(iss, first_line))
    return false;
  std::stringstream mss(first_line);
  std::string tag, mode_str, ver_str;
  if (!(std::getline(mss, tag, ':') && std::getline(mss, mode_str, ':') &&
        std::getline(mss, ver_str, ':')))
    return false;
  try {
    PROTOCOL_MODE in_mode = static_cast<PROTOCOL_MODE>(std::stoi(mode_str));
    int in_version = std::stoi(ver_str);
    // Only a newer switch wins.
    int local_version = version.load();
    if (in_version < local_version ||
        (in_version == local_version && in_mode <= mode.load()))
      return false;
    PROTOCOL_MODE old_mode = mode.load();
    mode = in_mode;
    version = in_version;
    return old_mode != in_mode;
  } catch (...) {
    return false;
  }
}

std::string GossipProtocol::encode() {
  return "MODE:" + std::to_string(static_cast<int>(mode.load())) + ":" +
         std::to_string(version.load()) + "\n";
}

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

void GossipEngine::switch_mode(const std::string &mode_str) {
  if (mode_str == "suspect") {
    gossip_proto.set_to(PROTOCOL_MODE::GOSSIP_S);
  } else if (mode_str == "nosuspect") {
    gossip_proto.set_to(PROTOCOL_MODE::GOSSIP);
    // No suspicion without GOSSIP_S: clear it instead of letting it turn Dead.
    member_list.close_suspicious();
  } else {
    throw std::invalid_argument(
        "Variable mode_str invalid for GossipEngine::switch_mode.");
  }
  logger.info("SWITCH mode=" + mode_str +
              " version=" + std::to_string(gossip_proto.version.load()));
  if (is_running) {
    sendMessage(gossip_proto.encode() + member_list.encode());
  }
}

void GossipEngine::on_mode_received(const std::string &message) {
  if (!gossip_proto.check_and_update_mode(message))
    return;
  PROTOCOL_MODE mode = gossip_proto.mode.load();
  logger.info(std::string("SWITCH mode=") +
              (mode == PROTOCOL_MODE::GOSSIP_S ? "suspect" : "nosuspect") +
              " version=" + std::to_string(gossip_proto.version.load()) +
              " src=remote");
  if (mode == PROTOCOL_MODE::GOSSIP)
    member_list.close_suspicious();
}

void GossipEngine::list_mem_ids() {
  member_list.list_mem_ids();
}

bool GossipEngine::should_drop_incoming_message(std::string /*sender*/,
                                                float drop_rate) {
  if (drop_rate <= 0.0)
    return false;
  static thread_local std::mt19937 gen{std::random_device{}()};
  std::uniform_real_distribution<double> dist(0.0, 1.0);
  return dist(gen) < drop_rate;
}

void GossipEngine::heartbeat() {
  while (is_running) {
    try {
      member_list.increment_self_heartbeat();
      member_list.check_timeouts(timeouts, gossip_proto.mode);

      std::string message = gossip_proto.encode() + member_list.encode();
      sendMessage(message);
    } catch (const std::exception &e) {
      logger.error(std::string("heartbeat round failed: ") + e.what());
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

void GossipEngine::start() {
  if (is_running)
    return;
  is_running = true;

  recv_thread = std::thread(&GossipEngine::recvMessage, this);
  heartbeat_thread = std::thread(&GossipEngine::heartbeat, this);

  std::this_thread::sleep_for(std::chrono::seconds(1));
  join();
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
  if (node.ip != INTRODUCER_IP || node.port != INTRODUCER_PORT) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0)
      return;

    timeval timeout = timeval{0, 200000};

    // recv timeout: returns error if not receiving data
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    // send timeout: returns error if cant send the data. ex. Buffer is full.
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    int intro_port = stoi(INTRODUCER_PORT);

    sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(static_cast<uint16_t>(intro_port));
    inet_pton(AF_INET, INTRODUCER_IP.c_str(), &server_addr.sin_addr);

    if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) ==
        0) {
      std::string message = "TYPE:JOIN\n" + member_list.get_self().encode();
      logger.info("send join");
      send(sock, message.c_str(), message.size(), 0);
      shutdown(sock, SHUT_WR);

      char reply_buf[4096];
      std::string reply_data;
      ssize_t n_read;
      while ((n_read = recv(sock, reply_buf, sizeof(reply_buf), 0)) > 0) {
        reply_data.append(reply_buf, n_read);
      }
      if (!reply_data.empty()) {
        on_mode_received(reply_data);
        member_list.update(member_list.decode(reply_data),
                           INTRODUCER_IP + ":" + INTRODUCER_PORT);
      }
    } else {
      logger.error(INTRODUCER_PORT + " failed" + strerror(errno));
    }

    close(sock);
  }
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

  for (size_t i = 0; i < member.size(); i++) {
    int peer_port = stoi(member[i].port);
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
      send(sock, message.c_str(), message.size(), 0);
      // For now, the socket can only read data from the remote server
      shutdown(sock, SHUT_WR);

    } else {
      logger.error("SendMessage " + member[i].ip + ":" + member[i].port +
                   " failed: " + strerror(errno));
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

  // No SO_REUSEPORT: a second instance on the same port must fail here instead
  // of silently splitting incoming gossip with the first one.
  if (bind(listen_fd, res->ai_addr, res->ai_addrlen) == -1) {
    logger.error("bind port " + member_list.get_self().port +
                 " failed: " + strerror(errno));
  }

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

    if (should_drop_incoming_message(sender_info, drop_rate) && 
        result.rfind("TYPE:JOIN", 0) != 0 && 
        result.rfind("TYPE:LEAVE", 0) != 0 && 
        result.rfind("TYPE:SWITCH", 0) != 0) {
      logger.info("DROP from=" + sender_info);
      close(target_fd);
      continue;
    }

    try {
      if (result.rfind("TYPE:JOIN", 0) == 0) {
        member_list.update(member_list.decode(result), sender_info);
        std::string reply = gossip_proto.encode() + member_list.encode();
        send(target_fd, reply.c_str(), reply.size(), 0);
        close(target_fd);
      } else {
        close(target_fd);
        on_mode_received(result);
        if (member_list.update(member_list.decode(result), sender_info)) {
          member_list.increment_self_heartbeat();
          sendMessage(gossip_proto.encode() + member_list.encode());
        }
      }
    } catch (const std::exception &e) {
      logger.error(std::string("dropping bad packet from ") + sender_info +
                   ": " + e.what());
    }
  }
}
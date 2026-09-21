# include <chrono>
# include <thread>
# include <mutex>
# include <sys/socket.h>
# include <netdb.h>
# include <fcntl.h>
# include <string>
# include <vector>
# include <unistd.h>
# include <arpa/inet.h>
# include <netinet/in.h>
# include <cstring>
# include <node.hpp>
# include "gossip.hpp"
# include <thread>

#define BACKLOG 20
#define K 3

std::string INTRODUCER_IP = "10.0.0.1";
std::string INTRODUCER_PORT = "9080";

enum PROTOCOL_MODE {GOSSIP, GOSSIP_S};

static void check_and_update_mode(MembershipList& member_list, const std::string& message) {
    if (message.rfind("MODE:", 0) == 0) {
        std::istringstream iss(message);
        std::string first_line;
        if (std::getline(iss, first_line)) {
            std::stringstream mss(first_line);
            std::string tag, mode_str, ver_str;
            if (std::getline(mss, tag, ':') &&
                std::getline(mss, mode_str, ':') &&
                std::getline(mss, ver_str, ':')) {
                try {
                    ProtocolMode remote_mode = static_cast<ProtocolMode>(std::stoi(mode_str));
                    uint64_t remote_ver = std::stoull(ver_str);
                    member_list.update_mode_from_remote(remote_mode, remote_ver);
                } catch (...) {}
            }
        }
    }
}

std::string GossipEngine::list_mem() {
    return member_list.list_mem();
}

std::string GossipEngine::list_self() {
    return member_list.list_self();
}

std::string GossipEngine::display_suspect() {
    return member_list.display_suspects();
}

std::string GossipEngine::display_protocol() {
    return member_list.display_protocol();
}

void GossipEngine::set_drop_rate(int k) {
    member_list.set_drop_rate(k);
}

void GossipEngine::switch_mode() {
    member_list.set_protocol_mode();
    if (is_running) {
        std::string mode_hdr = "MODE:" + std::to_string(static_cast<int>(member_list.get_protocol_mode())) +
                               ":" + std::to_string(member_list.get_mode_version()) + "\n";
        sendMessage(mode_hdr + Node::encode(member_list.get_membership_list()));
    }
}

void GossipEngine::switch_mode(const std::string& mode_str) {
    if (mode_str == "suspect" || mode_str == "GOSSIP_S") {
        member_list.set_protocol_mode(ProtocolMode::GOSSIP_S);
    } else if (mode_str == "nosuspect" || mode_str == "GOSSIP") {
        member_list.set_protocol_mode(ProtocolMode::GOSSIP);
    } else {
        member_list.set_protocol_mode();
    }
    if (is_running) {
        std::string mode_hdr = "MODE:" + std::to_string(static_cast<int>(member_list.get_protocol_mode())) +
                               ":" + std::to_string(member_list.get_mode_version()) + "\n";
        sendMessage(mode_hdr + Node::encode(member_list.get_membership_list()));
    }
}

void GossipEngine::switch_mode(ProtocolMode mode) {
    member_list.set_protocol_mode(mode);
    if (is_running) {
        std::string mode_hdr = "MODE:" + std::to_string(static_cast<int>(member_list.get_protocol_mode())) +
                               ":" + std::to_string(member_list.get_mode_version()) + "\n";
        sendMessage(mode_hdr + Node::encode(member_list.get_membership_list()));
    }
}

void GossipEngine::heartbeat() {
  while (is_running) {
    member_list.increment_self_heartbeat();
    member_list.check_timeouts();
    std::vector<Node> list = member_list.get_membership_list();

    std::string mode_hdr = "MODE:" + std::to_string(static_cast<int>(member_list.get_protocol_mode())) +
                           ":" + std::to_string(member_list.get_mode_version()) + "\n";
    std::string message = mode_hdr + Node::encode(list);
    
    sendMessage(message);
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
}

void GossipEngine::start() {
    if (is_running) return;
    is_running = true;
    
    recv_thread = std::thread(&GossipEngine::recvMessage, this);
    heartbeat_thread = std::thread(&GossipEngine::heartbeat, this);

    // If this node is not the introducer, notify introducer of join
    Node node = member_list.get_self();
    if (node.ip != INTRODUCER_IP || node.port != INTRODUCER_PORT) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock >= 0) {
            timeval timeout = timeval{0, 200000};
            setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
            setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
            sockaddr_in server_addr{};
            server_addr.sin_family = AF_INET;
            server_addr.sin_port = htons(std::stoi(INTRODUCER_PORT));
            inet_pton(AF_INET, INTRODUCER_IP.c_str(), &server_addr.sin_addr);
            if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) == 0) {
                std::string message = "TYPE:JOIN\n" + Node::encode({member_list.get_self()});
                send(sock, message.c_str(), message.size(), 0);
                shutdown(sock, SHUT_WR);

                char reply_buf[65536];
                std::string reply_data;
                ssize_t n_read;
                while ((n_read = recv(sock, reply_buf, sizeof(reply_buf), 0)) > 0) {
                    reply_data.append(reply_buf, n_read);
                }
                if (!reply_data.empty()) {
                    check_and_update_mode(member_list, reply_data);
                    std::vector<Node> current_cluster = Node::decode(reply_data);
                    member_list.update_from_received_list(current_cluster);
                }
            }
            close(sock);
        }
    }
}

void GossipEngine::leave() {
  member_list.mark_self_leave();
  std::string mode_hdr = "MODE:" + std::to_string(static_cast<int>(member_list.get_protocol_mode())) +
                         ":" + std::to_string(member_list.get_mode_version()) + "\n";
  sendMessage(mode_hdr + Node::encode(member_list.get_membership_list()));
  GossipEngine::stop();
}

void GossipEngine::join() {
  if (!is_running) {
    member_list.mark_self_join();
    start();
    return;
  }
  Node node = member_list.get_self();
  if (node.ip != INTRODUCER_IP || node.port != INTRODUCER_PORT) {
    // 透過 TCP 送給 Introducer
    int sock = socket(AF_INET, SOCK_STREAM, 0);
      if (sock < 0)
        return;

      timeval timeout = timeval{0, 200000};

      // recv timeout: returns error if not receiving data
      setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
      // send timeout: returns error if cant send the data. ex. Buffer is full.
      setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

      sockaddr_in server_addr{};
      server_addr.sin_family = AF_INET;
      server_addr.sin_port = htons(std::stoi(INTRODUCER_PORT));
      inet_pton(AF_INET, INTRODUCER_IP.c_str(), &server_addr.sin_addr);

      if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) == 0) {
        std::string message = "TYPE:JOIN\n" + Node::encode({member_list.get_self()});
        send(sock, message.c_str(), message.size(), 0);
        shutdown(sock, SHUT_WR);

        char reply_buf[65536];
        std::string reply_data;
        ssize_t n_read;
        while ((n_read = recv(sock, reply_buf, sizeof(reply_buf), 0)) > 0) {
            reply_data.append(reply_buf, n_read);
        }
        if (!reply_data.empty()) {
            check_and_update_mode(member_list, reply_data);
            std::vector<Node> current_cluster = Node::decode(reply_data);
            member_list.update_from_received_list(current_cluster);
        }
      } else {
        perror((INTRODUCER_PORT + " failed\n").c_str());
      }

      close(sock);
  }
}

void GossipEngine::stop() {
  if (!is_running) return;
  is_running = false;

  if (listen_fd >= 0) {
    shutdown(listen_fd, SHUT_RDWR);
    close(listen_fd);
    listen_fd = -1;
  }
  if (recv_thread.joinable()) recv_thread.join();
  if (heartbeat_thread.joinable()) heartbeat_thread.join();
}

void GossipEngine::sendMessage(std::string message) {
  // this is for testing
  
    std::vector<Node> member = member_list.get_random_k_members(K);

    for (size_t i = 0 ; i < member.size() ; i++) {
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
      server_addr.sin_port = htons(std::stoi(member[i].port));
      // IP to binary format
      // inet_pton(AF_INET, machine_cfg[machine_id].ip.c_str(), &server_addr.sin_addr);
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

  if (bind(listen_fd, res->ai_addr, res->ai_addrlen) == -1) {
    printf("Socket bind fails: %d\n", errno);
  }
  freeaddrinfo(res);

  listen(listen_fd, BACKLOG);
  if (fcntl(listen_fd, F_SETFD, FD_CLOEXEC) == -1)
    printf("fcntl FD_CLOEXEC fails: %d\n", errno);

  while (is_running) {
    sockaddr_in client_addr{};
    socklen_t client_len = sizeof(client_addr);
    target_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
    if (target_fd < 0) continue;
    char client_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, sizeof(client_ip));
    std::string sender_info = std::string(client_ip) + ":" + std::to_string(ntohs(client_addr.sin_port));
    
    char buffer[65536];
    std::string result;
    ssize_t bytes_read;

    while ((bytes_read = recv(target_fd, buffer, sizeof(buffer), 0)) > 0) {
      result.append(buffer, bytes_read);
    }

    if (member_list.should_drop_incoming_message(sender_info)) {
      close(target_fd);
      continue;
    }

    if (result.rfind("TYPE:JOIN", 0) == 0) {
      std::vector<Node> new_nodes = Node::decode(result);
      for (const auto& newcomer : new_nodes) {
        member_list.add_or_update_node(newcomer);
      }
      // 回覆當前完整成員名冊給加入的新節點（附帶當前叢集模式）
      std::string reply = "MODE:" + std::to_string(static_cast<int>(member_list.get_protocol_mode())) +
                          ":" + std::to_string(member_list.get_mode_version()) + "\n" +
                          Node::encode(member_list.get_membership_list());
      send(target_fd, reply.c_str(), reply.size(), 0);
      close(target_fd);
    }
    else {
      close(target_fd);
      check_and_update_mode(member_list, result);
      std::vector<Node> recv_list = Node::decode(result);
      member_list.update_from_received_list(recv_list);
    }
  }
}
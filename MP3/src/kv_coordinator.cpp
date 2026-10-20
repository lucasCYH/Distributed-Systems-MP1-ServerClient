#include <kv_coordinator.hpp>
#include <kv_protocol.hpp>

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>          // fcntl, O_NONBLOCK
#include <poll.h>           // poll, struct pollfd, POLLOUT
#include <errno.h>          // errno, EINPROGRESS
#include <cstring>

#include <chrono>
#include <future>           // std::async, std::future
#include <iostream>
#include <algorithm>

KVCoordinator::KVCoordinator(MembershipList &member_list, int self_id)
    : member_list(member_list), self_id(self_id) {}

int KVCoordinator::get_tcp_port(const std::string &gossip_port) {
    return std::stoi(gossip_port) + 500;
}

uint64_t KVCoordinator::get_current_timestamp() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

void KVCoordinator::set_mode(ConsistencyMode mode) {
    current_mode = mode;
}

ConsistencyMode KVCoordinator::get_mode() {
    return current_mode.load();
}

bool KVCoordinator::call_rpc(const std::string &target_ip, int target_port,
                         const KVMessage &req, KVMessage &response, int timeout_ms) {
    
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;

    // non-blocking setting
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    struct sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(target_port);
    inet_pton(AF_INET, target_ip.c_str(), &addr.sin_addr);
    // connect return value:
    // 0: success
    // -1: in progess
    int res = connect(fd, (struct sockaddr *)&addr, sizeof(addr));

    if (res < 0) {
        if (errno != EINPROGRESS) {
            close(fd);
            return false;
        }

        struct pollfd pfd;
        pfd.fd = fd;
        pfd.events = POLLOUT;
        int poll_res = poll(&pfd, 1, timeout_ms);
        if (poll_res <= 0) { // timeout or connection error
            close(fd);
            return false;
        }

        int so_error = 0;
        socklen_t len = sizeof(so_error);
        getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &len);
        if (so_error != 0) {
            close(fd);
            return false;
        }
    }

    fcntl(fd, F_SETFL, flags);
    struct  timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;

    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    if (! send_message(fd, req)) {
        close(fd);
        return false;
    }

    if (! recv_message(fd, response)) {
        close(fd);
        return false;
    }

    close(fd);
    return true;
}

CoordinageGetResult KVCoordinator::get_from_replica(const std::string &vm_ip, int tcp_port, const std::string &key) {
    CoordinageGetResult res;
    KVMessage req;
    req.type = MessageType::GET_REQ;
    req.key = key;

    KVMessage response;
    if (! call_rpc(vm_ip, tcp_port, req, response)) {
        res.success = false;
        res.error_msg = "Connection failed / Timeout to " + vm_ip + ":" + std::to_string(tcp_port);
        return res;
    }

    if (response.status == ResponseStatus::OK) {
        res.success = true;
        res.not_found = false;
        res.value = response.value;
        res.tag = response.tag;
    }
    else if (response.status == ResponseStatus::NOT_FOUND) {
        res.success = true;
        res.not_found = true;
    }
    else {
        res.success = false;
        res.error_msg = "Replica returned ERROR";
    }

    return res;
}

PutResult KVCoordinator::put(const std::string &key, const std::string &value) {
    (void)key;
    (void)value;
    PutResult res;
    res.error_msg = "Not implemented yet";
    return res;
}

CoordinageGetResult KVCoordinator::get(const std::string &key) {
    (void)key;
    CoordinageGetResult res;
    res.error_msg = "Not implemented yet";
    return res;
}
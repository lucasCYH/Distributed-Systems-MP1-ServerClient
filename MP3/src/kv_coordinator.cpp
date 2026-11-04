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
#include <thread>
#include <mutex>
#include <condition_variable>
#include <memory>

struct PutContext {
    std::mutex mtx;
    std::condition_variable cv;
    int ack_count{0};
    int fail_count{0};
    std::vector<std::string> written_vms;
};

// for Read Repair
struct ReplicaResponse {
    std::string ip;
    int port{0};
    ResponseStatus status{ResponseStatus::NOT_FOUND};
    VersionTag tag;
    std::string value;
};


struct GetContext {
    std::mutex mtx;
    std::condition_variable cv;
    int resp_count{0};
    int fail_count{0};

    bool has_found{false};
    std::string best_value; // follow LWW
    VersionTag best_tag;

    // a collection of success response for read repair
    std::vector<ReplicaResponse> reachable_response;
};

static void send_put_worker(std::shared_ptr<PutContext> ctx, std::string ip, int port, KVMessage req) {
    KVMessage resp;
    bool ok = KVCoordinator::call_rpc(ip, port, req, resp);
    
    std::lock_guard<std::mutex> lock(ctx->mtx);

    if (ok && resp.status == ResponseStatus::OK) {
        ctx->ack_count++;
        ctx->written_vms.push_back(ip + ":" + std::to_string(port));
    }
    else {
        ctx->fail_count++;
    }

    ctx->cv.notify_one();
}

static void send_get_worker(std::shared_ptr<GetContext> ctx, std::string ip, int port, KVMessage req) {
    KVMessage resp;
    bool ok = KVCoordinator::call_rpc(ip, port, req, resp);

    std::lock_guard<std::mutex> lock(ctx->mtx);

    if (ok && (resp.status == ResponseStatus::OK || resp.status == ResponseStatus::NOT_FOUND)) {
        ctx->resp_count++;

        // record for read repair
        ctx->reachable_response.push_back({ip, port, resp.status, resp.tag, resp.value});

        if (resp.status == ResponseStatus::OK) {
            if (!ctx->has_found || resp.tag.isNewer(ctx->best_tag)) {
                ctx->has_found = true;
                ctx->best_tag = resp.tag;
                ctx->best_value = resp.value;
            }
        }
    }
    else {
        ctx->fail_count++;
    }

    ctx->cv.notify_one();
}

static void read_repair_worker(std::shared_ptr<GetContext> ctx, std::string key, int total_nodes, VersionTag returned_tag) {
    std::unique_lock<std::mutex> lock(ctx->mtx);
    ctx->cv.wait(lock, [&]() {
        return ctx->resp_count + ctx->fail_count == total_nodes;
    });

    if (!ctx->has_found) return;

    VersionTag best_tag = ctx->best_tag;
    std::string best_value = ctx->best_value;
    auto responses = ctx->reachable_response;
    lock.unlock();

    std::vector<std::string> repaired_nodes;
    for (const auto &r : responses) {
        if (r.status == ResponseStatus::NOT_FOUND || best_tag.isNewer(r.tag)) {
            KVMessage repair_req;
            repair_req.type = MessageType::PUT_REQ;
            repair_req.key = key;
            repair_req.value = best_value;
            repair_req.tag = best_tag;
            
            KVMessage repair_resp;
            bool ok = KVCoordinator::call_rpc(r.ip, r.port, repair_req, repair_resp);
            if (ok && repair_resp.status == ResponseStatus::OK) {
                repaired_nodes.push_back(r.ip + ":" + std::to_string(r.port));
            }
        }
    }

    std::cout << "\n--- [READ REPAIR BACKGROUND LOG] ---" << std::endl;
    std::cout << "Key: '" << key << "'" << std::endl;
    std::cout << "Returned Version to Client: <" << returned_tag.timestamp << ", " << returned_tag.process_id << ">" << std::endl;
    std::cout << "Reachable Replicas (" << responses.size() << "):" << std::endl;

    for (const auto &r : responses) {
        std::cout << "  - " << r.ip << ":" << r.port << " -> " 
                  << (r.status == ResponseStatus::OK ? "OK, Tag: <" + std::to_string(r.tag.timestamp) + ", " + std::to_string(r.tag.process_id) + ">" : "NOT_FOUND") 
                  << std::endl;
    }

    std::cout << "Repairs Performed (" << repaired_nodes.size() << "):" << std::endl;
    if (repaired_nodes.empty()) {
        std::cout << "  - None (All reachable replicas are already up to date)" << std::endl;
    } else {
        for (const auto &node : repaired_nodes) {
            std::cout << "  - Repaired: " << node << std::endl;
        }
    }
    std::cout << "-------------------------------------\n" << std::endl;
} 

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

CoordinageGetResult KVCoordinator::get(const std::string &key) {
    if (current_mode == ConsistencyMode::STRONG) {
        return get_strong(key);
    }
    else return get_eventual(key);
}

CoordinageGetResult KVCoordinator::get_strong(const std::string &key) {
    auto replicas = member_list.get_replicas(key);
    if (replicas.empty()) {
        CoordinageGetResult res;
        res.success = false;
        res.error_msg = "No replicas found on ring.";
        return res;
    }



    // get newest data from quorum
    const int Q = 3;
    int total_nodes = replicas.size();
    auto get_ctx = std::make_shared<GetContext>();
    KVMessage req;
    req.type = MessageType::GET_REQ;
    req.key = key;

    for (const auto &node : replicas) {
        std::thread(send_get_worker, get_ctx, node.ip, get_tcp_port(node.port), req).detach();
    }

    std::unique_lock<std::mutex> lock1(get_ctx->mtx);
    get_ctx->cv.wait(lock1, [&]() {
        return get_ctx->resp_count >= Q || get_ctx->resp_count + get_ctx->fail_count == total_nodes;
    });

    if (get_ctx->resp_count < Q) {
        CoordinageGetResult res;
        res.success = false;
        res.not_found = false;
        res.error_msg = "GET failed: Quorum Q=" + std::to_string(Q) + " not reached";
        return res;
    }

    if (!get_ctx->has_found) {
        CoordinageGetResult res;
        res.success = true;
        res.not_found = true;
        return res;
    }

    std::string best_value = get_ctx->best_value;
    VersionTag best_tag = get_ctx->best_tag;
    lock1.unlock();

    // write back to quorum
    auto wb_ctx = std::make_shared<PutContext>();
    KVMessage wb_req;
    wb_req.type = MessageType::PUT_REQ;
    wb_req.key = key;
    wb_req.value = best_value;
    wb_req.tag = best_tag;

    for (const auto &node : replicas) {
        std::thread(send_put_worker, wb_ctx, node.ip, get_tcp_port(node.port), wb_req).detach();
    }

    CoordinageGetResult res;
    std::unique_lock<std::mutex> lock2(wb_ctx->mtx);
    wb_ctx->cv.wait(lock2, [&]() {
        return wb_ctx->ack_count >= Q || wb_ctx->ack_count + wb_ctx->fail_count == total_nodes;
    });

    if (wb_ctx->ack_count >= Q) {
        res.success = true;
        res.not_found = false;
        res.value = best_value;
        res.tag = best_tag;
    }
    else {
        res.success = false;
        res.not_found = false;
        res.error_msg = "GET failed: insufficient ACKs";
    }

    return res;
}

CoordinageGetResult KVCoordinator::get_eventual(const std::string &key) {
    auto replicas = member_list.get_replicas(key);
    if (replicas.empty()) {
        CoordinageGetResult res;
        res.success = false;
        res.error_msg = "No replicas found on ring.";
        return res;
    }

    int R = 2;
    auto ctx = std::make_shared<GetContext>();
    int total_nodes = replicas.size();

    // pack get request
    KVMessage req;
    req.type = MessageType::GET_REQ;
    req.key = key;

    // send 5 threads
    for (const auto &node : replicas) {
        std::thread(send_get_worker, ctx, node.ip, get_tcp_port(node.port), req).detach();
    }

    // wait for R responses
    CoordinageGetResult res;
    std::unique_lock<std::mutex> lock(ctx->mtx);
    ctx->cv.wait(lock, [&]() {
        return ctx->resp_count >= R || (ctx->resp_count + ctx->fail_count == total_nodes);
    });

    // return result
    if (ctx->resp_count >= R) {
        res.success = true;

        if (ctx->has_found) {
            res.not_found = false;
            res.tag = ctx->best_tag;
            res.value = ctx->best_value;
        }
        else {
            res.not_found = true;
        }
        
    }
    else {
        res.success = false;
        res.not_found = false;
        res.error_msg = "Read failed: insufficient responses (got " 
                        + std::to_string(ctx->resp_count) + ", needed " + std::to_string(R) + ")";
    }


    if (current_mode == ConsistencyMode::EVENTUAL_RR && res.success && !res.not_found) {
        std::thread(read_repair_worker, ctx, key, total_nodes, res.tag).detach();
    }
    
    return res;
}

PutResult KVCoordinator::put(const std::string &key, const std::string &value) {
    if (current_mode == ConsistencyMode::STRONG) {
        return put_strong(key, value);
    }
    else return put_eventual(key, value);
}

PutResult KVCoordinator::put_strong(const std::string &key, const std::string &value) {
    auto replicas = member_list.get_replicas(key);
    if (replicas.empty()) {
        PutResult res;
        res.success = false;
        res.error_msg = "No replicas found on ring";
        return res;
    }

    const int Q = 3;
    int total_nodes = replicas.size();

    // get newest tag from quorum
    auto tag_ctx = std::make_shared<GetContext>();
    KVMessage tag_req;
    tag_req.type = MessageType::GET_TAG_REQ;
    tag_req.key = key;
    for (const auto &node : replicas) {
        std::thread(send_get_worker, tag_ctx, node.ip, get_tcp_port(node.port), tag_req).detach();
    }

    std::unique_lock<std::mutex> lock(tag_ctx->mtx);
    tag_ctx->cv.wait(lock, [&]() {
        return tag_ctx->resp_count >= Q || (tag_ctx->resp_count + tag_ctx->fail_count == total_nodes);
    });

    if (tag_ctx->resp_count < Q) {
        PutResult res;
        res.success = false;
        res.error_msg = "PUT failed: Quorum Q=" + std::to_string(Q) + " not reached";
        return res;
    }
    lock.unlock();

    
    // generate new tag (ts_max+1), write into quorum
    uint64_t ts_max = tag_ctx->has_found ? tag_ctx->best_tag.timestamp : 0;

    VersionTag new_tag;
    new_tag.timestamp = ts_max + 1;
    new_tag.process_id = self_id;

    auto put_ctx = std::make_shared<PutContext>();
    KVMessage put_req;
    put_req.type = MessageType::PUT_REQ;
    put_req.key = key;
    put_req.value = value;
    put_req.tag = new_tag;

    for (const auto &node : replicas) {
        std::thread(send_put_worker, put_ctx, node.ip, get_tcp_port(node.port), put_req).detach();
    }

    // collect Q success acks
    PutResult res;
    std::unique_lock<std::mutex> lock2(put_ctx->mtx);
    put_ctx->cv.wait(lock2, [&]() {
        return put_ctx->ack_count >= Q || put_ctx->ack_count + put_ctx->fail_count == total_nodes;
    });

    if (put_ctx->ack_count < Q) {
        res.success = false;
        res.error_msg = "Strong PUT Phase 2 failed: insufficient ACKs (got " 
                        + std::to_string(put_ctx->ack_count) + ", needed " + std::to_string(Q) + ")";
    }
    else {
        res.success = true;
        res.written_vms = put_ctx->written_vms;
    }

    return res;
}

PutResult KVCoordinator::put_eventual(const std::string &key, const std::string &value) {
    auto replicas = member_list.get_replicas(key);
    if (replicas.empty()) {
        PutResult res;
        res.success = false;
        res.error_msg = "No replicas found on ring.";
        return res;
    }

    VersionTag tag;
    tag.timestamp = get_current_timestamp();
    tag.process_id = self_id;
    
    int W = 2;
    auto ctx = std::make_shared<PutContext>();
    int total_nodes = replicas.size();

    KVMessage req;
    req.type = MessageType::PUT_REQ;
    req.key = key;
    req.value = value;
    req.tag = tag;

    for (const auto &node : replicas) {
        std::thread(send_put_worker, ctx, node.ip, get_tcp_port(node.port), req).detach();
    }

    PutResult res;
    std::unique_lock<std::mutex> lock(ctx->mtx);
    ctx->cv.wait(lock, [&]() {
        return ctx->ack_count >= W || (ctx->ack_count + ctx->fail_count == total_nodes);
    });

    if (ctx->ack_count >= W) {
        res.success = true;
        res.written_vms = ctx->written_vms;
    }
    else {
        res.success = false;
        res.error_msg = "Write failed: insufficient ACKs (got " 
                        + std::to_string(ctx->ack_count) + ", needed " + std::to_string(W) + ")";
    }

    return res;
}
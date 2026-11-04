#pragma once
#include <string>
#include <vector>
#include <atomic>
#include <storage.hpp>
#include <node.hpp>
#include <kv_protocol.hpp>

enum class ConsistencyMode {
    STRONG,
    EVENTUAL_NO_RR,
    EVENTUAL_RR
};

struct PutResult {
    bool success{false};
    std::string error_msg;
    std::vector<std::string> written_vms;
};

struct CoordinageGetResult {
    bool success{false};
    bool not_found{false};
    std::string error_msg;
    std::string value;
    VersionTag tag;
};

class KVCoordinator {
public:
    KVCoordinator(MembershipList &member_list, int self_id);

    PutResult put(const std::string &key, const std::string &value);
    PutResult put_eventual(const std::string &key, const std::string &value);
    PutResult put_strong(const std::string &key, const std::string &value);
    CoordinageGetResult get(const std::string &key);
    CoordinageGetResult get_strong(const std::string &key);
    CoordinageGetResult get_eventual(const std::string &key);

    CoordinageGetResult get_from_replica(const std::string &vm_ip, int tcp_port, const std::string &key);

    void set_mode(ConsistencyMode mode);
    ConsistencyMode get_mode();
    static bool call_rpc(const std::string &target_ip, int target_port,
                         const KVMessage &req, KVMessage &resp, int timeout_ms = 2000);
    
private:
    MembershipList &member_list;
    int self_id;
    std::atomic<ConsistencyMode> current_mode{ConsistencyMode::EVENTUAL_NO_RR};

    static int get_tcp_port(const std::string &gossip_port);

    static uint64_t get_current_timestamp();
};
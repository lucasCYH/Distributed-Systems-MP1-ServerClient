#pragma once

#include <node.hpp>
#include <gossip.hpp>
#include <connection.hpp>
#include <store.hpp>
#include <mutex>

// MP4 spec requirement: each DKVS entry value must not exceed 1 MiB (1,048,576 bytes).
constexpr size_t MAX_KV_VALUE_BYTES = 1024 * 1024;

struct PutResult {
    Tag tag;
    Status status;
    std::vector<Node> acked;
};

struct GetResult {
    Status status;
    std::string value;
    Tag tag;
};

class KVStore {
public:
    KVStore(MembershipList* memlist, LocalStorage* local = nullptr);
    PutResult Put(const std::string& key, const std::string& value);
    GetResult Get(const std::string &key);
    // initialize: only set the mode (startup). Otherwise also clear local data
    // when switching strong <-> eventual, and save the mode next to the data.
    void SetMode(const Mode& mode, bool initialize=false, int r=2, int w=2);
    MembershipList* membership;
    LocalStorage* storage;
    std::mutex mode_mx;
    int Wcnt;
    int Rcnt;
    Mode mode;
};
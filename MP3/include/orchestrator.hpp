#pragma once
#include <optional>
#include <string>
#include <kvstore.hpp>
#include <store.hpp>
#include <handler.hpp>
#include <machine.hpp>

#define KVPORT 8084

class Orchestrator {
public:
    Orchestrator(int machine_id);
    
    void serve();
    // put the connection on
    //  Connection::Serve(HandleResponse: [class Request | class Response])
    // gossip up
    void cli();

private:
    // Find a live member by VM number ("3"), IP, or hostname. A ":port" suffix
    // is ignored. The returned node's port is KVPORT, so it can go to rpc::Call.
    std::optional<Node> findNode(const std::string& addr);

    GossipEngine* gossip;
    KVStore* kv_store;
    Handler* handler;
    LocalStorage* local_storage;
    machine_config _cfg;
    int _self_id;
    
};
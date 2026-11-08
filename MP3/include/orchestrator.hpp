#pragma once
#include <optional>
#include <string>
#include <kvstore.hpp>
#include <store.hpp>
#include <handler.hpp>
#include <machine.hpp>
#include <logger.hpp>

class Orchestrator {
public:
    Orchestrator(int machine_id);
    
    void serve();
    // put the connection on
    //  Connection::Serve(HandleResponse: [class Request | class Response])
    // gossip up
    void cli();

private:
    // Find a live member by VM number ("3"), IP, or hostname. A ":port" suffix is ignored.
    std::optional<Node> findNode(const std::string& addr);
    // Take the current mode from a live peer.
    void syncMode();

    GossipEngine* gossip;
    KVStore* kv_store;
    Handler* handler;
    LocalStorage* local_storage;
    Logger* logger;
    machine_config _cfg;
    int _self_id;
    
};
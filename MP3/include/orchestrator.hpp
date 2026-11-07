#pragma once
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
    GossipEngine* gossip;
    KVStore* kv_store;
    Handler* handler;
    LocalStorage* local_storage;
    machine_config _cfg;
    int _self_id;
    
};
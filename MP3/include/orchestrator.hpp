#include <kvstore.hpp>

#define KVPORT 8084

class Orchestrator {
public:
    Orchestrator(int machine_id);
    
    void serve();
    // put the connection on
    //  Connection::Serve(HandleResponse: [class Request | class Response])
    // gossip up
    void cli();
    // call resolve_config and pass down the functions
    
    void resolve_config();

private:
    GossipEngine* gossip;
    KVStore* kv_store;
    Handler* handler;
    LocalStorage* local_storage;
    machine_config _cfg;
    int _self_id;
    
};
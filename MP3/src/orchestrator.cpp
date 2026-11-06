#include <kvstore.hpp>
#include <machine.hpp>
#include <handler.hpp>
#include <orchestrator.hpp>

Orchestrator::Orchestrator(int machine_id): _self_id(machine_id)
{
    _cfg = read_machine_config(machine_id, "MP3/config/machines-remote.txt");
    gossip = new GossipEngine(_cfg.ip, stoi(_cfg.port), machine_id);
    local_storage = new LocalStorage(LOCAL_FILE_PATH);
    kv_store = new KVStore();
    handler = new Handler(local_storage, kv_store, _self_id);
}

void Orchestrator::serve()
{
    gossip->start();
    rpc::Serve(KVPORT, [this](const Request& r) {
        return handler->handleRequest(r);
    });
}

void Orchestrator::cli()
{
}

void Orchestrator::resolve_config()
{
}
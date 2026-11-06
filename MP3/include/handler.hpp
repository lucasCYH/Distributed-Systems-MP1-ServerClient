#include <kvstore.hpp>
#include <connection.hpp>
#include <store.hpp>

class Handler
{
public:
    constexpr Handler(LocalStorage *local, KVStore *kv, int id) : kv_store(kv), storage(local), self_id(id) {}
    Response handleRequest(const Request &req);
    LocalStorage *storage;
    KVStore *kv_store;
    int self_id;
};
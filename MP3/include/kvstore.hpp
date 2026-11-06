// kv store

#include <node.hpp>
#include <gossip.hpp>
#include <connection.hpp>

//void HandleResponse(const Request& req);


class KVStore {
public:
    KVStore();
    bool Put(const std::string& key, const std::string& value);
    std::optional<std::string> KVStore::Get(const std::string &key);
    void SetMode(const Mode& mode, int r=2, int w=2);
    MembershipList* membership;
    int Wcnt;
    int Rcnt;
    Mode mode;
};
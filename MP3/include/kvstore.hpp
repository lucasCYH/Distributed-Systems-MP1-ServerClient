// kv store

#include <node.hpp>
#include <gossip.hpp>
#include <connection.hpp>

//void HandleResponse(const Request& req);

struct PutResult {
    Tag tag;
    Status status;
    std::vector<Node> acked;
};

struct GetResult {
    Status status;
    std::string value;
};

class KVStore {
public:
    KVStore();
    PutResult Put(const std::string& key, const std::string& value);
    GetResult KVStore::Get(const std::string &key);
    void SetMode(const Mode& mode, int r=2, int w=2);
    MembershipList* membership;
    int Wcnt;
    int Rcnt;
    Mode mode;
};
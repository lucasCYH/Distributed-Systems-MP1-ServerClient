#include <thread>
#include <utility>
#include <node.hpp>
#include <gossip.hpp>
#include <connection.hpp>
#include <kvstore.hpp>

KVStore::KVStore(MembershipList* memlist, LocalStorage* local)
{
    membership = memlist;
    storage = local;
    SetMode(Mode::STRONG, true);
}

void KVStore::SetMode(const Mode &m, bool initialize, int r, int w)
{
    std::lock_guard<std::mutex> g(mode_mx);   // `kall consistency_mode` sends SET_MODE from every node at once
    if (m == Mode::EVENTUAL_NORR || m == Mode::EVENTUAL_RR)
    {
        Rcnt = r;
        Wcnt = w;
    }
    else if (m == Mode::STRONG)
    {
        Rcnt = 3;
        Wcnt = 3;
    }
    else
    {
        throw std::invalid_argument("Invalid KVStore mode.");
    }
    // Clear before saving
    if (!initialize && storage) {
        if ((m == Mode::STRONG) != (mode == Mode::STRONG))
            storage->Clear();
        storage->SaveMode(m);
    }
    mode = m;
}

GetResult KVStore::Get(const std::string &key)
{
    std::vector<Node> nodes = membership->get_replicas(key);
    for (Node &n : nodes) n = kvNode(n);   // replicas carry the gossip port
    int self_id = membership->get_self().node_id;

    Request req{self_id, self_id, Op::READ, mode, key, Tag{}, ""};
    std::vector<Response> responses = rpc::BroadCast(req, nodes, TIMEOUT, Rcnt);
    if (responses.size() < static_cast<size_t>(Rcnt))
        return {Status::TIMEOUT, "", Tag{}};

    const Response* latest = &responses[0];
    for (const Response& res : responses)
        if (latest->tag < res.tag) latest = &res;

    if (latest->status == Status::NOT_FOUND)   // the key does not exist
        return {Status::NOT_FOUND, "", Tag{}};

    if (mode != Mode::EVENTUAL_NORR) {
        Request wreq{self_id, self_id, Op::WRITE, mode, key, latest->tag, latest->value};
        if (mode == Mode::EVENTUAL_RR) {
            wreq.op = Op::REPAIR;
            rpc::BroadCast(wreq, nodes, TIMEOUT, 0);   // no wait
        } else {                                       // STRONG
            int ok = 0;
            for (const Response& r : rpc::BroadCast(wreq, nodes, TIMEOUT, Wcnt))
                if (r.status == Status::OK) ++ok;
            if (ok < Wcnt)
                return {Status::TIMEOUT, "", Tag{}};
        }
    }
    return {Status::OK, latest->value, latest->tag};
}

PutResult KVStore::Put(const std::string &key, const std::string &value)
{
    // Enforce MP4's 1 MiB max value size limit so per-task logs must be chunked/batched.
    if (value.size() > MAX_KV_VALUE_BYTES)
    {
        return {Tag{}, Status::ERROR, {}};
    }

    std::vector<Node> nodes = membership->get_replicas(key);
    for (Node &n : nodes) n = kvNode(n);   // replicas carry the gossip port
    int self_id = membership->get_self().node_id;
    Tag tag;

    if (mode == Mode::STRONG)
    {
        // Phase 1: calculate the largest ts
        Request req{self_id, self_id, Op::READ, mode, key, Tag{}, ""};
        std::vector<Response> replies = rpc::BroadCast(req, nodes, TIMEOUT, Rcnt);
        if (replies.size() < static_cast<size_t>(Rcnt))
            return {Tag{}, Status::TIMEOUT, {}};

        long long max_ts = 0;
        for (const Response &r : replies)
            max_ts = std::max(max_ts, r.tag.ts);
        tag = {max_ts + 1, self_id};
    }
    else
    {
        // Eventual: local time + node_id
        auto now = std::chrono::system_clock::now().time_since_epoch();
        tag = {std::chrono::duration_cast<std::chrono::microseconds>(now).count(), self_id};
    }

    // Phase 2: Write to all replica, and wait for W responses.
    Request wreq{self_id, self_id, Op::WRITE, mode, key, tag, value};
    std::vector<Response> replies = rpc::BroadCast(wreq, nodes, TIMEOUT, Wcnt);

    // Response only from（replica node_id）
    std::vector<Node> acked;
    for (const Response &r : replies)
    {
        if (r.status != Status::OK)
            continue;
        for (const Node &n : nodes)
            if (n.node_id == r.from)
            {
                acked.push_back(n);
                break;
            }
    }

    Status status = (acked.size() >= static_cast<size_t>(Wcnt)) ? Status::OK : Status::TIMEOUT;
    return PutResult{tag, status, acked};
}

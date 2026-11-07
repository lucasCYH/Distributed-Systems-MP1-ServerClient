#include <thread>
#include <utility>
#include <node.hpp>
#include <gossip.hpp>
#include <connection.hpp>
#include <kvstore.hpp>

KVStore::KVStore()
{
    SetMode(Mode::EVENTUAL_RR);
}

void KVStore::SetMode(const Mode &m, int r, int w)
{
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
    mode = m;
}

GetResult KVStore::Get(const std::string &key)
{
    /*
    Strong     Eventual + WB (synchronize RR)
    Eventual - no   RR
    Eventual - with RR
    */
    std::vector<Node> nodes = membership->get_replicas(key);
    int self_id = membership->get_self().node_id;

    // Phase 1: ask quorum to find the largest tag
    std::optional<Response> latest;
    std::vector<std::pair<Node, Tag>> replies;

    for (Node &n : nodes)
    {
        Request req{self_id, self_id, Op::READ, mode, key, Tag{}, ""};
        std::optional<Response> res = rpc::Call(n, req, TIMEOUT);
        if (!res)
            continue;

        replies.emplace_back(n, res->tag);
        if (!latest || latest->tag < res->tag)
            latest = std::move(res);
    }

    if (replies.size() < static_cast<size_t>(Rcnt) || !latest)
        return GetResult{Status::TIMEOUT, "", Tag {}};

    if (mode == Mode::EVENTUAL_NORR)
        return GetResult{Status::OK, latest->value, latest->tag};

    // Phase 2: write-back
    int ack_cnt = 0;
    for (auto &[n, tag] : replies)
    {
        if (tag == latest->tag)
        {
            ++ack_cnt;
            continue;
        }

        Request wreq{self_id, self_id, Op::WRITE, mode, key,
                     latest->tag, latest->value};
        if (mode == Mode::EVENTUAL_RR)
        {
            std::thread([n = n, wreq]
                        { rpc::Call(n, wreq, TIMEOUT); })
                .detach();
        }
        else
        {
            std::optional<Response> res = rpc::Call(n, wreq, TIMEOUT);
            if (res->status == Status::OK)
                ++ack_cnt;
        }
    }
    if (mode == Mode::STRONG && ack_cnt < Rcnt)
        return GetResult{Status::TIMEOUT, "", Tag{}};

    if (latest->status == Status::NOT_FOUND)
        return GetResult{Status::NOT_FOUND, "", Tag{}};


    return {Status::OK, latest->value, latest->tag};
}

PutResult KVStore::Put(const std::string &key, const std::string &value)
{
    std::vector<Node> nodes = membership->get_replicas(key);
    int self_id = membership->get_self().node_id;
    Tag tag;

    std::vector<Node> acked;
    if (mode == Mode::STRONG)
    {
        // Phase 1: ask replicas for max ts
        long long max_ts = 0;
        int replies = 0;
        for (Node &n : nodes)
        {
            Request req{self_id, self_id, Op::READ, mode, key, Tag{}, ""};
            std::optional<Response> res = rpc::Call(n, req, TIMEOUT);
            if (!res)
                continue;
            max_ts = std::max(max_ts, res->tag.ts);
            if (++replies >= Rcnt)
                break;
        }
        if (replies < Rcnt)
            return {{0, 0}, Status::TIMEOUT, {}};
        tag = {max_ts + 1, self_id};
    }
    else
    {
        // Eventual: local time + node_id
        auto now = std::chrono::system_clock::now().time_since_epoch();
        tag = {std::chrono::duration_cast<std::chrono::microseconds>(now).count(), self_id};
    }

    // Phase 2: write to all replica，cout acks
    int ack_cnt = 0;
    for (Node &n : nodes)
    {
        Request wreq{self_id, self_id, Op::WRITE, mode, key, tag, value};
        std::optional<Response> res = rpc::Call(n, wreq, TIMEOUT);
        if (res && res->status == Status::OK) {
            acked.push_back(n);
            ++ack_cnt;
        }
    }

    Status status = (ack_cnt >= Wcnt) ? Status::OK : Status::TIMEOUT;
    return PutResult{tag, status, acked};
}
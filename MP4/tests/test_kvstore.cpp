// Integration tests for kvstore.cpp: KVStore::Put / Get against 5 real
// replicas (rpc::Serve + Handler + LocalStorage) running on localhost.
//
// Each replica can be:
//   Live      - normal server
//   Dead      - nothing listens on its port (connection refused)
//   SlowWrite - answers READ normally but takes 1.5 s on WRITE (> TIMEOUT)
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include <connection.hpp>
#include <handler.hpp>
#include <kvstore.hpp>
#include <node.hpp>
#include <store.hpp>
#include "test_util.hpp"

namespace {

enum class Kind { Live, Dead, SlowWrite };

constexpr int CLIENT_ID = 99;

struct Cluster {
    explicit Cluster(MembershipList *m) : ml(m), kv(m) {}
    MembershipList *ml;
    KVStore kv;
    std::vector<LocalStorage *> stores; // nullptr for Dead replicas
};

Logger &test_logger() {
    static Logger logger("MP3/bin/tests/tmp/test_kvstore.log");
    return logger;
}

// Objects are leaked on purpose: rpc::Serve never stops, so the servers
// keep using their Handler/LocalStorage until the test binary exits.
Cluster &make_cluster(const std::string &name, Mode mode, std::vector<Kind> kinds) {
    MembershipList *ml = new MembershipList("127.0.0.1", "0", test_logger());
    ml->this_node.node_id = CLIENT_ID;
    Cluster *c = new Cluster(ml);
    c->kv.SetMode(mode);

    std::vector<Node> ring;
    for (size_t i = 0; i < kinds.size(); ++i) {
        int port = tu::next_port();
        int id = static_cast<int>(i) + 1;
        LocalStorage *store = nullptr;
        if (kinds[i] != Kind::Dead) {
            store = new LocalStorage(tu::tmp_dir(name + "_r" + std::to_string(id)));
            Handler *h = new Handler(store, nullptr, id);
            bool slow = kinds[i] == Kind::SlowWrite;
            tu::start_server(port + KV_PORT_OFFSET, [h, slow](const Request &r) {
                if (slow && r.op == Op::WRITE) std::this_thread::sleep_for(tu::ms(1500));
                return h->handleRequest(r);
            });
        }
        c->stores.push_back(store);
        Node n = tu::local_node(port, id);
        n.ring_id = static_cast<uint64_t>(i + 1) * (UINT64_MAX / 8); // already sorted
        ring.push_back(n);
    }
    ml->ring_nodes = ring;
    return *c;
}

std::vector<Kind> all_live() { return std::vector<Kind>(5, Kind::Live); }

std::string value_on(LocalStorage *s, const std::string &k) {
    auto f = s->Find(k);
    return f ? f->second : "<missing>";
}

// Waits up to 2 s for `cond` (used for asynchronous read repair).
template <class F> bool eventually(F cond) {
    for (int i = 0; i < 200; ++i) {
        if (cond()) return true;
        std::this_thread::sleep_for(tu::ms(10));
    }
    return cond();
}

} // namespace

// ---------------- happy path ----------------
// Eventual mode uses R=2, W=2, N=5: read and write quorums need not overlap,
// so a Get right after a Put may legally miss it. Only check that the value
// shows up eventually. (Strong uses R=3, W=3, so its tests read immediately.)

static bool eventually_reads(KVStore &kv, const std::string &key, const std::string &want) {
    return eventually([&] {
        GetResult g = kv.Get(key);
        return g.status == Status::OK && g.value == want;
    });
}

TEST(eventual_rr_put_then_get) {
    Cluster &c = make_cluster("eventual_rr_put_then_get", Mode::EVENTUAL_RR, all_live());
    CHECK_EQ(c.kv.Put("k", "v").status, Status::OK);
    CHECK(eventually_reads(c.kv, "k", "v"));
}

TEST(eventual_norr_put_then_get) {
    Cluster &c = make_cluster("eventual_norr_put_then_get", Mode::EVENTUAL_NORR, all_live());
    CHECK_EQ(c.kv.Put("k", "v").status, Status::OK);
    CHECK(eventually_reads(c.kv, "k", "v"));
}

TEST(strong_put_then_get) {
    Cluster &c = make_cluster("strong_put_then_get", Mode::STRONG, all_live());
    CHECK_EQ(c.kv.Put("k", "v").status, Status::OK);
    GetResult g = c.kv.Get("k");
    CHECK_EQ(g.status, Status::OK);
    CHECK_EQ(g.value, std::string("v"));
}

TEST(put_reaches_all_five_replicas) {
    Cluster &c = make_cluster("put_reaches_all_five_replicas", Mode::STRONG, all_live());
    PutResult p = c.kv.Put("k", "v");
    CHECK_EQ(p.status, Status::OK);
    // Put returns after W=3 acks; the other replicas finish in the background.
    CHECK(p.acked.size() >= size_t(3));
    bool all = eventually([&] {
        for (LocalStorage *s : c.stores) {
            auto f = s->Find("k");
            if (!f || f->second != "v" || !(f->first == p.tag)) return false;
        }
        return true;
    });
    CHECK(all);
}

TEST(strong_put_bumps_tag_and_get_returns_latest) {
    Cluster &c = make_cluster("strong_put_bumps_tag", Mode::STRONG, all_live());
    PutResult p1 = c.kv.Put("k", "first");
    PutResult p2 = c.kv.Put("k", "second");
    CHECK_EQ(p1.status, Status::OK);
    CHECK_EQ(p2.status, Status::OK);
    CHECK_EQ(p1.tag.node_id, CLIENT_ID);
    CHECK_EQ(p2.tag.ts, p1.tag.ts + 1);
    CHECK_EQ(c.kv.Get("k").value, std::string("second"));
}

// ---------------- missing keys ----------------

TEST(get_missing_key_eventual_rr) {
    Cluster &c = make_cluster("get_missing_key_eventual_rr", Mode::EVENTUAL_RR, all_live());
    CHECK_EQ(c.kv.Get("ghost").status, Status::NOT_FOUND);
}

TEST(get_missing_key_eventual_norr) {
    Cluster &c = make_cluster("get_missing_key_eventual_norr", Mode::EVENTUAL_NORR, all_live());
    CHECK_EQ(c.kv.Get("ghost").status, Status::NOT_FOUND);
}

TEST(get_missing_key_strong) {
    Cluster &c = make_cluster("get_missing_key_strong", Mode::STRONG, all_live());
    CHECK_EQ(c.kv.Get("ghost").status, Status::NOT_FOUND);
}

// ---------------- read repair ----------------
// Replicas 1-4 hold the new value, replica 5 an older one.
// Get only waits for the first R replies (Strong R=3, Eventual R=2), so at
// most R-1 replicas may be stale for every read quorum to see the new value.
constexpr size_t kFresh = 4;

static void seed_stale(Cluster &c) {
    for (size_t i = 0; i < c.stores.size(); ++i) {
        if (i < kFresh) c.stores[i]->Write("k", "new", Tag{10, 1});
        else            c.stores[i]->Write("k", "old", Tag{5, 1});
    }
}

TEST(strong_get_repairs_stale_replicas) {
    Cluster &c = make_cluster("strong_get_repairs", Mode::STRONG, all_live());
    seed_stale(c);
    GetResult g = c.kv.Get("k");
    CHECK_EQ(g.status, Status::OK);
    CHECK_EQ(g.value, std::string("new"));
    // Write-back waits for W=3 acks; the rest may land just after Get returns.
    bool repaired = eventually([&] {
        for (LocalStorage *s : c.stores)
            if (value_on(s, "k") != "new") return false;
        return true;
    });
    CHECK(repaired);
}

TEST(eventual_rr_get_repairs_stale_replicas_in_background) {
    Cluster &c = make_cluster("eventual_rr_get_repairs", Mode::EVENTUAL_RR, all_live());
    seed_stale(c);
    CHECK_EQ(c.kv.Get("k").value, std::string("new"));
    bool repaired = eventually([&] {
        for (LocalStorage *s : c.stores)
            if (value_on(s, "k") != "new") return false;
        return true;
    });
    CHECK(repaired);
}

TEST(eventual_norr_get_does_not_repair) {
    Cluster &c = make_cluster("eventual_norr_no_repair", Mode::EVENTUAL_NORR, all_live());
    seed_stale(c);
    CHECK_EQ(c.kv.Get("k").value, std::string("new"));
    std::this_thread::sleep_for(tu::ms(300));
    for (size_t i = kFresh; i < c.stores.size(); ++i)
        CHECK_EQ(value_on(c.stores[i], "k"), std::string("old"));
}

// getfromreplica: GET_LOCAL returns that one replica's copy, even if stale.
TEST(get_local_returns_that_replicas_copy) {
    Cluster &c = make_cluster("get_local", Mode::EVENTUAL_RR, all_live());
    seed_stale(c);
    auto call = [&](size_t i, const std::string &key) {
        Request req{0, CLIENT_ID, Op::GET_LOCAL, Mode::EVENTUAL_RR, key, Tag{}, ""};
        return rpc::Call(kvNode(c.ml->ring_nodes[i]), req, TIMEOUT);
    };

    auto fresh = call(0, "k");
    CHECK(fresh.has_value());
    if (fresh) {
        CHECK_EQ(fresh->status, Status::OK);
        CHECK_EQ(fresh->value, std::string("new"));
        CHECK_EQ(fresh->tag, (Tag{10, 1}));
    }

    auto stale = call(kFresh, "k");
    CHECK(stale.has_value());
    if (stale) {
        CHECK_EQ(stale->status, Status::OK);
        CHECK_EQ(stale->value, std::string("old"));
        CHECK_EQ(stale->tag, (Tag{5, 1}));
    }
    std::this_thread::sleep_for(tu::ms(200));
    CHECK_EQ(value_on(c.stores[kFresh], "k"), std::string("old"));   // no repair

    auto missing = call(0, "nope");
    CHECK(missing.has_value());
    if (missing) CHECK_EQ(missing->status, Status::NOT_FOUND);
}

// ---------------- failures ----------------

TEST(strong_works_with_one_replica_down) {
    Cluster &c = make_cluster("strong_one_down", Mode::STRONG,
                              {Kind::Live, Kind::Dead, Kind::Live, Kind::Live, Kind::Live});
    PutResult p = c.kv.Put("k", "v");
    CHECK_EQ(p.status, Status::OK);
    CHECK(p.acked.size() >= size_t(3)); // W=3; Put does not wait for the rest
    GetResult g = c.kv.Get("k");
    CHECK_EQ(g.status, Status::OK);
    CHECK_EQ(g.value, std::string("v"));
}

TEST(strong_fails_without_quorum) {
    Cluster &c = make_cluster("strong_no_quorum", Mode::STRONG,
                              {Kind::Live, Kind::Dead, Kind::Dead, Kind::Live, Kind::Dead});
    CHECK_EQ(c.kv.Put("k", "v").status, Status::TIMEOUT);
    CHECK_EQ(c.kv.Get("k").status, Status::TIMEOUT);
}

TEST(eventual_rr_works_with_two_replicas_down) {
    Cluster &c = make_cluster("eventual_two_down", Mode::EVENTUAL_RR,
                              {Kind::Dead, Kind::Live, Kind::Live, Kind::Dead, Kind::Live});
    CHECK_EQ(c.kv.Put("k", "v").status, Status::OK);
    CHECK(eventually_reads(c.kv, "k", "v"));
}

// Replica 5 answers READ (with no value) but its WRITE times out, so the
// strong-mode write-back to it fails. 4 up-to-date replicas >= R=3, so the
// Get should still succeed.
TEST(strong_get_survives_write_back_timeout) {
    Cluster &c = make_cluster("strong_write_back_timeout", Mode::STRONG,
                              {Kind::Live, Kind::Live, Kind::Live, Kind::Live, Kind::SlowWrite});
    for (size_t i = 0; i < 4; ++i) c.stores[i]->Write("k", "new", Tag{5, 1});
    GetResult g = c.kv.Get("k");
    CHECK_EQ(g.status, Status::OK);
    CHECK_EQ(g.value, std::string("new"));
}

int main(int argc, char **argv) {
    tu::require_repo_root();
    return tu::run_all("test_kvstore", argc, argv);
}

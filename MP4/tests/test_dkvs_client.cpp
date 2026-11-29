// Unit tests for DKVSClient and the 1 MiB max value size limit.
// Spins up 3 localhost replicas + 1 local proxy Handler on localhost,
// then verifies Put, Get, missing key, 1 MiB allowed, and >1 MiB rejected.

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <connection.hpp>
#include <dkvs_client.hpp>
#include <handler.hpp>
#include <kvstore.hpp>
#include <node.hpp>
#include <store.hpp>
#include "test_util.hpp"

namespace {

Logger &test_logger() {
    static Logger logger("MP4/bin/tests/tmp/test_dkvs_client.log");
    return logger;
}

// Start a 3-replica cluster in EVENTUAL_NORR mode (R=2, W=2) and 1 proxy server
// listening on proxy_kv_port that handles CLIENT_PUT and CLIENT_GET.
int start_dkvs_with_proxy(const std::string &name) {
    MembershipList *ml = new MembershipList("127.0.0.1", "0", test_logger());
    ml->this_node.node_id = 1;

    KVStore *kv = new KVStore(ml);
    kv->SetMode(Mode::EVENTUAL_NORR, false, 2, 2);

    std::vector<Node> ring;
    for (int i = 0; i < 3; ++i) {
        int port = tu::next_port();
        int id = i + 1;
        LocalStorage *store = new LocalStorage(tu::tmp_dir(name + "_r" + std::to_string(id)));
        Handler *h = new Handler(store, nullptr, &test_logger(), id);
        tu::start_server(port + KV_PORT_OFFSET, [h](const Request &r) {
            return h->handleRequest(r);
        });

        Node n = tu::local_node(port, id);
        n.ring_id = static_cast<uint64_t>(id) * (UINT64_MAX / 4);
        ring.push_back(n);
    }
    ml->ring_nodes = ring;

    // Start the proxy KV server that accepts CLIENT_PUT / CLIENT_GET from DKVSClient.
    int proxy_port = tu::next_port() + KV_PORT_OFFSET;
    Handler *proxy_handler = new Handler(nullptr, kv, &test_logger(), 1);
    tu::start_server(proxy_port, [proxy_handler](const Request &r) {
        return proxy_handler->handleRequest(r);
    });
    return proxy_port;
}

} // namespace

TEST(put_and_get_roundtrip) {
    int proxy_port = start_dkvs_with_proxy("roundtrip");
    DKVSClient client("127.0.0.1", proxy_port);

    // Write a key-value pair and verify Put returns true.
    bool ok = client.Put("stage1_t0_batch_0", "hello\tworld\n");
    CHECK(ok);

    // Read the same key back and verify the value matches.
    std::optional<std::string> got = client.Get("stage1_t0_batch_0");
    CHECK(got.has_value());
    if (got.has_value()) {
        CHECK_EQ(*got, std::string("hello\tworld\n"));
    }
}

TEST(get_missing_key_returns_nullopt) {
    int proxy_port = start_dkvs_with_proxy("missing");
    DKVSClient client("127.0.0.1", proxy_port);

    // Reading a key that was never written should return std::nullopt.
    std::optional<std::string> got = client.Get("does_not_exist");
    CHECK(!got.has_value());
}

TEST(max_value_size_1mib_limit) {
    int proxy_port = start_dkvs_with_proxy("limit");
    DKVSClient client("127.0.0.1", proxy_port);

    // Exactly 1 MiB (MAX_KV_VALUE_BYTES) must succeed.
    std::string exact_1mib(MAX_KV_VALUE_BYTES, 'a');
    CHECK(client.Put("k_1mib", exact_1mib));

    // Verify we can also read back the 1 MiB value intact.
    std::optional<std::string> got = client.Get("k_1mib");
    CHECK(got.has_value());
    if (got.has_value()) {
        CHECK_EQ(got->size(), MAX_KV_VALUE_BYTES);
    }

    // 1 MiB + 1 byte must be rejected by KVStore::Put.
    std::string over_1mib(MAX_KV_VALUE_BYTES + 1, 'b');
    CHECK(!client.Put("k_over", over_1mib));
}

int main(int argc, char **argv) {
    return tu::run_all("dkvs_client", argc, argv);
}

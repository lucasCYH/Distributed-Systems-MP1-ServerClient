#include <iostream>
#include <cassert>
#include <chrono>
#include <thread>
#include <vector>
#include <filesystem>
#include <memory>

#include <storage.hpp>
#include <kv_server.hpp>
#include <kv_coordinator.hpp>
#include <node.hpp>
#include <logger.hpp>

namespace fs = std::filesystem;

#define GREEN "\033[32m"
#define RED "\033[31m"
#define BLUE "\033[34m"
#define RESET "\033[0m"

static void log_test(const std::string &name) {
    std::cout << BLUE << "\n[RUNNING] " << RESET << name << std::endl;
}

static void log_pass(const std::string &name) {
    std::cout << GREEN << "[PASSED]  " << RESET << name << std::endl;
}

int main() {
    std::cout << "==================================================" << std::endl;
    std::cout << "   CS425 MP3 Strong Consistency (ABD) Test        " << std::endl;
    std::cout << "   (Two-Phase PUT & GET, Write-Back, Q=3 Quorum)  " << std::endl;
    std::cout << "==================================================" << std::endl;

    const int NUM_SERVERS = 5;
    std::vector<std::string> test_dirs;
    std::vector<std::unique_ptr<Storage>> storages;
    std::vector<std::unique_ptr<KVServer>> servers;

    // 1. Create 5 local Storage and KVServer instances for testing
    for (int i = 0; i < NUM_SERVERS; ++i) {
        std::string dir = "data/test_strong_node_" + std::to_string(i + 1);
        test_dirs.push_back(dir);
        if (fs::exists(dir)) fs::remove_all(dir);
        fs::create_directories(dir);

        storages.push_back(std::make_unique<Storage>(dir));
        int tcp_port = 18701 + i;
        servers.push_back(std::make_unique<KVServer>(tcp_port, *storages[i]));
        servers[i]->start();
    }

    std::cout << "-> Started 5 KVServers on ports 18701 ~ 18705." << std::endl;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 2. Construct 5-node hash ring (MembershipList)
    Logger logger("logs/test_strong.log");
    MembershipList ml("127.0.0.1", "18201", logger);
    ml.ring_nodes.clear();
    ml.nodes.clear();

    for (int i = 0; i < NUM_SERVERS; ++i) {
        Node n;
        n.ip = "127.0.0.1";
        n.port = std::to_string(18201 + i); // get_tcp_port adds 500 -> 18701 ~ 18705
        n.node_id = i + 1;
        n.ring_id = (i + 1) * 1000ULL;
        n.state = MachineState::Alive;

        ml.nodes.push_back(n);
        ml.ring_nodes.push_back(n);
    }

    KVCoordinator coordinator(ml, 1);
    coordinator.set_mode(ConsistencyMode::STRONG);

    // -------------------------------------------------------------
    // Test 1: Basic two-phase PUT and GET (logical clock ts strictly monotonically increases)
    // -------------------------------------------------------------
    {
        log_test("Test 1: Two-Phase ABD PUT & GET (Logical Timestamp Increments)");
        
        // First write: initial ts_max is 0, generating tag timestamp = 1
        PutResult put1 = coordinator.put("alpha", "val_1");
        assert(put1.success);
        assert(put1.written_vms.size() >= 3);
        std::cout << "  PUT 1 succeeded with " << put1.written_vms.size() << " ACKs." << std::endl;

        // Read: verify retrieved value is val_1 and tag is <1, 1>
        CoordinageGetResult get1 = coordinator.get("alpha");
        assert(get1.success);
        assert(!get1.not_found);
        assert(get1.value == "val_1");
        assert(get1.tag.timestamp == 1ULL);
        std::cout << "  GET 1 succeeded: '" << get1.value 
                  << "' (Tag: <" << get1.tag.timestamp << ", " << get1.tag.process_id << ">)" << std::endl;

        // Second write: Phase 1 reads ts_max = 1, generating tag timestamp = 2
        PutResult put2 = coordinator.put("alpha", "val_2");
        assert(put2.success);

        // Read: verify retrieved latest value is val_2 with tag timestamp = 2
        CoordinageGetResult get2 = coordinator.get("alpha");
        assert(get2.success);
        assert(get2.value == "val_2");
        assert(get2.tag.timestamp == 2ULL);
        std::cout << "  GET 2 verified monotonic logical clock: Tag = <" 
                  << get2.tag.timestamp << ", " << get2.tag.process_id << ">" << std::endl;

        log_pass("Test 1: Two-Phase ABD PUT & GET passed with correct logical clock!");
    }

    // -------------------------------------------------------------
    // Test 2: GET non-existent key
    // -------------------------------------------------------------
    {
        log_test("Test 2: GET non-existent key returns NOT_FOUND without write-back");
        CoordinageGetResult res = coordinator.get("ghost_key");
        assert(res.success);
        assert(res.not_found);
        log_pass("Test 2: Non-existent key correctly returned NOT_FOUND!");
    }

    // -------------------------------------------------------------
    // Test 3: Write-Back verification (Phase 2 forcefully writes latest value back to Quorum)
    // -------------------------------------------------------------
    {
        log_test("Test 3: Synchronous Write-Back during GET ensures durability on Quorum");
        
        // Artificially create state: Nodes 1, 2 hold latest version (tag=10), Nodes 3, 4, 5 are NOT_FOUND
        VersionTag tag10{10ULL, 1};
        storages[0]->put("sync_key", "sync_val_10", tag10);
        storages[1]->put("sync_key", "sync_val_10", tag10);

        // Initiate Strong GET: read latest value and execute Write-Back
        CoordinageGetResult get_res = coordinator.get("sync_key");
        assert(get_res.success);
        assert(get_res.value == "sync_val_10");

        // Verify synchronous Write-Back took effect: check that at least 3 nodes hold this data
        int found_count = 0;
        for (int i = 0; i < NUM_SERVERS; ++i) {
            auto s_res = storages[i]->get("sync_key");
            if (s_res.status == GetStatus::FOUND && s_res.value == "sync_val_10") {
                found_count++;
            }
        }
        std::cout << "  Nodes holding 'sync_val_10' after Write-Back: " << found_count << "/5" << std::endl;
        assert(found_count >= 3);
        log_pass("Test 3: Synchronous Write-Back successfully propagated to Quorum!");
    }

    // -------------------------------------------------------------
    // Test 4: Fault tolerance test (simulate 2 crashed nodes, 3 alive still satisfies Q=3)
    // -------------------------------------------------------------
    {
        log_test("Test 4: Fault tolerance with 2 nodes dead (3/5 alive >= Q=3)");
        std::cout << "  Stopping server 4 (18704) and server 5 (18705)..." << std::endl;
        servers[3]->stop();
        servers[4]->stop();

        PutResult put_res = coordinator.put("beta", "survive_val");
        assert(put_res.success);
        assert(put_res.written_vms.size() == 3);

        CoordinageGetResult get_res = coordinator.get("beta");
        assert(get_res.success);
        assert(get_res.value == "survive_val");
        log_pass("Test 4: Strong PUT & GET fully survived with 2 crashed nodes!");
    }

    // -------------------------------------------------------------
    // Test 5: Quorum collapse test (stop 1 more node, only 2 alive < Q=3)
    // -------------------------------------------------------------
    {
        log_test("Test 5: Insufficient Quorum (only 2/5 alive < Q=3)");
        std::cout << "  Stopping server 3 (18703)..." << std::endl;
        servers[2]->stop();

        // Attempt write: must fail
        PutResult put_res = coordinator.put("gamma", "fail_val");
        assert(!put_res.success);
        std::cout << "  PUT correctly rejected: " << put_res.error_msg << std::endl;

        // Attempt read: must fail, and must never report false NOT_FOUND
        CoordinageGetResult get_res = coordinator.get("beta");
        assert(!get_res.success);
        assert(!get_res.not_found);
        std::cout << "  GET correctly rejected: " << get_res.error_msg << std::endl;
        log_pass("Test 5: Quorum exhaustion safely handled without hanging or false NOT_FOUND!");
    }

    // Clean up resources
    std::cout << "\nCleaning up test cluster..." << std::endl;
    servers[0]->stop();
    servers[1]->stop();
    for (const auto &dir : test_dirs) {
        if (fs::exists(dir)) fs::remove_all(dir);
    }

    std::cout << "\n==================================================" << std::endl;
    std::cout << GREEN << "   ALL STRONG (ABD) INTEGRATION TESTS PASSED! 🎉 " << RESET << std::endl;
    std::cout << "==================================================" << std::endl;

    return 0;
}

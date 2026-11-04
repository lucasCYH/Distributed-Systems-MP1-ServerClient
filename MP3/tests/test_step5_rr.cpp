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
    std::cout << "   CS425 MP3 Read Repair (Step 5) Integration Test" << std::endl;
    std::cout << "   (Eventual-RR Background Repair & Inconsistency) " << std::endl;
    std::cout << "==================================================" << std::endl;

    const int NUM_SERVERS = 5;
    std::vector<std::string> test_dirs;
    std::vector<std::unique_ptr<Storage>> storages;
    std::vector<std::unique_ptr<KVServer>> servers;

    // 1. Create 5 local Storage and KVServer instances for testing
    for (int i = 0; i < NUM_SERVERS; ++i) {
        std::string dir = "data/test_rr_node_" + std::to_string(i + 1);
        test_dirs.push_back(dir);
        if (fs::exists(dir)) fs::remove_all(dir);
        fs::create_directories(dir);

        storages.push_back(std::make_unique<Storage>(dir));
        int tcp_port = 18601 + i;
        servers.push_back(std::make_unique<KVServer>(tcp_port, *storages[i]));
        servers[i]->start();
    }

    std::cout << "-> Started 5 KVServers on ports 18601 ~ 18605." << std::endl;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 2. Construct 5-node hash ring (MembershipList)
    Logger logger("logs/test_rr.log");
    MembershipList ml("127.0.0.1", "18101", logger);
    ml.ring_nodes.clear();
    ml.nodes.clear();

    for (int i = 0; i < NUM_SERVERS; ++i) {
        Node n;
        n.ip = "127.0.0.1";
        n.port = std::to_string(18101 + i); // get_tcp_port adds 500 -> 18601 ~ 18605
        n.node_id = i + 1;
        n.ring_id = (i + 1) * 1000ULL;
        n.state = MachineState::Alive;

        ml.nodes.push_back(n);
        ml.ring_nodes.push_back(n);
    }

    KVCoordinator coordinator(ml, 1);

    // -------------------------------------------------------------
    // Test 1: Artificially create inconsistency (1, 2 get latest version, 3 gets stale, 4, 5 have none)
    // -------------------------------------------------------------
    {
        log_test("Test 1: Inconsistency Setup (Node 1,2: latest v100, Node 3: stale v50, Node 4,5: NOT_FOUND)");

        VersionTag tag_latest{100ULL, 1};
        VersionTag tag_stale{50ULL, 1};

        // Node 1 & 2: Write latest version "gold_v100"
        storages[0]->put("treasure", "gold_v100", tag_latest);
        storages[1]->put("treasure", "gold_v100", tag_latest);

        // Node 3: Write expired stale version "copper_v50"
        storages[2]->put("treasure", "copper_v50", tag_stale);

        // Node 4 & 5: Do not write (keep NOT_FOUND)

        // Verify initial inconsistent state
        assert(storages[0]->get("treasure").value == "gold_v100");
        assert(storages[1]->get("treasure").value == "gold_v100");
        assert(storages[2]->get("treasure").value == "copper_v50");
        assert(storages[3]->get("treasure").status == GetStatus::NOT_FOUND);
        assert(storages[4]->get("treasure").status == GetStatus::NOT_FOUND);

        log_pass("Test 1: Simulated inconsistent replicas successfully!");
    }

    // -------------------------------------------------------------
    // Test 2: Trigger GET under Eventual-RR mode, verify Client return and background auto-repair
    // -------------------------------------------------------------
    {
        log_test("Test 2: Trigger GET under EVENTUAL_RR -> Verify background Read Repair");
        coordinator.set_mode(ConsistencyMode::EVENTUAL_RR);

        CoordinageGetResult get_res = coordinator.get("treasure");
        assert(get_res.success);
        assert(!get_res.not_found);
        std::cout << "  Client received immediate result: '" << get_res.value 
                  << "' (Tag: <" << get_res.tag.timestamp << ", " << get_res.tag.process_id << ">)" << std::endl;

        // Wait for background Read Repair to complete (250ms)
        std::this_thread::sleep_for(std::chrono::milliseconds(250));

        // Verify that stale Node 3 and missing Nodes 4, 5 are all repaired to the latest version
        std::cout << "  Verifying replica states across all 5 nodes after Read Repair..." << std::endl;
        for (int i = 0; i < NUM_SERVERS; ++i) {
            auto res = storages[i]->get("treasure");
            std::cout << "    Node " << (i + 1) << ": Value = '" << res.value 
                      << "', Tag = <" << res.tag.timestamp << ", " << res.tag.process_id << ">" << std::endl;
            assert(res.status == GetStatus::FOUND);
            assert(res.value == "gold_v100");
            assert(res.tag.timestamp == 100ULL);
        }

        log_pass("Test 2: Read Repair successfully repaired all stale and missing replicas!");
    }

    // -------------------------------------------------------------
    // Test 3: Trigger GET under Eventual-noRR mode, verify no repair occurs
    // -------------------------------------------------------------
    {
        log_test("Test 3: Trigger GET under EVENTUAL_NO_RR -> Verify NO repair happens");
        coordinator.set_mode(ConsistencyMode::EVENTUAL_NO_RR);

        // Create inconsistency again
        VersionTag tag_new{200ULL, 1};
        VersionTag tag_old{10ULL, 1};
        storages[0]->put("silver", "silver_v200", tag_new);
        storages[1]->put("silver", "silver_v200", tag_new);
        storages[2]->put("silver", "silver_v10", tag_old);
        // Nodes 4, 5 are NOT_FOUND

        // Initiate GET under noRR mode
        CoordinageGetResult get_res = coordinator.get("silver");
        assert(get_res.success);

        // Wait for a period of time
        std::this_thread::sleep_for(std::chrono::milliseconds(250));

        // Verify Node 3 remains stale, Nodes 4, 5 remain missing (no repair)
        assert(storages[2]->get("silver").value == "silver_v10");
        assert(storages[3]->get("silver").status == GetStatus::NOT_FOUND);
        assert(storages[4]->get("silver").status == GetStatus::NOT_FOUND);

        log_pass("Test 3: Verified EVENTUAL_NO_RR correctly leaves replicas untouched!");
    }

    // Clean up resources
    std::cout << "\nCleaning up test cluster..." << std::endl;
    for (int i = 0; i < NUM_SERVERS; ++i) {
        servers[i]->stop();
    }
    for (const auto &dir : test_dirs) {
        if (fs::exists(dir)) fs::remove_all(dir);
    }

    std::cout << "\n==================================================" << std::endl;
    std::cout << GREEN << "   ALL READ REPAIR INTEGRATION TESTS PASSED! 🎉  " << RESET << std::endl;
    std::cout << "==================================================" << std::endl;

    return 0;
}

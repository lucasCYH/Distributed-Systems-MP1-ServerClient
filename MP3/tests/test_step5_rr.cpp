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

    // 1. 建立 5 個本地測試用的 Storage 與 KVServer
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

    // 2. 構建 5 節點雜湊環 (MembershipList)
    Logger logger("logs/test_rr.log");
    MembershipList ml("127.0.0.1", "18101", logger);
    ml.ring_nodes.clear();
    ml.nodes.clear();

    for (int i = 0; i < NUM_SERVERS; ++i) {
        Node n;
        n.ip = "127.0.0.1";
        n.port = std::to_string(18101 + i); // get_tcp_port 會加 500 -> 18601 ~ 18605
        n.node_id = i + 1;
        n.ring_id = (i + 1) * 1000ULL;
        n.state = MachineState::Alive;

        ml.nodes.push_back(n);
        ml.ring_nodes.push_back(n);
    }

    KVCoordinator coordinator(ml, 1);

    // -------------------------------------------------------------
    // Test 1: 人為製造不一致（1, 2 最早拿到最新版，3 拿到舊版，4, 5 完全沒有）
    // -------------------------------------------------------------
    {
        log_test("Test 1: Inconsistency Setup (Node 1,2: latest v100, Node 3: stale v50, Node 4,5: NOT_FOUND)");

        VersionTag tag_latest{100ULL, 1};
        VersionTag tag_stale{50ULL, 1};

        // Node 1 & 2: 寫入最新版 "gold_v100"
        storages[0]->put("treasure", "gold_v100", tag_latest);
        storages[1]->put("treasure", "gold_v100", tag_latest);

        // Node 3: 寫入過期舊版 "copper_v50"
        storages[2]->put("treasure", "copper_v50", tag_stale);

        // Node 4 & 5: 完全不寫入 (保持 NOT_FOUND)

        // 驗證初始不一致狀態
        assert(storages[0]->get("treasure").value == "gold_v100");
        assert(storages[1]->get("treasure").value == "gold_v100");
        assert(storages[2]->get("treasure").value == "copper_v50");
        assert(storages[3]->get("treasure").status == GetStatus::NOT_FOUND);
        assert(storages[4]->get("treasure").status == GetStatus::NOT_FOUND);

        log_pass("Test 1: Simulated inconsistent replicas successfully!");
    }

    // -------------------------------------------------------------
    // Test 2: Eventual-RR 模式下觸發 GET，驗證 Client 回傳與背景自動修復
    // -------------------------------------------------------------
    {
        log_test("Test 2: Trigger GET under EVENTUAL_RR -> Verify background Read Repair");
        coordinator.set_mode(ConsistencyMode::EVENTUAL_RR);

        CoordinageGetResult get_res = coordinator.get("treasure");
        assert(get_res.success);
        assert(!get_res.not_found);
        std::cout << "  Client received immediate result: '" << get_res.value 
                  << "' (Tag: <" << get_res.tag.timestamp << ", " << get_res.tag.process_id << ">)" << std::endl;

        // 等待背景 Read Repair 完成（等待 250ms）
        std::this_thread::sleep_for(std::chrono::milliseconds(250));

        // 驗證原本落後的 Node 3，以及原本沒有資料的 Node 4, 5 是否全部被修復成最新版！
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
    // Test 3: Eventual-noRR 模式下觸發 GET，驗證不會修復落後節點
    // -------------------------------------------------------------
    {
        log_test("Test 3: Trigger GET under EVENTUAL_NO_RR -> Verify NO repair happens");
        coordinator.set_mode(ConsistencyMode::EVENTUAL_NO_RR);

        // 再次製造不一致
        VersionTag tag_new{200ULL, 1};
        VersionTag tag_old{10ULL, 1};
        storages[0]->put("silver", "silver_v200", tag_new);
        storages[1]->put("silver", "silver_v200", tag_new);
        storages[2]->put("silver", "silver_v10", tag_old);
        // Node 4, 5 為 NOT_FOUND

        // 在 noRR 模式下發起 GET
        CoordinageGetResult get_res = coordinator.get("silver");
        assert(get_res.success);
        assert(get_res.value == "silver_v200");

        // 等待一段時間
        std::this_thread::sleep_for(std::chrono::milliseconds(250));

        // 驗證 Node 3 依然是舊版，Node 4, 5 依然沒有資料（不修復）
        assert(storages[2]->get("silver").value == "silver_v10");
        assert(storages[3]->get("silver").status == GetStatus::NOT_FOUND);
        assert(storages[4]->get("silver").status == GetStatus::NOT_FOUND);

        log_pass("Test 3: Verified EVENTUAL_NO_RR correctly leaves replicas untouched!");
    }

    // 清理資源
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

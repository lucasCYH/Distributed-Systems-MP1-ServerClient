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

// ANSI Colors for output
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
    std::cout << "  CS425 MP3 Eventual-noRR (Step 5) Integration Test" << std::endl;
    std::cout << "  (W=2, R=2, N=5 Cluster, Fault Tolerance, Quorum) " << std::endl;
    std::cout << "==================================================" << std::endl;

    const int NUM_SERVERS = 5;
    std::vector<std::string> test_dirs;
    std::vector<std::unique_ptr<Storage>> storages;
    std::vector<std::unique_ptr<KVServer>> servers;

    // 1. 建立 5 個本地測試用的 Storage 與 KVServer
    // Gossip 基礎 Port: 18001 ~ 18005 -> 對應 TCP Port: 18501 ~ 18505
    for (int i = 0; i < NUM_SERVERS; ++i) {
        std::string dir = "data/test_eventual_node_" + std::to_string(i + 1);
        test_dirs.push_back(dir);
        if (fs::exists(dir)) fs::remove_all(dir);
        fs::create_directories(dir);

        storages.push_back(std::make_unique<Storage>(dir));
        int tcp_port = 18501 + i;
        servers.push_back(std::make_unique<KVServer>(tcp_port, *storages[i]));
        servers[i]->start();
    }

    std::cout << "-> Successfully started 5 KVServers on ports 18501 ~ 18505." << std::endl;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 2. 構建 5 節點雜湊環 (MembershipList)
    Logger logger("logs/test_eventual.log");
    MembershipList ml("127.0.0.1", "18001", logger);
    ml.ring_nodes.clear();
    ml.nodes.clear();

    for (int i = 0; i < NUM_SERVERS; ++i) {
        Node n;
        n.ip = "127.0.0.1";
        n.port = std::to_string(18001 + i); // get_tcp_port 會加 500
        n.node_id = i + 1;
        n.ring_id = (i + 1) * 1000ULL; // 環上依序排列
        n.state = MachineState::Alive;

        ml.nodes.push_back(n);
        ml.ring_nodes.push_back(n);
    }

    KVCoordinator coordinator(ml, 1);

    // -------------------------------------------------------------
    // Test 1: 基本 PUT 操作（W=2，廣播至 5 個副本）
    // -------------------------------------------------------------
    {
        log_test("Test 1: PUT operation with W=2 Quorum");
        PutResult res = coordinator.put("fruit", "mango");
        if (!res.success) {
            std::cerr << "PUT failed: " << res.error_msg << std::endl;
        }
        assert(res.success);
        assert(res.written_vms.size() >= 2);
        std::cout << "  ACKed nodes count: " << res.written_vms.size() << std::endl;
        for (const auto &vm : res.written_vms) {
            std::cout << "    - " << vm << std::endl;
        }

        // 等待 100ms 讓背景非同步傳播完成至全部 5 個副本
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        
        // 驗證 5 個節點本地都有這筆資料
        for (int i = 0; i < NUM_SERVERS; ++i) {
            auto local_res = storages[i]->get("fruit");
            assert(local_res.status == GetStatus::FOUND);
            assert(local_res.value == "mango");
        }
        log_pass("Test 1: PUT operation successfully reached W=2 and all 5 replicas!");
    }

    // -------------------------------------------------------------
    // Test 2: 基本 GET 操作（R=2，回傳最新版本）
    // -------------------------------------------------------------
    {
        log_test("Test 2: GET operation with R=2 Quorum");
        CoordinageGetResult res = coordinator.get("fruit");
        assert(res.success);
        assert(!res.not_found);
        assert(res.value == "mango");
        assert(res.tag.process_id == 1);
        std::cout << "  Retrieved value: '" << res.value 
                  << "' (Tag: <" << res.tag.timestamp << ", " << res.tag.process_id << ">)" << std::endl;
        log_pass("Test 2: GET returned correct value and version tag!");
    }

    // -------------------------------------------------------------
    // Test 3: GET 不存在的 Key（回傳 NOT_FOUND）
    // -------------------------------------------------------------
    {
        log_test("Test 3: GET non-existent key returns NOT_FOUND");
        CoordinageGetResult res = coordinator.get("ghost_key");
        assert(res.success);
        assert(res.not_found);
        log_pass("Test 3: Non-existent key correctly returned NOT_FOUND!");
    }

    // -------------------------------------------------------------
    // Test 4: LWW (Last-Write-Wins) 覆蓋更新
    // -------------------------------------------------------------
    {
        log_test("Test 4: LWW overwrite existing key");
        PutResult put_res = coordinator.put("fruit", "mango_v2_fuji");
        assert(put_res.success);

        CoordinageGetResult get_res = coordinator.get("fruit");
        assert(get_res.success);
        assert(!get_res.not_found);
        assert(get_res.value == "mango_v2_fuji");
        log_pass("Test 4: LWW successfully updated value to 'mango_v2_fuji'!");
    }

    // -------------------------------------------------------------
    // Test 5: 容錯測試（模擬 2 個節點崩潰，依然滿足 W=2, R=2）
    // -------------------------------------------------------------
    {
        log_test("Test 5: Fault Tolerance with 2 nodes dead (3/5 alive >= W=2, R=2)");
        std::cout << "  Simulating crash: stopping server 4 (18504) and server 5 (18505)..." << std::endl;
        servers[3]->stop();
        servers[4]->stop();

        // 寫入新 key
        PutResult put_res = coordinator.put("drink", "bubble_tea");
        assert(put_res.success);
        std::cout << "  PUT survived with " << put_res.written_vms.size() << " healthy nodes." << std::endl;

        // 讀取該 key
        CoordinageGetResult get_res = coordinator.get("drink");
        assert(get_res.success);
        assert(!get_res.not_found);
        assert(get_res.value == "bubble_tea");
        log_pass("Test 5: PUT and GET both succeeded with 2 failed nodes!");
    }

    // -------------------------------------------------------------
    // Test 6: 嚴重故障測試（再關閉 2 個節點，只剩 1 個存活 < Quorum 2）
    // -------------------------------------------------------------
    {
        log_test("Test 6: Insufficient Quorum (only 1/5 alive < W=2, R=2)");
        std::cout << "  Simulating crash: stopping server 2 (18502) and server 3 (18503)..." << std::endl;
        servers[1]->stop();
        servers[2]->stop();

        // 此時只剩 server 1 (18501) 活著，無法達到 W=2
        PutResult put_res = coordinator.put("snack", "popcorn");
        assert(!put_res.success);
        std::cout << "  PUT correctly failed as expected: " << put_res.error_msg << std::endl;

        // 嘗試讀取先前的 "fruit"，由於無法湊齊 R=2，必須報錯，且嚴禁誤報 NOT_FOUND
        CoordinageGetResult get_res = coordinator.get("fruit");
        assert(!get_res.success);
        assert(!get_res.not_found); // 規格核心要求：不能報成 NOT_FOUND
        std::cout << "  GET correctly failed as expected: " << get_res.error_msg << std::endl;
        log_pass("Test 6: Quorum exhaustion handled safely without hanging or false NOT_FOUND!");
    }

    // -------------------------------------------------------------
    // 清理資源
    // -------------------------------------------------------------
    std::cout << "\nCleaning up test cluster..." << std::endl;
    servers[0]->stop(); // 停止最後一台存活的 server
    for (const auto &dir : test_dirs) {
        if (fs::exists(dir)) fs::remove_all(dir);
    }

    std::cout << "\n==================================================" << std::endl;
    std::cout << GREEN << "  ALL EVENTUAL-NORR INTEGRATION TESTS PASSED! 🎉 " << RESET << std::endl;
    std::cout << "==================================================" << std::endl;

    return 0;
}

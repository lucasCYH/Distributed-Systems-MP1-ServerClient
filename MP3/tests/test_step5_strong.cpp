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

    // 1. 建立 5 個本地測試用的 Storage 與 KVServer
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

    // 2. 構建 5 節點雜湊環 (MembershipList)
    Logger logger("logs/test_strong.log");
    MembershipList ml("127.0.0.1", "18201", logger);
    ml.ring_nodes.clear();
    ml.nodes.clear();

    for (int i = 0; i < NUM_SERVERS; ++i) {
        Node n;
        n.ip = "127.0.0.1";
        n.port = std::to_string(18201 + i); // get_tcp_port 會加 500 -> 18701 ~ 18705
        n.node_id = i + 1;
        n.ring_id = (i + 1) * 1000ULL;
        n.state = MachineState::Alive;

        ml.nodes.push_back(n);
        ml.ring_nodes.push_back(n);
    }

    KVCoordinator coordinator(ml, 1);
    coordinator.set_mode(ConsistencyMode::STRONG);

    // -------------------------------------------------------------
    // Test 1: 基本兩階段 PUT 與 GET（邏輯時鐘 ts 嚴格遞增）
    // -------------------------------------------------------------
    {
        log_test("Test 1: Two-Phase ABD PUT & GET (Logical Timestamp Increments)");
        
        // 第一次寫入：初始 ts_max 為 0，因此產生 tag timestamp = 1
        PutResult put1 = coordinator.put("alpha", "val_1");
        assert(put1.success);
        assert(put1.written_vms.size() >= 3);
        std::cout << "  PUT 1 succeeded with " << put1.written_vms.size() << " ACKs." << std::endl;

        // 讀取：驗證讀出 val_1，且 tag 為 <1, 1>
        CoordinageGetResult get1 = coordinator.get("alpha");
        assert(get1.success);
        assert(!get1.not_found);
        assert(get1.value == "val_1");
        assert(get1.tag.timestamp == 1ULL);
        std::cout << "  GET 1 succeeded: '" << get1.value 
                  << "' (Tag: <" << get1.tag.timestamp << ", " << get1.tag.process_id << ">)" << std::endl;

        // 第二次寫入：Phase 1 讀出 ts_max 為 1，產生 tag timestamp = 2
        PutResult put2 = coordinator.put("alpha", "val_2");
        assert(put2.success);

        // 讀取：驗證讀出最新值 val_2，tag timestamp 為 2
        CoordinageGetResult get2 = coordinator.get("alpha");
        assert(get2.success);
        assert(get2.value == "val_2");
        assert(get2.tag.timestamp == 2ULL);
        std::cout << "  GET 2 verified monotonic logical clock: Tag = <" 
                  << get2.tag.timestamp << ", " << get2.tag.process_id << ">" << std::endl;

        log_pass("Test 1: Two-Phase ABD PUT & GET passed with correct logical clock!");
    }

    // -------------------------------------------------------------
    // Test 2: GET 不存在的 Key
    // -------------------------------------------------------------
    {
        log_test("Test 2: GET non-existent key returns NOT_FOUND without write-back");
        CoordinageGetResult res = coordinator.get("ghost_key");
        assert(res.success);
        assert(res.not_found);
        log_pass("Test 2: Non-existent key correctly returned NOT_FOUND!");
    }

    // -------------------------------------------------------------
    // Test 3: Write-Back 驗證（Phase 2 強制把最新值寫回 Quorum）
    // -------------------------------------------------------------
    {
        log_test("Test 3: Synchronous Write-Back during GET ensures durability on Quorum");
        
        // 人為製造狀態：Node 1, 2 持有最新版 (tag=10)，Node 3, 4, 5 為 NOT_FOUND
        VersionTag tag10{10ULL, 1};
        storages[0]->put("sync_key", "sync_val_10", tag10);
        storages[1]->put("sync_key", "sync_val_10", tag10);

        // 發起 Strong GET：讀取最新值並執行 Write-Back
        CoordinageGetResult get_res = coordinator.get("sync_key");
        assert(get_res.success);
        assert(get_res.value == "sync_val_10");

        // 驗證 Write-back 確實同步生效：檢查是否有至少 3 台節點已持有此資料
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
    // Test 4: 容錯測試（模擬 2 台節點崩潰，3 台存活仍滿足 Q=3）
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
    // Test 5: Quorum 崩潰測試（再停 1 台，只剩 2 台存活 < Q=3）
    // -------------------------------------------------------------
    {
        log_test("Test 5: Insufficient Quorum (only 2/5 alive < Q=3)");
        std::cout << "  Stopping server 3 (18703)..." << std::endl;
        servers[2]->stop();

        // 嘗試寫入：必須失敗
        PutResult put_res = coordinator.put("gamma", "fail_val");
        assert(!put_res.success);
        std::cout << "  PUT correctly rejected: " << put_res.error_msg << std::endl;

        // 嘗試讀取：必須失敗，且嚴禁誤報 NOT_FOUND
        CoordinageGetResult get_res = coordinator.get("beta");
        assert(!get_res.success);
        assert(!get_res.not_found);
        std::cout << "  GET correctly rejected: " << get_res.error_msg << std::endl;
        log_pass("Test 5: Quorum exhaustion safely handled without hanging or false NOT_FOUND!");
    }

    // 清理資源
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

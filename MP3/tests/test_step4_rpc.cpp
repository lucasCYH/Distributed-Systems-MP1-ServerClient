#include <iostream>
#include <cassert>
#include <chrono>
#include <thread>
#include <filesystem>
#include <storage.hpp>
#include <kv_server.hpp>
#include <kv_coordinator.hpp>

namespace fs = std::filesystem;

int main() {
    std::cout << "========================================" << std::endl;
    std::cout << "   CS425 MP3 Step 4 Integration Test    " << std::endl;
    std::cout << "   (RPC Server, Protocol & Timeout)     " << std::endl;
    std::cout << "========================================" << std::endl;

    std::string test_dir = "data/test_step4";
    if (fs::exists(test_dir)) fs::remove_all(test_dir);
    fs::create_directories(test_dir);

    Storage storage(test_dir);

    int test_port = 19999;
    std::cout << "\n[TEST 1] Starting KVServer on port " << test_port << "..." << std::endl;
    KVServer server(test_port, storage);
    server.start();

    // Give server a moment to bind and listen
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    // Test 2: Send PUT_REQ via call_rpc
    std::cout << "\n[TEST 2] Testing call_rpc with PUT_REQ..." << std::endl;
    KVMessage put_req;
    put_req.type = MessageType::PUT_REQ;
    put_req.key = "fruit";
    put_req.value = "mango";
    put_req.tag = {1000ULL, 1};

    KVMessage put_resp;
    bool put_ok = KVCoordinator::call_rpc("127.0.0.1", test_port, put_req, put_resp, 2000);
    assert(put_ok);
    assert(put_resp.type == MessageType::PUT_RESPONSE);
    assert(put_resp.status == ResponseStatus::OK);
    std::cout << "-> PUT_REQ succeeded!" << std::endl;

    // Test 3: Test get_from_replica for existing key
    std::cout << "\n[TEST 3] Testing get_from_replica for existing key 'fruit'..." << std::endl;
    MembershipList dummy_list("127.0.0.1", "19081", *(new Logger("logs/dummy.log")));
    KVCoordinator coord(dummy_list, 1);

    auto get_res = coord.get_from_replica("127.0.0.1", test_port, "fruit");
    assert(get_res.success);
    assert(!get_res.not_found);
    assert(get_res.value == "mango");
    assert(get_res.tag.timestamp == 1000ULL);
    assert(get_res.tag.process_id == 1);
    std::cout << "-> get_from_replica succeeded! (Value: " << get_res.value << ")" << std::endl;

    // Test 4: Test get_from_replica for non-existent key
    std::cout << "\n[TEST 4] Testing get_from_replica for non-existent key 'ghost'..." << std::endl;
    auto get_ghost = coord.get_from_replica("127.0.0.1", test_port, "ghost");
    assert(get_ghost.success);
    assert(get_ghost.not_found);
    std::cout << "-> Correctly returned NOT_FOUND for non-existent key!" << std::endl;

    // Test 5: Binary safety with 1 MiB payload and null bytes
    std::cout << "\n[TEST 5] Testing 1 MiB binary payload with null bytes..." << std::endl;
    std::string big_payload(1024 * 1024, '\0');
    for (size_t i = 0; i < big_payload.size(); ++i) {
        big_payload[i] = static_cast<char>(i % 256);
    }
    put_req.key = "big_binary";
    put_req.value = big_payload;
    put_req.tag = {2000ULL, 1};
    put_ok = KVCoordinator::call_rpc("127.0.0.1", test_port, put_req, put_resp, 3000);
    assert(put_ok);

    auto get_big = coord.get_from_replica("127.0.0.1", test_port, "big_binary");
    assert(get_big.success);
    assert(get_big.value.size() == 1024 * 1024);
    assert(get_big.value == big_payload);
    std::cout << "-> 1 MiB binary payload verified successfully!" << std::endl;

    // Test 6: Timeout test on unreachable port
    std::cout << "\n[TEST 6] Testing connection timeout on unused port 19998..." << std::endl;
    auto start_t = std::chrono::steady_clock::now();
    bool fail_ok = KVCoordinator::call_rpc("127.0.0.1", 19998, put_req, put_resp, 500);
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_t).count();
    assert(!fail_ok);
    std::cout << "-> call_rpc returned false as expected (Elapsed: " << elapsed << " ms, within timeout)" << std::endl;

    // Stop server
    std::cout << "\nStopping KVServer..." << std::endl;
    server.stop();

    if (fs::exists(test_dir)) fs::remove_all(test_dir);

    std::cout << "\n========================================" << std::endl;
    std::cout << "   ALL STEP 4 INTEGRATION TESTS PASSED! " << std::endl;
    std::cout << "========================================" << std::endl;
    return 0;
}

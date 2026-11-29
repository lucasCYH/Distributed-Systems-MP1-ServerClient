#include <cassert>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <storage.hpp>

namespace fs = std::filesystem;

#define GREEN "\033[32m"
#define RED "\033[31m"
#define BLUE "\033[34m"
#define RESET "\033[0m"

static void log_test(const std::string &name) {
  std::cout << BLUE << "[RUNNING] " << RESET << name << std::endl;
}

static void log_pass(const std::string &name) {
  std::cout << GREEN << "[PASSED]  " << RESET << name << std::endl;
}

int main() {
  std::cout << "========================================" << std::endl;
  std::cout << "   CS425 MP3 Step 3 Unit Tests          " << std::endl;
  std::cout << "   (Storage Engine & Durability)        " << std::endl;
  std::cout << "========================================" << std::endl;

  std::string test_dir = "data_test_step3";
  if (fs::exists(test_dir)) {
    fs::remove_all(test_dir);
  }

  // ---------------------------------------------------------
  // Test 1: Basic PUT and GET
  // ---------------------------------------------------------
  {
    log_test("Test 1: Basic PUT and GET Operations");
    Storage storage(test_dir);

    VersionTag tag1{1000, 1};
    bool ok = storage.put("hello", "world", tag1);
    assert(ok == true);

    GetResult res = storage.get("hello");
    assert(res.status == GetStatus::FOUND);
    assert(res.value == "world");
    assert(res.tag.timestamp == 1000);
    assert(res.tag.process_id == 1);

    log_pass("Test 1: Basic PUT and GET Operations");
  }

  // ---------------------------------------------------------
  // Test 2: Binary Safety (1 MiB opaque bytes with null bytes)
  // ---------------------------------------------------------
  {
    log_test("Test 2: Binary Safety & 1 MiB Payload");
    Storage storage(test_dir);

    const size_t ONE_MIB = 1024 * 1024;
    std::string large_val(ONE_MIB, '\0');
    // Fill with arbitrary binary pattern (including 0x00, 0xFF, random bytes)
    for (size_t i = 0; i < ONE_MIB; ++i) {
      large_val[i] = static_cast<char>(i % 256);
    }

    VersionTag tag{1050, 1};
    bool ok = storage.put("large_binary_key", large_val, tag);
    assert(ok == true);

    GetResult res = storage.get("large_binary_key");
    assert(res.status == GetStatus::FOUND);
    assert(res.value.size() == ONE_MIB);
    assert(res.value == large_val);

    log_pass("Test 2: Binary Safety & 1 MiB Payload");
  }

  // ---------------------------------------------------------
  // Test 3: Distinguish Empty Bytes ("") from NOT_FOUND
  // ---------------------------------------------------------
  {
    log_test("Test 3: Distinguish Empty Bytes (\"\") from NOT_FOUND");
    Storage storage(test_dir);

    // Empty value write
    VersionTag tag{2000, 2};
    bool ok = storage.put("empty_key", "", tag);
    assert(ok == true);

    // GET empty key -> must be FOUND with size 0
    GetResult res_empty = storage.get("empty_key");
    assert(res_empty.status == GetStatus::FOUND);
    assert(res_empty.value.empty());
    assert(res_empty.value.size() == 0);

    // GET non-existent key -> must be NOT_FOUND
    GetResult res_missing = storage.get("definitely_not_exist_key");
    assert(res_missing.status == GetStatus::NOT_FOUND);

    log_pass("Test 3: Distinguish Empty Bytes (\"\") from NOT_FOUND");
  }

  // ---------------------------------------------------------
  // Test 4: Version Comparison & Last-Write-Wins (LWW)
  // ---------------------------------------------------------
  {
    log_test("Test 4: Version Comparison & Last-Write-Wins (LWW)");
    Storage storage(test_dir);

    VersionTag tag_base{5000, 1};
    storage.put("version_test", "val_v1", tag_base);

    // Attempt to write an older version -> should be rejected/ignored
    VersionTag tag_old{4999, 1};
    bool rejected = storage.put("version_test", "val_v_old", tag_old);
    assert(rejected == false);

    GetResult res_after_old = storage.get("version_test");
    assert(res_after_old.value == "val_v1");

    // Attempt to write a newer version -> should succeed and overwrite
    VersionTag tag_newer{5001, 1};
    bool updated = storage.put("version_test", "val_v2", tag_newer);
    assert(updated == true);

    GetResult res_after_new = storage.get("version_test");
    assert(res_after_new.value == "val_v2");
    assert(res_after_new.tag.timestamp == 5001);

    log_pass("Test 4: Version Comparison & Last-Write-Wins (LWW)");
  }

  // ---------------------------------------------------------
  // Test 5: Durability & Crash Recovery
  // ---------------------------------------------------------
  {
    log_test("Test 5: Durability & Crash Recovery (Reboot from disk)");
    std::string recover_dir = "data_test_recover";
    if (fs::exists(recover_dir)) fs::remove_all(recover_dir);

    // Instance 1: write 20 keys and simulate crash
    {
      Storage s1(recover_dir);
      for (int i = 0; i < 20; ++i) {
        VersionTag tag{static_cast<uint64_t>(100 + i), 1};
        s1.put("k_" + std::to_string(i), "v_" + std::to_string(i * 10), tag);
      }
    } // s1 goes out of scope (process terminated)

    // Instance 2: reboot from disk
    {
      Storage s2(recover_dir);
      auto all_keys = s2.get_all_keys();
      assert(all_keys.size() == 20);

      for (int i = 0; i < 20; ++i) {
        GetResult res = s2.get("k_" + std::to_string(i));
        assert(res.status == GetStatus::FOUND);
        assert(res.value == "v_" + std::to_string(i * 10));
        assert(res.tag.timestamp == static_cast<uint64_t>(100 + i));
      }
    }

    if (fs::exists(recover_dir)) fs::remove_all(recover_dir);
    log_pass("Test 5: Durability & Crash Recovery (Reboot from disk)");
  }

  // ---------------------------------------------------------
  // Test 6: Concurrent Multi-Threaded Read/Write (Lock Striping)
  // ---------------------------------------------------------
  {
    log_test("Test 6: High-Concurrency Multithreading (Lock Striping)");
    Storage storage(test_dir);

    const int NUM_THREADS = 8;
    const int OPS_PER_THREAD = 250;
    std::vector<std::thread> threads;

    for (int t = 0; t < NUM_THREADS; ++t) {
      threads.emplace_back([&storage, t]() {
        for (int i = 0; i < OPS_PER_THREAD; ++i) {
          std::string k = "concurrent_t" + std::to_string(t) + "_i" + std::to_string(i);
          std::string v = "val_" + std::to_string(i * 3);
          VersionTag tag{static_cast<uint64_t>(1000 + i), t};
          storage.put(k, v, tag);

          GetResult res = storage.get(k);
          assert(res.status == GetStatus::FOUND);
          assert(res.value == v);
        }
      });
    }

    for (auto &th : threads) {
      th.join();
    }

    log_pass("Test 6: High-Concurrency Multithreading (Lock Striping)");
  }

  // ---------------------------------------------------------
  // Test 7: Remove and Clear All
  // ---------------------------------------------------------
  {
    log_test("Test 7: Remove and Clear All");
    Storage storage(test_dir);

    VersionTag tag{3000, 1};
    storage.put("rem_key", "rem_val", tag);
    assert(storage.get("rem_key").status == GetStatus::FOUND);

    bool removed = storage.remove("rem_key");
    assert(removed == true);
    assert(storage.get("rem_key").status == GetStatus::NOT_FOUND);

    // Clear all
    storage.clear_all();
    auto keys = storage.get_all_keys();
    assert(keys.empty());

    log_pass("Test 7: Remove and Clear All");
  }

  if (fs::exists(test_dir)) {
    fs::remove_all(test_dir);
  }

  std::cout << "========================================" << std::endl;
  std::cout << GREEN << "ALL STEP 3 UNIT TESTS PASSED SUCCESSFULLY!" << RESET << std::endl;
  std::cout << "========================================" << std::endl;
  return 0;
}

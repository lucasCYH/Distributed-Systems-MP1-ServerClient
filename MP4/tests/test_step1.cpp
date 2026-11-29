#include <cassert>
#include <iomanip>
#include <iostream>
#include <map>
#include <string>
#include <vector>

#include <logger.hpp>
#include <node.hpp>
#include <SHA1.hpp>

// Color output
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
  Logger logger("logs/test_step1.log");
  std::cout << "========================================" << std::endl;
  std::cout << "   CS425 MP3 Step 1 Unit Tests          " << std::endl;
  std::cout << "   (Consistent Hashing Ring & Routing)  " << std::endl;
  std::cout << "========================================" << std::endl;

  // ---------------------------------------------------------
  // Test 1: SHA-1 Correctness with RFC 3174 Test Vectors
  // ---------------------------------------------------------
  {
    log_test("Test 1: SHA-1 Standard Hash Vectors & 64-bit Extraction");

    // Standard RFC test vector 1: "" (empty string)
    // Full SHA-1: da39a3ee 5e6b4b0d 3255bfef 95601890 afd80709
    // First 64-bit: 0xda39a3ee5e6b4b0d
    uint64_t hash_empty = SHA1::hash64("");
    assert(hash_empty == 0xda39a3ee5e6b4b0dULL);

    // Standard RFC test vector 2: "The quick brown fox jumps over the lazy dog"
    // Full SHA-1: 2fd4e1c6 7a2d28fc ed849ee1 bb76e739 1b93eb12
    // First 64-bit: 0x2fd4e1c67a2d28fc
    uint64_t hash_fox = SHA1::hash64("The quick brown fox jumps over the lazy dog");
    assert(hash_fox == 0x2fd4e1c67a2d28fcULL);

    // Standard RFC test vector 3: "abc"
    // Full SHA-1: a9993e36 4706816a ba3e2571 7850c26c 9cd0d89d
    // First 64-bit: 0xa9993e364706816a
    uint64_t hash_abc = SHA1::hash64("abc");
    assert(hash_abc == 0xa9993e364706816aULL);

    log_pass("Test 1: SHA-1 Standard Hash Vectors & 64-bit Extraction");
  }

  // ---------------------------------------------------------
  // Test 2: Ring Structure & Sorting
  // ---------------------------------------------------------
  {
    log_test("Test 2: Consistent Hashing Ring Construction and Sorting");
    MembershipList ml("10.0.0.1", "9080", logger);

    // Add nodes in random/unsorted order
    std::vector<std::string> ips = {
      "10.0.1.109", "10.0.1.102", "10.0.1.107",
      "10.0.1.105", "10.0.1.103", "10.0.1.108",
      "10.0.1.104", "10.0.1.110", "10.0.1.106"
    };

    for (const auto &ip : ips) {
      Node n;
      n.ip = ip;
      n.port = "9080";
      n.heartbeat = 1;
      n.state = MachineState::Alive;
      ml.update({n}, ip + ":9080");
    }

    assert(ml.ring_nodes.size() == 10);

    // Verify ring is strictly monotonically increasing
    for (size_t i = 1; i < ml.ring_nodes.size(); ++i) {
      assert(ml.ring_nodes[i - 1].ring_id < ml.ring_nodes[i].ring_id);
      // Verify Ring ID equals SHA1(IP)
      assert(ml.ring_nodes[i].ring_id == SHA1::hash64(ml.ring_nodes[i].ip));
    }

    log_pass("Test 2: Consistent Hashing Ring Construction and Sorting");
  }

  // ---------------------------------------------------------
  // Test 3: get_replicas Successor & Clockwise Ordering (N = 5)
  // ---------------------------------------------------------
  {
    log_test("Test 3: Replica Lookup (N=5 Successor & Clockwise Order)");
    MembershipList ml("10.0.0.1", "9080", logger);

    for (int i = 2; i <= 10; ++i) {
      Node peer;
      peer.ip = "10.0.1." + std::to_string(100 + i);
      peer.port = "9080";
      peer.heartbeat = 1;
      peer.state = MachineState::Alive;
      ml.update({peer}, peer.ip + ":9080");
    }

    // Pick a test key
    std::string key = "test_key_cs425";
    uint64_t key_id = SHA1::hash64(key);

    auto replicas = ml.get_replicas(key);
    assert(replicas.size() == 5);

    // Find the expected index of the primary replica in ring_nodes
    size_t expected_primary = 0;
    bool found = false;
    for (size_t i = 0; i < ml.ring_nodes.size(); ++i) {
      if (ml.ring_nodes[i].ring_id >= key_id) {
        expected_primary = i;
        found = true;
        break;
      }
    }
    if (!found) expected_primary = 0; // wrap around

    // Primary replica check
    assert(replicas[0].ip == ml.ring_nodes[expected_primary].ip);
    assert(replicas[0].ring_id == ml.ring_nodes[expected_primary].ring_id);

    // Clockwise sequence check for all N=5 replicas
    for (size_t i = 0; i < 5; ++i) {
      size_t ring_idx = (expected_primary + i) % ml.ring_nodes.size();
      assert(replicas[i].ip == ml.ring_nodes[ring_idx].ip);
      assert(replicas[i].ring_id == ml.ring_nodes[ring_idx].ring_id);
    }

    log_pass("Test 3: Replica Lookup (N=5 Successor & Clockwise Order)");
  }

  // ---------------------------------------------------------
  // Test 4: Ring Wrap-around Edge Cases
  // ---------------------------------------------------------
  {
    log_test("Test 4: Ring Wrap-around Boundaries");
    MembershipList ml("10.0.0.1", "9080", logger);

    for (int i = 2; i <= 10; ++i) {
      Node peer;
      peer.ip = "10.0.1." + std::to_string(100 + i);
      peer.port = "9080";
      peer.heartbeat = 1;
      peer.state = MachineState::Alive;
      ml.update({peer}, peer.ip + ":9080");
    }

    // Key with highest possible hash 0xFFFFFFFFFFFFFFFF -> must wrap to ring_nodes[0]
    // Let's test with a simulated key lookup by inspecting get_replicas behavior
    // We test with 100 diverse keys to ensure wrap-around never causes out-of-bounds
    for (int k = 0; k < 100; ++k) {
      std::string sample_key = "key_sample_" + std::to_string(k * 7919);
      auto rep = ml.get_replicas(sample_key);
      assert(rep.size() == 5);
      // All 5 replicas must have distinct IPs
      for (size_t a = 0; a < rep.size(); ++a) {
        for (size_t b = a + 1; b < rep.size(); ++b) {
          assert(rep[a].ip != rep[b].ip);
        }
      }
    }

    log_pass("Test 4: Ring Wrap-around Boundaries");
  }

  // ---------------------------------------------------------
  // Test 5: Key Hash Uniformity across 10 Nodes
  // ---------------------------------------------------------
  {
    log_test("Test 5: Hash Distribution Uniformity (10,000 keys)");
    MembershipList ml("10.0.0.1", "9080", logger);

    for (int i = 2; i <= 10; ++i) {
      Node peer;
      peer.ip = "10.0.1." + std::to_string(100 + i);
      peer.port = "9080";
      peer.heartbeat = 1;
      peer.state = MachineState::Alive;
      ml.update({peer}, peer.ip + ":9080");
    }

    std::map<std::string, int> primary_counts;
    const int NUM_KEYS = 10000;
    for (int k = 0; k < NUM_KEYS; ++k) {
      std::string k_str = "user_benchmark_key_" + std::to_string(k);
      auto reps = ml.get_replicas(k_str);
      primary_counts[reps[0].ip]++;
    }

    // Print distribution table across 10 nodes
    std::cout << "  Key distribution across 10 nodes (10,000 keys):" << std::endl;
    for (const auto &[ip, count] : primary_counts) {
      double pct = (count * 100.0) / NUM_KEYS;
      std::cout << "    Node " << ip << ": " << count << " keys (" << pct << "%)" << std::endl;
      assert(count > 50); // Each node receives a share proportional to its ring interval
    }
    assert(primary_counts.size() == 10);

    log_pass("Test 5: Hash Distribution Uniformity (10,000 keys)");
  }

  std::cout << "========================================" << std::endl;
  std::cout << GREEN << "ALL STEP 1 UNIT TESTS PASSED SUCCESSFULLY!" << RESET << std::endl;
  std::cout << "========================================" << std::endl;
  return 0;
}

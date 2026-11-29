#include <cassert>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <logger.hpp>
#include <node.hpp>
#include <SHA1.hpp>

// Color output for tests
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
  Logger logger("logs/test_step2.log");
  std::cout << "========================================" << std::endl;
  std::cout << "   CS425 MP3 Step 2 Unit Tests          " << std::endl;
  std::cout << "   (Fail-Recover Model & Ring Integrity)" << std::endl;
  std::cout << "========================================" << std::endl;

  // ---------------------------------------------------------
  // Test 1: Initial Ring & Membership (10 Nodes)
  // ---------------------------------------------------------
  {
    log_test("Test 1: Initial Membership and Ring Setup (10 nodes)");
    MembershipList ml("10.0.0.1", "9080", logger);

    // Simulate 9 peers joining
    std::vector<Node> peers;
    for (int i = 2; i <= 10; ++i) {
      Node peer;
      peer.ip = "10.0.1." + std::to_string(100 + i);
      peer.port = "9080";
      peer.heartbeat = 1000 + i;
      peer.state = MachineState::Alive;
      peers.push_back(peer);
    }
    ml.update(peers, "10.0.0.1:9080");

    assert(ml.nodes.size() == 10);
    assert(ml.ring_nodes.size() == 10);

    // Verify ring is strictly sorted by ring_id
    for (size_t i = 1; i < ml.ring_nodes.size(); ++i) {
      assert(ml.ring_nodes[i - 1].ring_id <= ml.ring_nodes[i].ring_id);
    }
    log_pass("Test 1: Initial Membership and Ring Setup (10 nodes)");
  }

  // ---------------------------------------------------------
  // Test 2: Crash without Erase (Fail-Recover: Nodes Never Removed)
  // ---------------------------------------------------------
  {
    log_test("Test 2: Crash Detection without Erase (Never removed from ring)");
    MembershipList ml("10.0.0.1", "9080", logger);

    Node peer2;
    peer2.ip = "10.0.1.102";
    peer2.port = "9080";
    peer2.heartbeat = 500;
    peer2.state = MachineState::Alive;
    ml.update({peer2}, "10.0.1.102:9080");

    assert(ml.nodes.size() == 2);
    assert(ml.ring_nodes.size() == 2);

    // Set short timeouts: live = 50ms, dead = 100ms
    FailureTimeouts timeouts;
    timeouts.live = std::chrono::milliseconds(50);
    timeouts.Suspicious = std::chrono::milliseconds(50);
    timeouts.dead = std::chrono::milliseconds(100);

    // Sleep past live timeout
    std::this_thread::sleep_for(std::chrono::milliseconds(70));
    ml.check_timeouts(timeouts, PROTOCOL_MODE::GOSSIP);

    // Peer 2 should now be Dead in nodes
    auto it = std::find_if(ml.nodes.begin(), ml.nodes.end(), [](const Node &n) {
      return n.ip == "10.0.1.102";
    });
    assert(it != ml.nodes.end());
    assert(it->state == MachineState::Dead);

    // Now sleep past dead timeout (in MP2 this would erase the node)
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    ml.check_timeouts(timeouts, PROTOCOL_MODE::GOSSIP);

    // CRITICAL: Peer 2 MUST NOT be erased!
    assert(ml.nodes.size() == 2);
    assert(ml.ring_nodes.size() == 2);

    auto it_after = std::find_if(ml.nodes.begin(), ml.nodes.end(), [](const Node &n) {
      return n.ip == "10.0.1.102";
    });
    assert(it_after != ml.nodes.end());
    assert(it_after->state == MachineState::Dead);

    log_pass("Test 2: Crash Detection without Erase (Never removed from ring)");
  }

  // ---------------------------------------------------------
  // Test 3: Node Recovery via Higher Heartbeat (Dead -> Alive)
  // ---------------------------------------------------------
  {
    log_test("Test 3: Node Recovery (Dead node revives upon new heartbeat)");
    MembershipList ml("10.0.0.1", "9080", logger);

    Node peer2;
    peer2.ip = "10.0.1.102";
    peer2.port = "9080";
    peer2.heartbeat = 500;
    peer2.state = MachineState::Alive;
    ml.update({peer2}, "10.0.1.102:9080");

    // Manually mark Peer 2 as Dead to simulate failure
    for (Node &n : ml.nodes) {
      if (n.ip == "10.0.1.102") {
        n.state = MachineState::Dead;
      }
    }

    // Attempt 1: Old / Stale heartbeat arriving while Dead -> should be ignored
    Node peer2_stale = peer2;
    peer2_stale.heartbeat = 499;
    peer2_stale.state = MachineState::Alive;
    ml.update({peer2_stale}, "10.0.1.102:9080");

    auto it_stale = std::find_if(ml.nodes.begin(), ml.nodes.end(), [](const Node &n) {
      return n.ip == "10.0.1.102";
    });
    assert(it_stale->state == MachineState::Dead);

    // Attempt 2: Node rebooted! Sends higher heartbeat -> must RECOVER to Alive
    Node peer2_revived = peer2;
    peer2_revived.heartbeat = 2000000; // e.g. system timestamp on restart
    peer2_revived.state = MachineState::Alive;
    ml.update({peer2_revived}, "10.0.1.102:9080");

    auto it_revived = std::find_if(ml.nodes.begin(), ml.nodes.end(), [](const Node &n) {
      return n.ip == "10.0.1.102";
    });
    assert(it_revived->state == MachineState::Alive);
    assert(it_revived->heartbeat == 2000000);

    // Verify ring_nodes is also synced with the revived state
    auto ring_it = std::find_if(ml.ring_nodes.begin(), ml.ring_nodes.end(), [](const Node &n) {
      return n.ip == "10.0.1.102";
    });
    assert(ring_it != ml.ring_nodes.end());
    assert(ring_it->state == MachineState::Alive);
    assert(ring_it->heartbeat == 2000000);

    log_pass("Test 3: Node Recovery (Dead node revives upon new heartbeat)");
  }

  // ---------------------------------------------------------
  // Test 4: Self-Refutation when marked Suspicious or Dead
  // ---------------------------------------------------------
  {
    log_test("Test 4: Self-Refutation (Node refutes mistaken Suspicious/Dead)");
    MembershipList ml("10.0.0.1", "9080", logger);

    // Incoming packet claims this_node is Suspicious
    Node fake_self_suspect;
    fake_self_suspect.ip = "10.0.0.1";
    fake_self_suspect.port = "9080";
    fake_self_suspect.heartbeat = 100;
    fake_self_suspect.state = MachineState::Suspicious;

    bool refuted1 = ml.update({fake_self_suspect}, "10.0.1.102:9080");
    assert(refuted1 == true);

    // Incoming packet claims this_node is Dead
    Node fake_self_dead = fake_self_suspect;
    fake_self_dead.state = MachineState::Dead;

    bool refuted2 = ml.update({fake_self_dead}, "10.0.1.102:9080");
    assert(refuted2 == true);

    log_pass("Test 4: Self-Refutation (Node refutes mistaken Suspicious/Dead)");
  }

  // ---------------------------------------------------------
  // Test 5: Replica Placement Stability Across Failures
  // ---------------------------------------------------------
  {
    log_test("Test 5: Replica Placement Invariance (Topology stability)");
    MembershipList ml("10.0.0.1", "9080", logger);

    for (int i = 2; i <= 10; ++i) {
      Node peer;
      peer.ip = "10.0.1." + std::to_string(100 + i);
      peer.port = "9080";
      peer.heartbeat = 100;
      peer.state = MachineState::Alive;
      ml.update({peer}, "10.0.0.1:9080");
    }

    std::string key = "user_account_balance_key";
    auto replicas_before = ml.get_replicas(key);
    assert(replicas_before.size() == 5);

    // Simulate Node 2 and Node 5 failing
    for (Node &n : ml.nodes) {
      if (n.ip == "10.0.1.102" || n.ip == "10.0.1.105") {
        n.state = MachineState::Dead;
      }
    }

    // Replica placement for the key must NOT shift or drop
    auto replicas_during_fail = ml.get_replicas(key);
    assert(replicas_during_fail.size() == 5);
    for (size_t i = 0; i < 5; ++i) {
      assert(replicas_before[i].ip == replicas_during_fail[i].ip);
      assert(replicas_before[i].ring_id == replicas_during_fail[i].ring_id);
    }

    log_pass("Test 5: Replica Placement Invariance (Topology stability)");
  }

  std::cout << "========================================" << std::endl;
  std::cout << GREEN << "ALL STEP 2 UNIT TESTS PASSED SUCCESSFULLY!" << RESET << std::endl;
  std::cout << "========================================" << std::endl;
  return 0;
}

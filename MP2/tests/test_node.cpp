#include "node.hpp"
#include <cassert>
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>

void test_node_id_and_key() {
    std::cout << "[TEST] Running test_node_id_and_key..." << std::endl;
    // Test string port constructor
    Node n1("192.168.1.10", "8001", 1726600000);
    assert(n1.port == "8001");
    assert(n1.get_id() == "<192.168.1.10, 8001, 1726600000>");
    assert(n1.get_key() == "192.168.1.10:8001:1726600000");
    assert(n1.status == NodeStatus::ALIVE);
    assert(n1.heartbeat == 0);
    assert(n1.incarnation == 0);

    // Test int port constructor overload
    Node n2("192.168.1.10", 8001, 1726600000);
    assert(n2.port == "8001");
    assert(n1 == n2);

    std::cout << "  -> Passed: " << n1.to_string() << std::endl;
}

void test_encode_decode() {
    std::cout << "[TEST] Running test_encode_decode..." << std::endl;
    std::vector<Node> original = {
        Node("127.0.0.1", "8001", 100, 10, 0, NodeStatus::ALIVE),
        Node("127.0.0.1", "8002", 200, 15, 2, NodeStatus::SUSPECTED),
        Node("127.0.0.1", "8003", 300, 5, 1, NodeStatus::FAILED),
        Node("127.0.0.1", "8004", 400, 20, 0, NodeStatus::LEFT)
    };

    std::string encoded = Node::encode(original);
    assert(!encoded.empty());

    // Test free functions and message namespace
    std::string encoded2 = message::encode(original);
    assert(encoded == encoded2);

    std::vector<Node> decoded = Node::decode(encoded);
    assert(decoded.size() == original.size());

    for (size_t i = 0; i < original.size(); ++i) {
        assert(decoded[i].ip == original[i].ip);
        assert(decoded[i].port == original[i].port);
        assert(decoded[i].timestamp == original[i].timestamp);
        assert(decoded[i].heartbeat == original[i].heartbeat);
        assert(decoded[i].incarnation == original[i].incarnation);
        assert(decoded[i].status == original[i].status);
    }

    // Also test free function decode
    std::vector<Node> decoded2 = decode(encoded);
    assert(decoded2.size() == original.size());

    std::cout << "  -> Passed encode/decode with " << decoded.size() << " nodes." << std::endl;
}

void test_unordered_map_membership() {
    std::cout << "[TEST] Running test_unordered_map_membership..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1);

    assert(ml.size() == 1);
    assert(ml.has_node("127.0.0.1:8001:1000"));

    Node p1("127.0.0.1", "8002", 1001, 0, 0, NodeStatus::ALIVE);
    Node p2("127.0.0.1", "8003", 1002, 0, 0, NodeStatus::ALIVE);

    assert(ml.add_or_update_node(p1) == true);
    assert(ml.add_or_update_node(p2) == true);
    assert(ml.size() == 3);

    // Re-adding existing node should return false (updated, not new)
    assert(ml.add_or_update_node(p1) == false);
    assert(ml.size() == 3);

    // Remove node
    assert(ml.remove_node(p2.get_key()) == true);
    assert(ml.size() == 2);
    assert(!ml.has_node(p2.get_key()));

    std::cout << "  -> Passed unordered_map storage checks." << std::endl;
}

void test_gossip_heartbeat_advancement() {
    std::cout << "[TEST] Running test_gossip_heartbeat_advancement..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1, ProtocolMode::GOSSIP);

    // Self heartbeat increment
    ml.increment_self_heartbeat();
    assert(ml.get_self().heartbeat == 1);
    ml.increment_self_heartbeat();
    assert(ml.get_self().heartbeat == 2);

    // Receive peer update
    Node peer("127.0.0.1", "8002", 2000, 5, 0, NodeStatus::ALIVE);
    ml.update_from_received_list({peer});
    assert(ml.size() == 2);

    // Incoming newer heartbeat
    peer.heartbeat = 8;
    ml.update_from_received_list({peer});

    auto list = ml.get_membership_list();
    bool found = false;
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.heartbeat == 8);
            found = true;
        }
    }
    assert(found);

    // Stale heartbeat should be ignored
    peer.heartbeat = 6;
    ml.update_from_received_list({peer});
    list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.heartbeat == 8); // Still 8
        }
    }

    std::cout << "  -> Passed heartbeat advancement and merge." << std::endl;
}

void test_gossip_failure_detection() {
    std::cout << "[TEST] Running test_gossip_failure_detection..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1, ProtocolMode::GOSSIP);
    ml.set_timeouts(std::chrono::milliseconds(50),
                    std::chrono::milliseconds(50),
                    std::chrono::milliseconds(100));

    Node peer("127.0.0.1", "8002", 2000, 1, 0, NodeStatus::ALIVE);
    ml.update_from_received_list({peer});

    // Before timeout: peer should be ALIVE
    ml.check_timeouts();
    auto active = ml.get_active_members();
    assert(active.size() == 2);

    // Sleep past t_fail (50ms)
    std::this_thread::sleep_for(std::chrono::milliseconds(65));
    ml.check_timeouts();

    // Now peer should be marked FAILED
    auto list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.status == NodeStatus::FAILED);
        }
    }

    // Active members only include self
    active = ml.get_active_members();
    assert(active.size() == 1);
    assert(active[0].port == "8001");

    // Sleep past t_cleanup (100ms)
    std::this_thread::sleep_for(std::chrono::milliseconds(115));
    ml.check_timeouts();

    // Peer should now be completely removed from membership list
    assert(!ml.has_node(peer.get_key()));
    assert(ml.size() == 1);

    std::cout << "  -> Passed Gossip failure detection & cleanup." << std::endl;
}

void test_suspicion_state_transitions() {
    std::cout << "[TEST] Running test_suspicion_state_transitions..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1, ProtocolMode::GOSSIP_S);
    ml.set_timeouts(std::chrono::milliseconds(50),
                    std::chrono::milliseconds(50),
                    std::chrono::milliseconds(100));

    Node peer("127.0.0.1", "8002", 2000, 1, 0, NodeStatus::ALIVE);
    ml.update_from_received_list({peer});

    // Sleep past t_fail (50ms) -> transitions to SUSPECTED
    std::this_thread::sleep_for(std::chrono::milliseconds(65));
    ml.check_timeouts();

    auto list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.status == NodeStatus::SUSPECTED);
        }
    }
    // Verify suspect history recorded
    assert(!ml.get_suspects_history().empty());

    // Sleep past t_suspect (50ms) -> transitions to FAILED
    std::this_thread::sleep_for(std::chrono::milliseconds(65));
    ml.check_timeouts();

    list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.status == NodeStatus::FAILED);
        }
    }

    // Sleep past t_cleanup (100ms) -> removed
    std::this_thread::sleep_for(std::chrono::milliseconds(115));
    ml.check_timeouts();
    assert(!ml.has_node(peer.get_key()));

    std::cout << "  -> Passed Gossip+S state transitions (ALIVE -> SUSPECTED -> FAILED -> REMOVED)." << std::endl;
}

void test_suspicion_refutation() {
    std::cout << "[TEST] Running test_suspicion_refutation..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1, ProtocolMode::GOSSIP_S);

    // Construct a gossip message from a peer claiming self is SUSPECTED with incarnation 0
    Node false_rumor_about_self("127.0.0.1", "8001", 1000, 5, 0, NodeStatus::SUSPECTED);
    ml.update_from_received_list({false_rumor_about_self});

    // Self should have refuted: incarnation incremented to 1, status ALIVE, heartbeat bumped
    Node self = ml.get_self();
    assert(self.status == NodeStatus::ALIVE);
    assert(self.incarnation == 1);
    assert(self.heartbeat >= 1);

    // Another rumor with incarnation 1
    false_rumor_about_self.incarnation = 1;
    ml.update_from_received_list({false_rumor_about_self});

    self = ml.get_self();
    assert(self.status == NodeStatus::ALIVE);
    assert(self.incarnation == 2);

    std::cout << "  -> Passed suspicion refutation (incarnation bumped to " << self.incarnation << ")." << std::endl;
}

void test_suspicion_peer_refutation() {
    std::cout << "[TEST] Running test_suspicion_peer_refutation..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1, ProtocolMode::GOSSIP_S);

    // Peer suspected at incarnation 0
    Node peer_suspected("127.0.0.1", "8002", 2000, 5, 0, NodeStatus::SUSPECTED);
    ml.update_from_received_list({peer_suspected});

    auto list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.status == NodeStatus::SUSPECTED);
            assert(node.incarnation == 0);
        }
    }

    // Now peer refutes with incarnation 1 and ALIVE
    Node peer_alive("127.0.0.1", "8002", 2000, 6, 1, NodeStatus::ALIVE);
    ml.update_from_received_list({peer_alive});

    list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.status == NodeStatus::ALIVE);
            assert(node.incarnation == 1);
            assert(node.heartbeat == 6);
        }
    }

    std::cout << "  -> Passed peer refutation handling in Gossip+S." << std::endl;
}

void test_random_k_members() {
    std::cout << "[TEST] Running test_random_k_members..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1);

    for (int p = 8002; p <= 8010; ++p) {
        Node peer("127.0.0.1", std::to_string(p), 1000 + p, 0, 0, NodeStatus::ALIVE);
        ml.add_or_update_node(peer);
    }

    // 9 peers available, select k = 3
    auto random_3 = ml.get_random_k_members(3);
    assert(random_3.size() == 3);

    // None should be self (8001)
    for (const auto& node : random_3) {
        assert(node.port != "8001");
    }

    // Select k = 20 (more than available)
    auto all_peers = ml.get_random_k_members(20);
    assert(all_peers.size() == 9);

    std::cout << "  -> Passed random k member selection." << std::endl;
}

void test_voluntary_leave_and_rejoin() {
    std::cout << "[TEST] Running test_voluntary_leave_and_rejoin..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1);

    // Peer voluntarily leaves
    Node peer("127.0.0.1", "8002", 2000, 10, 0, NodeStatus::LEFT);
    ml.update_from_received_list({peer});

    auto list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.status == NodeStatus::LEFT);
        }
    }

    // Peer rejoins with new timestamp 3000
    Node peer_rejoin("127.0.0.1", "8002", 3000, 0, 0, NodeStatus::ALIVE);
    ml.update_from_received_list({peer_rejoin});

    list = ml.get_membership_list();
    for (const auto& node : list) {
        if (node.port == "8002") {
            assert(node.timestamp == 3000);
            assert(node.status == NodeStatus::ALIVE);
        }
    }

    std::cout << "  -> Passed voluntary leave and rejoin handling." << std::endl;
}

void test_drop_rate_simulation() {
    std::cout << "[TEST] Running test_drop_rate_simulation..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1);

    ml.set_drop_rate(0);
    for (int i = 0; i < 100; ++i) {
        assert(ml.should_drop_incoming_message("test") == false);
    }

    ml.set_drop_rate(100);
    for (int i = 0; i < 100; ++i) {
        assert(ml.should_drop_incoming_message("test") == true);
    }

    ml.set_drop_rate(50);
    int drops = 0;
    for (int i = 0; i < 1000; ++i) {
        if (ml.should_drop_incoming_message("test")) drops++;
    }
    // 50% drop rate over 1000 samples should be roughly around 500 (350 - 650)
    assert(drops > 350 && drops < 650);

    std::cout << "  -> Passed drop rate simulation (50% test yielded " << drops << "/1000 drops)." << std::endl;
}

void test_cli_helpers() {
    std::cout << "[TEST] Running test_cli_helpers..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1);
    ml.add_or_update_node(Node("127.0.0.1", "8002", 2000, 10, 0, NodeStatus::ALIVE));

    std::string mem_str = ml.list_mem();
    assert(mem_str.find("127.0.0.1") != std::string::npos);
    assert(mem_str.find("8001") != std::string::npos);
    assert(mem_str.find("8002") != std::string::npos);

    std::string self_str = ml.list_self();
    assert(self_str.find("<127.0.0.1, 8001, 1000>") != std::string::npos);

    std::string proto_str = ml.display_protocol();
    assert(proto_str.find("GOSSIP") != std::string::npos);

    ml.set_protocol_mode(ProtocolMode::GOSSIP_S);
    proto_str = ml.display_protocol();
    assert(proto_str.find("GOSSIP_S") != std::string::npos);

    std::cout << "  -> Passed CLI formatting functions." << std::endl;
}

void test_thread_safety() {
    std::cout << "[TEST] Running test_thread_safety..." << std::endl;
    MembershipList ml("127.0.0.1", "8001", 1000, 1, ProtocolMode::GOSSIP_S);
    ml.set_timeouts(std::chrono::milliseconds(20),
                    std::chrono::milliseconds(20),
                    std::chrono::milliseconds(50));

    std::atomic<bool> running{true};

    // Thread 1: Heartbeat
    std::thread t1([&]() {
        while (running) {
            ml.increment_self_heartbeat();
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    });

    // Thread 2: Incoming gossip messages
    std::thread t2([&]() {
        uint64_t hb = 0;
        while (running) {
            hb++;
            std::vector<Node> batch = {
                Node("127.0.0.1", "8002", 2000, hb, 0, NodeStatus::ALIVE),
                Node("127.0.0.1", "8003", 3000, hb, 0, NodeStatus::ALIVE)
            };
            ml.update_from_received_list(batch);
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    // Thread 3: Timeout checks
    std::thread t3([&]() {
        while (running) {
            ml.check_timeouts();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    // Thread 4: Query membership and random k
    std::thread t4([&]() {
        while (running) {
            auto k_nodes = ml.get_random_k_members(2);
            auto list = ml.get_membership_list();
            auto mem_table = ml.list_mem();
            (void)k_nodes;
            (void)list;
            (void)mem_table;
            std::this_thread::sleep_for(std::chrono::milliseconds(3));
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    running = false;

    t1.join();
    t2.join();
    t3.join();
    t4.join();

    std::cout << "  -> Passed multi-threaded stress test." << std::endl;
}

int main() {
    std::cout << "==================================================" << std::endl;
    std::cout << "Starting Node & MembershipList Unit Tests" << std::endl;
    std::cout << "==================================================" << std::endl;

    test_node_id_and_key();
    test_encode_decode();
    test_unordered_map_membership();
    test_gossip_heartbeat_advancement();
    test_gossip_failure_detection();
    test_suspicion_state_transitions();
    test_suspicion_refutation();
    test_suspicion_peer_refutation();
    test_random_k_members();
    test_voluntary_leave_and_rejoin();
    test_drop_rate_simulation();
    test_cli_helpers();
    test_thread_safety();

    std::cout << "==================================================" << std::endl;
    std::cout << "ALL TESTS PASSED SUCCESSFULLY!" << std::endl;
    std::cout << "==================================================" << std::endl;
    return 0;
}

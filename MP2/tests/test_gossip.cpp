#include "gossip.hpp"
#include <cassert>
#include <iostream>
#include <fstream>
#include <sstream>
#include <thread>
#include <chrono>
#include <vector>
#include <memory>

extern std::string INTRODUCER_IP;
extern std::string INTRODUCER_PORT;

struct MachineConfig {
    int id{1};
    std::string ip{"127.0.0.1"};
    std::string port{"9080"};
};

static std::vector<MachineConfig> g_machines;

std::vector<MachineConfig> load_machines(const std::string& filename = "machines-remote.txt") {
    std::vector<MachineConfig> machines;
    std::ifstream file(filename);
    if (file.is_open()) {
        std::string line;
        while (std::getline(file, line)) {
            if (line.empty() || line[0] == '#') continue;
            for (char& c : line) {
                if (c == ',' || c == '\t') c = ' ';
            }
            std::istringstream iss(line);
            MachineConfig mc;
            if (iss >> mc.id >> mc.ip >> mc.port) {
                machines.push_back(mc);
            } else {
                iss.clear();
                iss.str(line);
                if (iss >> mc.ip >> mc.port) {
                    mc.id = (int)machines.size() + 1;
                    machines.push_back(mc);
                }
            }
        }
        file.close();
        std::cout << "[CONFIG] Loaded " << machines.size() << " machines from " << filename << std::endl;
    } else {
        std::cout << "[CONFIG] " << filename << " not found, using default local cluster (127.0.0.1:9080-9083)" << std::endl;
    }

    while (machines.size() < 4) {
        int next_id = (int)machines.size() + 1;
        machines.push_back({next_id, "127.0.0.1", std::to_string(9080 + next_id - 1)});
    }

    return machines;
}

void sleep_ms(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

void test_single_node_lifecycle() {
    std::cout << "[TEST 1] Single Node Lifecycle (Start & Stop)..." << std::endl;
    GossipEngine node0(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    node0.start();
    assert(node0.is_running == true);
    sleep_ms(300);
    node0.stop();
    assert(node0.is_running == false);
    std::cout << "  -> Passed: Single node started and stopped cleanly.\n" << std::endl;
    sleep_ms(100);
}

void test_two_nodes_join_and_gossip() {
    std::cout << "[TEST 2] Two Nodes Join and Gossip Convergence..." << std::endl;
    // Introducer
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.start();
    sleep_ms(100);

    // Peer 1 joins Introducer
    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    peer1.start();

    // Wait for mutual discovery through gossip
    std::cout << "  Waiting for nodes to discover each other..." << std::endl;
    bool converged = false;
    for (int i = 0; i < 20; ++i) {
        sleep_ms(150);
        if (intro.member_list.size() >= 2 && peer1.member_list.size() >= 2) {
            converged = true;
            break;
        }
    }
    assert(converged);
    assert(intro.member_list.has_node(peer1.member_list.get_self().get_key()));
    assert(peer1.member_list.has_node(intro.member_list.get_self().get_key()));

    // Verify heartbeats advance
    sleep_ms(500);
    assert(intro.member_list.get_self().heartbeat > 0);
    assert(peer1.member_list.get_self().heartbeat > 0);

    peer1.stop();
    intro.stop();
    std::cout << "  -> Passed: 2 nodes converged and gossiped heartbeats.\n" << std::endl;
    sleep_ms(100);
}

void test_multi_node_convergence() {
    std::cout << "[TEST 3] Multi-Node Network Convergence (4 Nodes)..." << std::endl;
    // 1 Introducer + 3 Peers
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.start();
    sleep_ms(50);

    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    peer1.start();
    sleep_ms(50);

    GossipEngine peer2(g_machines[2].ip, std::stoi(g_machines[2].port), g_machines[2].id);
    peer2.start();
    sleep_ms(50);

    GossipEngine peer3(g_machines[3].ip, std::stoi(g_machines[3].port), g_machines[3].id);
    peer3.start();

    // Wait up to 3 seconds for full cluster convergence
    std::cout << "  Waiting for all 4 nodes to converge..." << std::endl;
    bool all_converged = false;
    for (int t = 0; t < 30; ++t) {
        sleep_ms(100);
        if (intro.member_list.size() == 4 &&
            peer1.member_list.size() == 4 &&
            peer2.member_list.size() == 4 &&
            peer3.member_list.size() == 4) {
            all_converged = true;
            break;
        }
    }
    assert(all_converged);

    std::cout << "  Membership list at Introducer (" << g_machines[0].port << "):\n"
              << intro.member_list.list_mem() << std::endl;

    peer3.stop();
    peer2.stop();
    peer1.stop();
    intro.stop();
    std::cout << "  -> Passed: 4-node cluster reached complete convergence.\n" << std::endl;
    sleep_ms(100);
}

void test_voluntary_leave() {
    std::cout << "[TEST 4] Voluntary Leave Protocol..." << std::endl;
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.start();
    sleep_ms(50);

    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    peer1.start();

    // Wait for mutual discovery
    for (int i = 0; i < 20; ++i) {
        sleep_ms(100);
        if (intro.member_list.size() >= 2 && peer1.member_list.size() >= 2) break;
    }
    assert(intro.member_list.size() >= 2);
    assert(peer1.member_list.size() >= 2);

    std::cout << "  Peer 1 calling leave()..." << std::endl;
    peer1.leave();

    // Give Introducer a moment to process the leave message
    sleep_ms(400);

    // Verify Peer 1 is recorded as LEFT on Introducer
    auto list = intro.member_list.get_membership_list();
    bool peer1_left = false;
    for (const auto& m : list) {
        if (m.port == g_machines[1].port && m.ip == g_machines[1].ip) {
            if (m.status == NodeStatus::LEFT) {
                peer1_left = true;
            }
        }
    }
    assert(peer1_left);

    intro.stop();
    std::cout << "  -> Passed: Voluntary leave cleanly notified and updated.\n" << std::endl;
    sleep_ms(100);
}

void test_crash_failure_detection() {
    std::cout << "[TEST 5] Crash Failure Detection (<= 3s Completeness)..." << std::endl;
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.start();
    sleep_ms(50);

    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    peer1.start();

    // Wait for mutual discovery
    for (int i = 0; i < 20; ++i) {
        sleep_ms(100);
        if (intro.member_list.size() >= 2 && peer1.member_list.size() >= 2) break;
    }
    assert(intro.member_list.size() >= 2);

    std::cout << "  Simulating crash on Peer 1 (stop without leave)..." << std::endl;
    auto crash_time = std::chrono::steady_clock::now();
    peer1.stop(); // simulate abrupt crash

    // Wait for failure detection (T_FAILED is 1.5s, must be detected within 3.0s)
    bool detected_failed = false;
    double detection_sec = 0.0;
    for (int i = 0; i < 35; ++i) {
        sleep_ms(100);
        auto now = std::chrono::steady_clock::now();
        detection_sec = std::chrono::duration<double>(now - crash_time).count();

        auto list = intro.member_list.get_membership_list();
        for (const auto& m : list) {
            if (m.port == g_machines[1].port && m.ip == g_machines[1].ip && m.status == NodeStatus::FAILED) {
                detected_failed = true;
                break;
            }
        }
        if (detected_failed) break;
    }

    assert(detected_failed);
    assert(detection_sec <= 3.0); // Must satisfy MP2 <= 3s requirement!
    std::cout << "  Peer 1 crash detected in " << detection_sec << " seconds (<= 3s bound satisfied)!" << std::endl;

    intro.stop();
    std::cout << "  -> Passed: Crash failure detected accurately within time bound.\n" << std::endl;
    sleep_ms(100);
}

void test_rejoin_after_failure() {
    std::cout << "[TEST 6] Rejoin After Failure (Newer Timestamp)..." << std::endl;
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.start();
    sleep_ms(50);

    // Peer 1 starts
    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    uint64_t initial_ts = peer1.member_list.get_self().timestamp;
    peer1.start();

    // Wait for mutual discovery
    for (int i = 0; i < 20; ++i) {
        sleep_ms(100);
        if (intro.member_list.size() >= 2 && peer1.member_list.size() >= 2) break;
    }
    assert(intro.member_list.size() >= 2);
    assert(peer1.member_list.size() >= 2);

    // Stop peer1
    peer1.stop();

    // Wait until intro marks peer1 as FAILED
    for (int i = 0; i < 25; ++i) {
        sleep_ms(100);
        auto list = intro.member_list.get_membership_list();
        bool failed = false;
        for (const auto& m : list) {
            if (m.port == g_machines[1].port && m.ip == g_machines[1].ip && m.status == NodeStatus::FAILED) failed = true;
        }
        if (failed) break;
    }

    sleep_ms(200);
    std::cout << "  Peer 1 rejoining with newer timestamp..." << std::endl;
    // New incarnation / process restart with naturally higher timestamp
    GossipEngine peer1_rejoin(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    uint64_t rejoin_ts = peer1_rejoin.member_list.get_self().timestamp;
    assert(rejoin_ts >= initial_ts);
    peer1_rejoin.start();

    // Wait for Intro to update Peer 1 to ALIVE with new timestamp
    bool rejoined = false;
    for (int i = 0; i < 20; ++i) {
        sleep_ms(100);
        auto list = intro.member_list.get_membership_list();
        for (const auto& m : list) {
            if (m.port == g_machines[1].port && m.ip == g_machines[1].ip && m.timestamp >= rejoin_ts && m.status == NodeStatus::ALIVE) {
                rejoined = true;
                break;
            }
        }
        if (rejoined) break;
    }
    assert(rejoined);

    peer1_rejoin.stop();
    intro.stop();
    std::cout << "  -> Passed: Rejoined peer successfully recognized as ALIVE with new timestamp.\n" << std::endl;
    sleep_ms(100);
}

void test_suspicion_mode_integration() {
    std::cout << "[TEST 7] Suspicion Mode Integration (GOSSIP_S)..." << std::endl;
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.member_list.set_protocol_mode(ProtocolMode::GOSSIP_S);
    intro.start();
    sleep_ms(50);

    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    peer1.member_list.set_protocol_mode(ProtocolMode::GOSSIP_S);
    peer1.start();

    // Wait for discovery
    for (int i = 0; i < 20; ++i) {
        sleep_ms(100);
        if (intro.member_list.size() >= 2 && peer1.member_list.size() >= 2) break;
    }
    assert(intro.member_list.size() >= 2);

    // Stop peer1 without leave (crash simulation)
    std::cout << "  Peer 1 stopped in GOSSIP_S mode. Checking SUSPECTED transition..." << std::endl;
    peer1.stop();

    // In GOSSIP_S, after 1.5s peer1 should be marked SUSPECTED
    bool suspected = false;
    for (int i = 0; i < 25; ++i) {
        sleep_ms(100);
        auto list = intro.member_list.get_membership_list();
        for (const auto& m : list) {
            if (m.port == g_machines[1].port && m.ip == g_machines[1].ip && m.status == NodeStatus::SUSPECTED) {
                suspected = true;
                break;
            }
        }
        if (suspected) break;
    }
    assert(suspected);
    std::cout << "  Peer 1 correctly transitioned to SUSPECTED status!" << std::endl;

    // After another 1.5s (T_SUSPECT), it will transition to FAILED
    bool failed = false;
    for (int i = 0; i < 25; ++i) {
        sleep_ms(100);
        auto list = intro.member_list.get_membership_list();
        for (const auto& m : list) {
            if (m.port == g_machines[1].port && m.ip == g_machines[1].ip && m.status == NodeStatus::FAILED) {
                failed = true;
                break;
            }
        }
        if (failed) break;
    }
    assert(failed);
    std::cout << "  Peer 1 expired suspicion timer and transitioned to FAILED!" << std::endl;

    intro.stop();
    std::cout << "  -> Passed: Gossip+S state progression (ALIVE -> SUSPECTED -> FAILED).\n" << std::endl;
}

void test_mode_propagation() {
    std::cout << "[TEST 8] Dynamic Mode Propagation Across Cluster..." << std::endl;
    GossipEngine intro(g_machines[0].ip, std::stoi(g_machines[0].port), g_machines[0].id);
    intro.start();
    sleep_ms(50);

    GossipEngine peer1(g_machines[1].ip, std::stoi(g_machines[1].port), g_machines[1].id);
    peer1.start();
    sleep_ms(300);

    assert(intro.member_list.get_protocol_mode() == ProtocolMode::GOSSIP);
    assert(peer1.member_list.get_protocol_mode() == ProtocolMode::GOSSIP);

    // Switch mode on Intro only
    std::cout << "  Switching mode to suspect on Intro only..." << std::endl;
    intro.switch_mode("suspect");
    assert(intro.member_list.get_protocol_mode() == ProtocolMode::GOSSIP_S);

    // Wait for Peer 1 to automatically synchronize
    bool peer1_switched = false;
    for (int i = 0; i < 25; ++i) {
        sleep_ms(100);
        if (peer1.member_list.get_protocol_mode() == ProtocolMode::GOSSIP_S) {
            peer1_switched = true;
            break;
        }
    }
    assert(peer1_switched);
    std::cout << "  Peer 1 automatically adopted GOSSIP_S from network gossip!" << std::endl;

    // Switch back to nosuspect on Peer 1 only
    std::cout << "  Switching back to nosuspect on Peer 1 only..." << std::endl;
    peer1.switch_mode("nosuspect");
    assert(peer1.member_list.get_protocol_mode() == ProtocolMode::GOSSIP);

    // Wait for Intro to automatically synchronize
    bool intro_switched = false;
    for (int i = 0; i < 25; ++i) {
        sleep_ms(100);
        if (intro.member_list.get_protocol_mode() == ProtocolMode::GOSSIP) {
            intro_switched = true;
            break;
        }
    }
    assert(intro_switched);
    std::cout << "  Intro automatically adopted GOSSIP from network gossip!" << std::endl;

    peer1.stop();
    intro.stop();
    std::cout << "  -> Passed: Two-way dynamic mode propagation verified.\n" << std::endl;
}

int main() {
    std::cout << "==================================================" << std::endl;
    std::cout << "Starting GossipEngine Multi-Node Integration Tests" << std::endl;
    std::cout << "==================================================" << std::endl;

    g_machines = load_machines("machines-remote.txt");
    INTRODUCER_IP = g_machines[0].ip;
    INTRODUCER_PORT = g_machines[0].port;
    std::cout << "[CONFIG] Introducer set to " << INTRODUCER_IP << ":" << INTRODUCER_PORT << "\n" << std::endl;

    test_single_node_lifecycle();
    test_two_nodes_join_and_gossip();
    test_multi_node_convergence();
    test_voluntary_leave();
    test_crash_failure_detection();
    test_rejoin_after_failure();
    test_suspicion_mode_integration();
    test_mode_propagation();

    std::cout << "==================================================" << std::endl;
    std::cout << "ALL GOSSIP INTEGRATION TESTS PASSED SUCCESSFULLY!" << std::endl;
    std::cout << "==================================================" << std::endl;
    return 0;
}

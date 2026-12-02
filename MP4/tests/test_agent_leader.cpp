// Unit tests for RainStormAgent, RainStormLeader, AuditLogger, and TCP framing.
// Spins up 2 localhost RainStormAgents and 1 RainStormLeader, then verifies:
//   1) ISO timestamp & AuditLogger file creation
//   2) Round-robin task spawning across VMs + list_tasks tracking
//   3) Abrupt kill_task via SIGKILL
//   4) terminate_run cleans up all remaining processes

#include <chrono>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include <rs_agent.hpp>
#include <rs_common.hpp>
#include <rs_leader.hpp>
#include "test_util.hpp"

TEST(audit_logger_writes_iso_timestamp) {
    std::string log_path = tu::tmp_dir("audit") + "/leader_test.log";
    {
        rs::AuditLogger logger(log_path);
        logger.log("START_RUN test_app");
    }

    std::ifstream ifs(log_path);
    CHECK(ifs.is_open());
    std::string line;
    std::getline(ifs, line);
    // Expected format: [YYYY-MM-DDTHH:MM:SS.mmm] START_RUN test_app
    CHECK(line.find("START_RUN test_app") != std::string::npos);
    CHECK(line.size() > 25);
    CHECK(line[0] == '[');
    CHECK(line[11] == 'T');
}

TEST(leader_spawns_lists_kills_and_terminates_tasks) {
    // Start 2 local agents on ephemeral ports (0 = OS assigns free port).
    rs::RainStormAgent agent1(1);
    rs::RainStormAgent agent2(2);
    int p1 = agent1.start(0);
    int p2 = agent2.start(0);
    CHECK(p1 > 0);
    CHECK(p2 > 0);

    std::vector<rs::VMEndpoint> vms = {
        {1, "127.0.0.1", p1},
        {2, "127.0.0.1", p2}
    };
    std::string leader_log = tu::tmp_dir("leader") + "/leader.log";
    rs::RainStormLeader leader(vms, leader_log);

    // Spawn 2 real processes (/bin/sleep 30) and verify round-robin placement.
    rs::TaskInfo t1, t2;
    CHECK(leader.spawn_task(1, "s1_t0", "/bin/sleep", {"30"}, "op_sleep", "30", "audit1.log", 0, false, false, &t1));
    CHECK(leader.spawn_task(1, "s1_t1", "/bin/sleep", {"30"}, "op_sleep", "30", "audit2.log", 0, false, false, &t2));

    CHECK_EQ(t1.vm_id, 1);
    CHECK_EQ(t2.vm_id, 2);
    CHECK(agent1.is_process_alive(t1.pid));
    CHECK(agent2.is_process_alive(t2.pid));
    CHECK_EQ(leader.get_tasks().size(), static_cast<size_t>(2));

    // Kill task 1 abruptly via Leader::kill_task (SIGKILL).
    CHECK(leader.kill_task(t1.vm_id, t1.pid));
    CHECK(!agent1.is_process_alive(t1.pid));
    CHECK_EQ(leader.get_tasks().size(), static_cast<size_t>(1));

    // Terminate the remaining run and verify task 2 is also killed.
    leader.terminate_run();
    CHECK(!agent2.is_process_alive(t2.pid));
    CHECK_EQ(leader.get_tasks().size(), static_cast<size_t>(0));
}

int main(int argc, char **argv) {
    return tu::run_all("agent_leader", argc, argv);
}

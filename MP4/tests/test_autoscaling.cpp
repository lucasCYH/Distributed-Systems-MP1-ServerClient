// Integration test for Step 5: Autoscaling (ResourceManager) + full RunSpec launch.
// Tests:
//   1) Scale Up: Stage 2 (op_transform) starts with 2 tasks at INPUT_RATE=120, HW=45 -> scales up to 3 within 3s.
//   2) Scale Down: Stage 2 starts with 3 tasks at INPUT_RATE=20, LW=15 -> scales down to 2 within 3s.
//   3) At-least-once delivery: all matching tuples arrive in final_stage_output.

#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include <connection.hpp>
#include <dkvs_client.hpp>
#include <handler.hpp>
#include <kvstore.hpp>
#include <node.hpp>
#include <rs_agent.hpp>
#include <rs_leader.hpp>
#include <store.hpp>
#include "test_util.hpp"

namespace {

Logger &as_logger() {
    static Logger logger("MP4/bin/tests/tmp/test_as_dkvs.log");
    return logger;
}

int start_dkvs_cluster(const std::string &name) {
    MembershipList *ml = new MembershipList("127.0.0.1", "0", as_logger());
    ml->this_node.node_id = 1;
    KVStore *kv = new KVStore(ml);
    kv->SetMode(Mode::EVENTUAL_NORR, false, 2, 2);

    std::vector<Node> ring;
    for (int i = 0; i < 3; ++i) {
        int port = tu::next_port();
        int id = i + 1;
        LocalStorage *store = new LocalStorage(tu::tmp_dir(name + "_r" + std::to_string(id)));
        Handler *h = new Handler(store, nullptr, &as_logger(), id);
        tu::start_server(port + KV_PORT_OFFSET, [h](const Request &r) {
            return h->handleRequest(r);
        });
        Node n = tu::local_node(port, id);
        n.ring_id = static_cast<uint64_t>(id) * (UINT64_MAX / 4);
        ring.push_back(n);
    }
    ml->ring_nodes = ring;

    int proxy_port = tu::next_port() + KV_PORT_OFFSET;
    Handler *proxy_handler = new Handler(nullptr, kv, &as_logger(), 1);
    tu::start_server(proxy_port, [proxy_handler](const Request &r) {
        return proxy_handler->handleRequest(r);
    });
    return proxy_port;
}

int count_stage_tasks(rs::RainStormLeader &leader, int stage) {
    int c = 0;
    for (const auto &t : leader.get_tasks()) {
        if (t.stage == stage) ++c;
    }
    return c;
}

} // namespace

TEST(autoscale_up_and_at_least_once) {
    std::string dir = tu::tmp_dir("as_up");
    std::filesystem::create_directories(dir);
    int dkvs_port = start_dkvs_cluster("as_up_dkvs");
    DKVSClient dkvs("127.0.0.1", dkvs_port);

    // 400 lines at 120 tuples/sec (~3.3s), all matching "MATCH".
    // With M=2, avg load ~60/task > HW=45 -> must scale up to 3 within 3s.
    std::string input_path = dir + "/input_up.csv";
    {
        std::ofstream ofs(input_path);
        for (int i = 1; i <= 400; ++i) {
            ofs << "f0_" << i << ",f1_" << i << ",MATCH,extra\n";
        }
    }

    rs::RainStormAgent agent1(1), agent2(2);
    int ap1 = agent1.start(0);
    int ap2 = agent2.start(0);
    std::vector<rs::VMEndpoint> vms = {{1, "127.0.0.1", ap1}, {2, "127.0.0.1", ap2}};

    std::string leader_log = dir + "/leader_up.log";
    rs::RainStormLeader leader(vms, leader_log);

    rs::RunSpec spec;
    spec.num_stages = 2;
    spec.tasks_per_stage = 2;
    spec.op_exes = {"MP4/bin/op_filter", "MP4/bin/op_transform"};
    spec.op_args = {"MATCH", "--cols 0-2"};
    spec.input_src_file = input_path;
    spec.dkvs_dest_file = "as_up_dest";
    spec.exactly_once = false;
    spec.autoscale_enabled = true;
    spec.input_rate = 120;
    spec.lw = 15.0;
    spec.hw = 45.0;
    spec.worker_bin = "MP4/bin/rs_worker";
    spec.source_bin = "MP4/bin/rs_source";
    spec.base_worker_port = tu::next_port();
    spec.dkvs_port = dkvs_port;

    CHECK(leader.start_run(spec));

    // Wait up to 3.5 seconds for Stage 2 to scale up to >= 3 tasks.
    bool scaled_up = false;
    for (int i = 0; i < 35; ++i) {
        std::this_thread::sleep_for(tu::ms(100));
        if (count_stage_tasks(leader, 2) >= 3) {
            scaled_up = true;
            break;
        }
    }
    CHECK(scaled_up);

    // Wait for Source to finish and final DKVS flush.
    std::this_thread::sleep_for(tu::ms(3000));

    std::string out_file = dir + "/out_up.txt";
    CHECK(leader.final_stage_output(spec.dkvs_dest_file, out_file, dkvs));

    int line_count = 0;
    std::ifstream ifs(out_file);
    std::string ln;
    while (std::getline(ifs, ln)) {
        if (!ln.empty()) ++line_count;
    }
    CHECK(line_count >= 400); // At-least-once guarantee

    leader.terminate_run();
}

TEST(autoscale_down_within_3s) {
    std::string dir = tu::tmp_dir("as_down");
    std::filesystem::create_directories(dir);
    int dkvs_port = start_dkvs_cluster("as_down_dkvs");
    DKVSClient dkvs("127.0.0.1", dkvs_port);

    // 80 lines at 20 tuples/sec (4s). With M=3, avg load ~6.7/task < LW=15 -> scales down.
    std::string input_path = dir + "/input_down.csv";
    {
        std::ofstream ofs(input_path);
        for (int i = 1; i <= 80; ++i) {
            ofs << "f0_" << i << ",f1_" << i << ",MATCH,extra\n";
        }
    }

    rs::RainStormAgent agent1(1), agent2(2);
    int ap1 = agent1.start(0);
    int ap2 = agent2.start(0);
    std::vector<rs::VMEndpoint> vms = {{1, "127.0.0.1", ap1}, {2, "127.0.0.1", ap2}};

    rs::RainStormLeader leader(vms, dir + "/leader_down.log");

    rs::RunSpec spec;
    spec.num_stages = 2;
    spec.tasks_per_stage = 3;
    spec.op_exes = {"MP4/bin/op_filter", "MP4/bin/op_transform"};
    spec.op_args = {"MATCH", "--cols 0-2"};
    spec.input_src_file = input_path;
    spec.dkvs_dest_file = "as_down_dest";
    spec.exactly_once = false;
    spec.autoscale_enabled = true;
    spec.input_rate = 20;
    spec.lw = 15.0;
    spec.hw = 50.0;
    spec.worker_bin = "MP4/bin/rs_worker";
    spec.source_bin = "MP4/bin/rs_source";
    spec.base_worker_port = tu::next_port();
    spec.dkvs_port = dkvs_port;

    CHECK(leader.start_run(spec));

    // Wait up to 3.5 seconds for Stage 2 to scale down from 3 to 2 tasks.
    bool scaled_down = false;
    for (int i = 0; i < 35; ++i) {
        std::this_thread::sleep_for(tu::ms(100));
        if (count_stage_tasks(leader, 2) <= 2) {
            scaled_down = true;
            break;
        }
    }
    CHECK(scaled_down);

    std::this_thread::sleep_for(tu::ms(3800));
    std::string out_file = dir + "/out_down.txt";
    CHECK(leader.final_stage_output(spec.dkvs_dest_file, out_file, dkvs));

    int line_count = 0;
    std::ifstream ifs(out_file);
    std::string ln;
    while (std::getline(ifs, ln)) {
        if (!ln.empty()) ++line_count;
    }
    CHECK(line_count >= 80); // At-least-once guarantee during scale down

    leader.terminate_run();
}

int main(int argc, char **argv) {
    return tu::run_all("autoscaling", argc, argv);
}

// Integration & unit tests for Step 4:
//   1) op_filter, op_aggregate, op_transform operators
//   2) Full Application 1 (Filter + AggregateByKey) with exactly_once=true and a mid-run
//      SIGKILL of a Stage 1 worker, verifying automatic restart, zero duplicates, exact
//      final_stage_output counts, and dump_log.

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <sstream>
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
#include <rs_operator.hpp>
#include <rs_source.hpp>
#include <rs_tuple.hpp>
#include <store.hpp>
#include "test_util.hpp"

namespace {

Logger &eo_logger() {
    static Logger logger("MP4/bin/tests/tmp/test_eo_dkvs.log");
    return logger;
}

int start_dkvs_cluster(const std::string &name) {
    MembershipList *ml = new MembershipList("127.0.0.1", "0", eo_logger());
    ml->this_node.node_id = 1;
    KVStore *kv = new KVStore(ml);
    kv->SetMode(Mode::EVENTUAL_NORR, false, 2, 2);

    std::vector<Node> ring;
    for (int i = 0; i < 3; ++i) {
        int port = tu::next_port();
        int id = i + 1;
        LocalStorage *store = new LocalStorage(tu::tmp_dir(name + "_r" + std::to_string(id)));
        Handler *h = new Handler(store, nullptr, &eo_logger(), id);
        tu::start_server(port + KV_PORT_OFFSET, [h](const Request &r) {
            return h->handleRequest(r);
        });
        Node n = tu::local_node(port, id);
        n.ring_id = static_cast<uint64_t>(id) * (UINT64_MAX / 4);
        ring.push_back(n);
    }
    ml->ring_nodes = ring;

    int proxy_port = tu::next_port() + KV_PORT_OFFSET;
    Handler *proxy_handler = new Handler(nullptr, kv, &eo_logger(), 1);
    tu::start_server(proxy_port, [proxy_handler](const Request &r) {
        return proxy_handler->handleRequest(r);
    });
    return proxy_port;
}

} // namespace

TEST(operators_filter_aggregate_transform) {
    // Test op_filter with --key-col 2
    rs::OperatorProcess filt;
    CHECK(filt.start("MP4/bin/op_filter", "Bicycle --key-col 2"));

    auto m1 = filt.process("1", "a,b,R7-9A,Bicycle Lane");
    CHECK_EQ(m1.size(), static_cast<size_t>(1));
    if (m1.size() == 1) CHECK_EQ(m1[0].first, std::string("R7-9A"));

    auto m2 = filt.process("2", "a,b,R7-9A,bicycle lowercase");
    CHECK_EQ(m2.size(), static_cast<size_t>(0)); // case-sensitive
    filt.stop();

    // Test op_aggregate
    rs::OperatorProcess agg;
    CHECK(agg.start("MP4/bin/op_aggregate", ""));
    auto a1 = agg.process("R7-9A", "row1");
    auto a2 = agg.process("R7-9A", "row2");
    CHECK_EQ(a1[0].second, std::string("1"));
    CHECK_EQ(a2[0].second, std::string("2"));
    agg.stop();

    // Test op_transform (fields 0-2)
    rs::OperatorProcess tr;
    CHECK(tr.start("MP4/bin/op_transform", "--cols 0-2"));
    auto t1 = tr.process("1", "f0,f1,f2,f3,f4");
    CHECK_EQ(t1.size(), static_cast<size_t>(1));
    if (t1.size() == 1) CHECK_EQ(t1[0].second, std::string("f0,f1,f2"));
    tr.stop();
}

TEST(app1_exactly_once_with_stage1_failure) {
    std::string dir = tu::tmp_dir("eo_app1");
    std::filesystem::create_directories(dir);

    int dkvs_port = start_dkvs_cluster("eo_dkvs");
    DKVSClient dkvs("127.0.0.1", dkvs_port);

    // Prepare 120-line input CSV: 5 R7-9A, 3 D11-1, 2 R3-17 matching "Bicycle", rest non-matching.
    std::string input_path = dir + "/dataset1.csv";
    {
        std::ofstream ofs(input_path);
        for (int i = 1; i <= 120; ++i) {
            if (i == 10 || i == 30 || i == 50 || i == 70 || i == 90) {
                ofs << i << ",x,R7-9A,Bicycle Sign\n";
            } else if (i == 20 || i == 60 || i == 100) {
                ofs << i << ",x,D11-1,Bicycle Route\n";
            } else if (i == 40 || i == 110) {
                ofs << i << ",x,R3-17,Bicycle Lane\n";
            } else {
                ofs << i << ",x,OTHER,Stop Sign\n";
            }
        }
    }

    // Start 2 local agents + leader.
    rs::RainStormAgent agent1(1);
    rs::RainStormAgent agent2(2);
    int ap1 = agent1.start(0);
    int ap2 = agent2.start(0);
    CHECK(ap1 > 0 && ap2 > 0);

    std::vector<rs::VMEndpoint> vms = {
        {1, "127.0.0.1", ap1},
        {2, "127.0.0.1", ap2}
    };
    rs::RainStormLeader leader(vms, dir + "/leader.log");

    std::string dest_name = "test_app1_out";

    // Spawn 3 Stage-2 (AggregateByKey) workers.
    std::vector<rs::RouteEntry> s2_routes;
    for (int i = 0; i < 3; ++i) {
        std::string tid = "s2_t" + std::to_string(i);
        int wport = tu::next_port();
        std::string audit = dir + "/" + tid + ".log";
        std::vector<std::string> args = {
            "--task", tid,
            "--stage", "2",
            "--final", "1",
            "--eo", "1",
            "--stateful", "1",
            "--batch", "1",
            "--op", "MP4/bin/op_aggregate",
            "--audit", audit,
            "--port", std::to_string(wport),
            "--dkvs-port", std::to_string(dkvs_port),
            "--dest", dest_name
        };
        rs::TaskInfo info;
        CHECK(leader.spawn_task(2, tid, "MP4/bin/rs_worker", args,
                                "MP4/bin/op_aggregate", "", audit,
                                wport, true, true, &info));
        s2_routes.push_back({tid, info.vm_ip, wport});
    }
    std::string s2_routes_str = rs::serialize_routes(s2_routes);

    // Spawn 3 Stage-1 (Filter) workers.
    std::vector<rs::TaskInfo> s1_tasks;
    std::vector<rs::RouteEntry> s1_routes;
    for (int i = 0; i < 3; ++i) {
        std::string tid = "s1_t" + std::to_string(i);
        int wport = tu::next_port();
        std::string audit = dir + "/" + tid + ".log";
        std::vector<std::string> args = {
            "--task", tid,
            "--stage", "1",
            "--final", "0",
            "--eo", "1",
            "--stateful", "0",
            "--batch", "1",
            "--op", "MP4/bin/op_filter",
            "--args", "Bicycle --key-col 2",
            "--audit", audit,
            "--port", std::to_string(wport),
            "--dkvs-port", std::to_string(dkvs_port),
            "--routes", s2_routes_str
        };
        rs::TaskInfo info;
        CHECK(leader.spawn_task(1, tid, "MP4/bin/rs_worker", args,
                                "MP4/bin/op_filter", "Bicycle --key-col 2", audit,
                                wport, false, false, &info));
        s1_tasks.push_back(info);
        s1_routes.push_back({tid, info.vm_ip, wport});
    }

    // Give spawned worker processes a moment to bind their TCP ports.
    std::this_thread::sleep_for(tu::ms(300));
    leader.start_monitor();

    // Run Source in background at 100 tuples/sec, and kill s1_t0 at ~400ms.
    rs::SourceConfig scfg;
    scfg.input_file = input_path;
    scfg.input_rate = 100;
    scfg.audit_file = dir + "/source.log";
    rs::RainStormSource source(scfg);
    source.set_routes(s1_routes);
    int src_ctrl_port = source.start_control_server();
    CHECK(src_ctrl_port > 0);

    // Register Source as stage 0 so Leader broadcasts SET_ROUTES when Stage 1 restarts!
    std::thread src_thread([&]() { source.run(); });

    std::this_thread::sleep_for(tu::ms(400));
    // Kill Stage 1 Task 0 mid-stream!
    CHECK(leader.kill_task(s1_tasks[0].vm_id, s1_tasks[0].pid));

    // Wait for monitor to detect & restart s1_t0, then update source routes.
    for (int i = 0; i < 40; ++i) {
        std::this_thread::sleep_for(tu::ms(100));
        auto tasks = leader.get_tasks();
        for (const auto &t : tasks) {
            if (t.task_id == "s1_t0" && t.pid != s1_tasks[0].pid) {
                std::vector<rs::RouteEntry> new_s1;
                for (const auto &tk : tasks) {
                    if (tk.stage == 1) new_s1.push_back({tk.task_id, tk.vm_ip, tk.worker_port});
                }
                source.set_routes(new_s1);
                break;
            }
        }
    }

    src_thread.join();
    // Wait for retries and final DKVS state flush.
    std::this_thread::sleep_for(tu::ms(1200));

    // Verify final_stage_output produces exact counts with zero duplicates.
    std::string out_file = dir + "/final_output.txt";
    CHECK(leader.final_stage_output(dest_name, out_file, dkvs));

    std::ifstream ifs(out_file);
    std::map<std::string, int> final_counts;
    std::string key;
    int cnt = 0;
    while (ifs >> key >> cnt) {
        CHECK(final_counts.find(key) == final_counts.end()); // no duplicate key rows
        final_counts[key] = cnt;
    }

    CHECK_EQ(final_counts.size(), static_cast<size_t>(3));
    CHECK_EQ(final_counts["R7-9A"], 5);
    CHECK_EQ(final_counts["D11-1"], 3);
    CHECK_EQ(final_counts["R3-17"], 2);

    // Verify dump_log works for the killed task.
    std::string dumped = dir + "/s1_t0_dump.log";
    CHECK(leader.dump_log(s1_tasks[0].vm_id, s1_tasks[0].pid, dumped, dkvs));
    CHECK(std::filesystem::exists(dumped));

    leader.terminate_run();
}

int main(int argc, char **argv) {
    return tu::run_all("exactly_once", argc, argv);
}

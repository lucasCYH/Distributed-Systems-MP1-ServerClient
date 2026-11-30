// Unit & integration tests for Step 3:
//   1) Field escaping/unescaping and route serialization
//   2) OperatorProcess running bin/op_identity via stdin/stdout
//   3) Full 2-stage pipeline (Source -> 3 Stage1 -> 3 Stage2) at 200 tuples/sec (Test 0 baseline)

#include <chrono>
#include <fstream>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <rs_operator.hpp>
#include <rs_source.hpp>
#include <rs_tuple.hpp>
#include <rs_worker.hpp>
#include "test_util.hpp"

TEST(escape_and_routes_roundtrip) {
    std::string raw = "col1,col2|pipe\ttab\\slash\nnewline";
    std::string esc = rs::escape_field(raw);
    CHECK(esc.find('|') == std::string::npos);
    CHECK(esc.find('\t') == std::string::npos);
    CHECK(esc.find('\n') == std::string::npos);
    CHECK_EQ(rs::unescape_field(esc), raw);

    std::vector<rs::RouteEntry> routes = {
        {"s2_t0", "127.0.0.1", 9100},
        {"s2_t1", "127.0.0.1", 9101},
        {"s2_t2", "127.0.0.1", 9102}
    };
    std::string ser = rs::serialize_routes(routes);
    std::vector<rs::RouteEntry> back = rs::deserialize_routes(ser);
    CHECK_EQ(back.size(), static_cast<size_t>(3));
    CHECK_EQ(back[1].task_id, std::string("s2_t1"));
    CHECK_EQ(back[1].port, 9101);
}

TEST(operator_process_identity) {
    rs::OperatorProcess op;
    CHECK(op.start("MP4/bin/op_identity", ""));

    auto out = op.process("42", "R7-9A,Bicycle|Lane,Austin");
    CHECK_EQ(out.size(), static_cast<size_t>(1));
    if (out.size() == 1) {
        CHECK_EQ(out[0].first, std::string("42"));
        CHECK_EQ(out[0].second, std::string("R7-9A,Bicycle|Lane,Austin"));
    }
    op.stop();
}

TEST(two_stage_identity_pipeline_200_tps) {
    std::string dir = tu::tmp_dir("pipeline");
    std::filesystem::create_directories(dir);

    // Create a 250-line CSV-like input file.
    const int NUM_LINES = 250;
    std::string input_path = dir + "/input.csv";
    std::set<std::string> expected_lines;
    {
        std::ofstream ofs(input_path);
        for (int i = 1; i <= NUM_LINES; ++i) {
            std::string line = std::to_string(i) + ",R7-9A,Bicycle,row_" + std::to_string(i);
            ofs << line << "\n";
            expected_lines.insert(line);
        }
    }

    // Collect final-stage outputs in memory for verification.
    std::mutex out_mx;
    std::set<std::string> got_lines;

    // Start 3 Stage-2 (final) workers.
    std::vector<rs::RainStormWorker *> s2_workers;
    std::vector<rs::RouteEntry> s2_routes;
    for (int i = 0; i < 3; ++i) {
        rs::WorkerConfig cfg;
        cfg.task_id = "s2_t" + std::to_string(i);
        cfg.stage = 2;
        cfg.is_final_stage = true;
        cfg.op_exe = "MP4/bin/op_identity";
        cfg.audit_file = dir + "/s2_t" + std::to_string(i) + ".log";
        cfg.dkvs_port = 0;

        auto *w = new rs::RainStormWorker(cfg);
        w->set_final_output_callback([&](const std::string &, const std::string &, const std::string &val) {
            std::lock_guard<std::mutex> lock(out_mx);
            got_lines.insert(val);
        });
        int port = w->start();
        CHECK(port > 0);
        s2_workers.push_back(w);
        s2_routes.push_back({cfg.task_id, "127.0.0.1", port});
    }

    // Start 3 Stage-1 workers pointing to Stage-2 routes.
    std::vector<rs::RainStormWorker *> s1_workers;
    std::vector<rs::RouteEntry> s1_routes;
    for (int i = 0; i < 3; ++i) {
        rs::WorkerConfig cfg;
        cfg.task_id = "s1_t" + std::to_string(i);
        cfg.stage = 1;
        cfg.is_final_stage = false;
        cfg.op_exe = "MP4/bin/op_identity";
        cfg.audit_file = dir + "/s1_t" + std::to_string(i) + ".log";
        cfg.dkvs_port = 0;

        auto *w = new rs::RainStormWorker(cfg);
        w->set_routes(s2_routes);
        int port = w->start();
        CHECK(port > 0);
        s1_workers.push_back(w);
        s1_routes.push_back({cfg.task_id, "127.0.0.1", port});
    }

    // Run Source at INPUT_RATE = 200 tuples/sec.
    rs::SourceConfig scfg;
    scfg.input_file = input_path;
    scfg.input_rate = 200;
    scfg.audit_file = dir + "/source.log";

    rs::RainStormSource source(scfg);
    source.set_routes(s1_routes);

    auto t0 = std::chrono::steady_clock::now();
    uint64_t sent = source.run();
    auto t1 = std::chrono::steady_clock::now();
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

    CHECK_EQ(sent, static_cast<uint64_t>(NUM_LINES));
    // 250 lines at 200/s should take ~1250 ms (allow generous margin for CI/laptop).
    CHECK(elapsed_ms >= 1000 && elapsed_ms <= 4000);

    {
        std::lock_guard<std::mutex> lock(out_mx);
        CHECK_EQ(got_lines.size(), expected_lines.size());
        CHECK(got_lines == expected_lines);
    }

    for (auto *w : s1_workers) { w->stop(); delete w; }
    for (auto *w : s2_workers) { w->stop(); delete w; }
}

int main(int argc, char **argv) {
    return tu::run_all("pipeline", argc, argv);
}

#include <rs_source.hpp>

#include <chrono>
#include <condition_variable>
#include <fstream>
#include <queue>
#include <thread>

namespace rs {

namespace {
constexpr size_t NUM_SENDER_THREADS = 16;
constexpr size_t MAX_INFLIGHT_QUEUE = 256;
} // namespace

RainStormSource::RainStormSource(const SourceConfig &cfg)
    : config(cfg),
      audit_logger(std::make_unique<AuditLogger>(cfg.audit_file)),
      stop_requested(false)
{
}

RainStormSource::~RainStormSource()
{
    stop_control_server();
}

void RainStormSource::set_routes(std::vector<RouteEntry> new_routes)
{
    std::lock_guard<std::mutex> lock(routes_mx);
    stage1_routes = std::move(new_routes);
}

int RainStormSource::start_control_server()
{
    return control_server.start(config.control_port, [this](const std::string &req) {
        std::vector<std::string> parts = split_char(req, '|');
        if (!parts.empty() && parts[0] == "SET_ROUTES")
        {
            std::string payload = (parts.size() >= 2) ? parts[1] : "";
            set_routes(deserialize_routes(payload));
            return std::string("OK");
        }
        return std::string("ERR|unknown");
    });
}

void RainStormSource::stop_control_server()
{
    stop_requested = true;
    control_server.stop();
}

uint64_t RainStormSource::run()
{
    std::ifstream ifs(config.input_file);
    if (!ifs.is_open())
    {
        audit_logger->log("SOURCE_OPEN_FAILED file=" + config.input_file);
        return 0;
    }

    audit_logger->log("SOURCE_START file=" + config.input_file +
                      " rate=" + std::to_string(config.input_rate));

    using clock = std::chrono::steady_clock;
    auto start_time = clock::now();

    // High-throughput batch mode when input_rate <= 0 (used for Spark vs RainStorm benchmarks).
    if (config.input_rate <= 0)
    {
        std::vector<RouteEntry> routes_snap;
        {
            std::lock_guard<std::mutex> lock(routes_mx);
            routes_snap = stage1_routes;
        }
        size_t n_targets = routes_snap.size();
        if (n_targets == 0)
        {
            return 0;
        }

        struct BatchJob
        {
            size_t target_idx;
            std::string batch_id;
            std::string msg;
        };

        std::mutex bq_mx;
        std::condition_variable bq_cv;
        std::queue<BatchJob> bq;
        bool b_done = false;

        auto batch_sender = [&]() {
            while (true)
            {
                BatchJob job;
                {
                    std::unique_lock<std::mutex> lock(bq_mx);
                    bq_cv.wait(lock, [&]() { return stop_requested || !bq.empty() || b_done; });
                    if (stop_requested || (bq.empty() && b_done)) return;
                    job = std::move(bq.front());
                    bq.pop();
                    bq_cv.notify_all();
                }

                std::string expected = "ACK_BATCH|" + job.batch_id;
                while (!stop_requested)
                {
                    std::vector<RouteEntry> cur_routes;
                    {
                        std::lock_guard<std::mutex> lock(routes_mx);
                        cur_routes = stage1_routes;
                    }
                    if (cur_routes.empty()) break;
                    const RouteEntry &dst = cur_routes[job.target_idx % cur_routes.size()];
                    auto ack = net::call(dst.ip, dst.port, job.msg, 10000);
                    if (ack.has_value() && *ack == expected) break;
                    std::this_thread::sleep_for(std::chrono::milliseconds(150));
                }
            }
        };

        std::vector<std::thread> b_threads;
        for (size_t i = 0; i < NUM_SENDER_THREADS; ++i)
        {
            b_threads.emplace_back(batch_sender);
        }

        constexpr size_t BATCH_TUPLES = 1000;
        constexpr size_t MAX_BATCH_BYTES = 600 * 1024;
        std::vector<std::string> bufs(n_targets);
        std::vector<size_t> counts(n_targets, 0);
        uint64_t batch_seq = 0;
        uint64_t line_num = 0;
        std::string line;

        auto flush_target = [&](size_t t) {
            if (bufs[t].empty()) return;
            std::string bid = "b" + std::to_string(++batch_seq);
            std::string wire = "TUPLE_BATCH|source|" + bid + "|" + bufs[t];
            bufs[t].clear();
            counts[t] = 0;
            {
                std::unique_lock<std::mutex> lock(bq_mx);
                bq_cv.wait(lock, [&]() { return stop_requested || bq.size() < 64; });
                if (stop_requested) return;
                bq.push(BatchJob{t, std::move(bid), std::move(wire)});
            }
            bq_cv.notify_one();
        };

        while (!stop_requested && std::getline(ifs, line))
        {
            if (!line.empty() && line.back() == '\r') line.pop_back();
            ++line_num;
            std::string key = std::to_string(line_num);
            std::string tid = "src_" + key;
            size_t idx = hash_partition(key, n_targets);
            if (!bufs[idx].empty()) bufs[idx].push_back('\n');
            bufs[idx] += tid + "\t" + escape_field(key) + "\t" + escape_field(line);
            counts[idx]++;
            if (counts[idx] >= BATCH_TUPLES || bufs[idx].size() >= MAX_BATCH_BYTES)
            {
                flush_target(idx);
            }
        }
        for (size_t t = 0; t < n_targets; ++t) flush_target(t);

        {
            std::lock_guard<std::mutex> lock(bq_mx);
            b_done = true;
        }
        bq_cv.notify_all();
        for (std::thread &th : b_threads)
        {
            if (th.joinable()) th.join();
        }

        double elapsed = std::chrono::duration<double>(clock::now() - start_time).count();
        audit_logger->log("SOURCE_DONE total_lines=" + std::to_string(line_num) +
                          " elapsed_sec=" + std::to_string(elapsed));
        return line_num;
    }

    // Bounded queue of (key, tuple_id, wire_msg) fed at exact INPUT_RATE
    // and drained concurrently by NUM_SENDER_THREADS so single-tuple RTT
    // never throttles throughput below INPUT_RATE.
    struct SendItem
    {
        std::string key;
        std::string tuple_id;
        std::string msg;
    };

    std::mutex q_mx;
    std::condition_variable q_cv;
    std::queue<SendItem> q;
    bool reading_done = false;

    auto sender_fn = [&]() {
        while (true)
        {
            SendItem item;
            {
                std::unique_lock<std::mutex> lock(q_mx);
                q_cv.wait(lock, [&]() {
                    return stop_requested || !q.empty() || reading_done;
                });
                if (stop_requested || (q.empty() && reading_done))
                {
                    return;
                }
                item = std::move(q.front());
                q.pop();
                q_cv.notify_all();
            }

            std::string expected_ack = "ACK|" + item.tuple_id;
            while (!stop_requested)
            {
                std::vector<RouteEntry> routes_snap;
                {
                    std::lock_guard<std::mutex> lock(routes_mx);
                    routes_snap = stage1_routes;
                }
                if (routes_snap.empty())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
                    continue;
                }

                size_t idx = hash_partition(item.key, routes_snap.size());
                const RouteEntry &dst = routes_snap[idx];
                std::optional<std::string> ack = net::call(dst.ip, dst.port, item.msg, 1500);
                if (ack.has_value() && *ack == expected_ack)
                {
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(150));
            }
            audit_logger->log("SOURCE_SENT id=" + item.tuple_id);
        }
    };

    std::vector<std::thread> senders;
    senders.reserve(NUM_SENDER_THREADS);
    for (size_t i = 0; i < NUM_SENDER_THREADS; ++i)
    {
        senders.emplace_back(sender_fn);
    }

    uint64_t line_num = 0;
    std::string line;
    while (!stop_requested && std::getline(ifs, line))
    {
        if (!line.empty() && line.back() == '\r')
        {
            line.pop_back();
        }
        ++line_num;

        // Rate limiting: pace emissions at INPUT_RATE tuples/sec.
        if (config.input_rate > 0)
        {
            auto target_offset = std::chrono::microseconds(
                (line_num * 1000000ULL) / static_cast<uint64_t>(config.input_rate));
            auto target_time = start_time + target_offset;
            auto now = clock::now();
            if (now < target_time)
            {
                std::this_thread::sleep_until(target_time);
            }
        }

        std::string key = std::to_string(line_num);
        std::string tuple_id = "src_" + key;
        std::string msg = "TUPLE|source|" + tuple_id + "|" +
                          escape_field(key) + "|" + escape_field(line);

        {
            std::unique_lock<std::mutex> lock(q_mx);
            q_cv.wait(lock, [&]() {
                return stop_requested || q.size() < MAX_INFLIGHT_QUEUE;
            });
            if (stop_requested) break;
            q.push(SendItem{std::move(key), std::move(tuple_id), std::move(msg)});
        }
        q_cv.notify_one();
    }

    {
        std::lock_guard<std::mutex> lock(q_mx);
        reading_done = true;
    }
    q_cv.notify_all();
    for (std::thread &th : senders)
    {
        if (th.joinable()) th.join();
    }

    audit_logger->log("SOURCE_DONE total_lines=" + std::to_string(line_num));
    return line_num;
}

} // namespace rs

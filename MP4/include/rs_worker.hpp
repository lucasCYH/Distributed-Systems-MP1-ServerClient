#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <dkvs_client.hpp>
#include <rs_common.hpp>
#include <rs_operator.hpp>
#include <rs_tuple.hpp>

namespace rs {

struct WorkerConfig
{
    std::string task_id;
    int stage = 1;
    bool is_final_stage = false;
    bool exactly_once = false;
    bool is_stateful = false;
    int batch_size = 20;
    int flush_interval_ms = 25;
    std::string op_exe;
    std::string op_args;
    std::string audit_file;
    std::string dkvs_ip = "127.0.0.1";
    int dkvs_port = 0; // 0 disables DKVS writes (useful in standalone tests)
    std::string dkvs_dest_file;
    int listen_port = 0; // 0 = OS assigns a free port
};

// Pending downstream output waiting for an ACK from the next stage.
struct PendingOutput
{
    std::string key;
    std::string value;
    std::chrono::steady_clock::time_point last_sent;
};

// RainStormWorker runs inside a dedicated OS process for one task of a stage.
// Supports both at-least-once and exactly-once semantics (via batched DKVS WAL,
// duplicate filtering, output retry, and state recovery on restart).
class RainStormWorker
{
public:
    using FinalOutputFn = std::function<void(const std::string &, const std::string &, const std::string &)>;

    explicit RainStormWorker(const WorkerConfig &cfg);
    ~RainStormWorker();

    // Recover state from DKVS (if exactly_once), start operator subprocess,
    // start background flusher/retry threads, and start TCP server.
    int start();

    // Stop server, background threads, and operator subprocess.
    void stop();

    // Update downstream routing table (called on startup, restart, or autoscale).
    void set_routes(std::vector<RouteEntry> new_routes);

    // Optional hook for tests to inspect final-stage outputs directly in memory.
    void set_final_output_callback(FinalOutputFn cb);

    // Flush any buffered DKVS log / final-output entries immediately.
    void flush_now();

    int port() const { return server.port(); }
    uint64_t received_count() const { return total_received.load(); }

private:
    std::string handle_request(const std::string &req);
    void recover_from_dkvs();
    uint64_t enqueue_log_lines(const std::vector<std::string> &lines, bool wait_for_flush);
    void flusher_loop();
    void retry_loop();
    void flush_final_outputs_to_dkvs();
    void emit_final_output(const std::string &out_id,
                           const std::string &key,
                           const std::string &value);

    WorkerConfig config;
    OperatorProcess op_proc;
    net::TcpServer server;
    std::unique_ptr<AuditLogger> audit_logger;
    std::unique_ptr<DKVSClient> dkvs_client;

    std::mutex routes_mx;
    std::vector<RouteEntry> downstream_routes;

    std::mutex cb_mx;
    FinalOutputFn final_cb;

    std::atomic<uint64_t> total_received;
    std::atomic<int> in_flight_tuples;
    std::atomic<bool> running;

    // Exactly-once state: deduplication & un-acked outputs.
    std::mutex state_mx;
    std::unordered_set<std::string> processed_inputs;
    std::unordered_map<std::string, PendingOutput> unacked_outputs;

    // Group-commit DKVS WAL queue.
    std::mutex log_mx;
    std::condition_variable log_cv;
    std::vector<std::string> pending_log_lines;
    uint64_t next_ticket;
    uint64_t flushed_ticket;
    uint64_t next_log_seq;

    // Final-stage DKVS output buffer (stateless chunking or stateful latest map).
    std::mutex final_mx;
    std::vector<std::string> final_out_buffer;
    uint64_t next_final_seq;
    std::unordered_map<std::string, std::string> stateful_latest;
    bool stateful_dirty;

    std::thread flusher_thread;
    std::thread retry_thread;
};

} // namespace rs

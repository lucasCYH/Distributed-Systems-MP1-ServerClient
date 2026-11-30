#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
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
    std::string op_exe;
    std::string op_args;
    std::string audit_file;
    std::string dkvs_ip = "127.0.0.1";
    int dkvs_port = 0; // 0 disables DKVS writes (useful in standalone tests)
    std::string dkvs_dest_file;
    int listen_port = 0; // 0 = OS assigns a free port
};

// RainStormWorker runs inside a dedicated OS process for one task of a stage.
// It receives tuples over TCP, invokes the external operator subprocess via stdin/stdout,
// and either forwards outputs to the next stage or emits final outputs.
class RainStormWorker
{
public:
    using FinalOutputFn = std::function<void(const std::string &, const std::string &, const std::string &)>;

    explicit RainStormWorker(const WorkerConfig &cfg);
    ~RainStormWorker();

    // Start the operator subprocess and TCP server. Returns bound port or -1 on error.
    int start();

    // Stop the TCP server and operator subprocess.
    void stop();

    // Update the downstream routing table (called on startup, restart, or autoscale).
    void set_routes(std::vector<RouteEntry> new_routes);

    // Optional hook for tests to inspect final-stage outputs directly in memory.
    void set_final_output_callback(FinalOutputFn cb);

    int port() const { return server.port(); }
    uint64_t received_count() const { return total_received.load(); }

private:
    std::string handle_request(const std::string &req);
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
};

} // namespace rs

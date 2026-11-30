#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <rs_common.hpp>
#include <rs_tuple.hpp>

namespace rs {

struct SourceConfig
{
    std::string input_file;
    int input_rate = 100; // tuples (lines) per second
    std::string audit_file;
    int control_port = 0; // optional TCP port for SET_ROUTES updates
};

// RainStormSource reads lines from `input_file` and streams <linenumber, line>
// tuples into Stage 1 at the configured `input_rate`.
class RainStormSource
{
public:
    explicit RainStormSource(const SourceConfig &cfg);
    ~RainStormSource();

    // Update Stage 1 routes (thread-safe).
    void set_routes(std::vector<RouteEntry> new_routes);

    // Optional control server so Leader can update Stage 1 routes dynamically.
    int start_control_server();
    void stop_control_server();

    // Stream the entire input file at `input_rate`. Returns number of lines sent.
    uint64_t run();

private:
    SourceConfig config;
    std::unique_ptr<AuditLogger> audit_logger;
    net::TcpServer control_server;

    std::mutex routes_mx;
    std::vector<RouteEntry> stage1_routes;
    std::atomic<bool> stop_requested;
};

} // namespace rs

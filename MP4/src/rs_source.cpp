#include <rs_source.hpp>

#include <chrono>
#include <fstream>
#include <thread>

namespace rs {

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

    uint64_t line_num = 0;
    std::string line;
    while (!stop_requested && std::getline(ifs, line))
    {
        // Strip trailing '\r' if input file has CRLF line endings.
        if (!line.empty() && line.back() == '\r')
        {
            line.pop_back();
        }
        ++line_num;

        // Rate limiting: pace emissions so line_num lines take (line_num / input_rate) seconds.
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
        std::string expected_ack = "ACK|" + tuple_id;

        // Retry until downstream ACKs (handles Stage 1 task crash/restart cleanly).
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

            size_t idx = hash_partition(key, routes_snap.size());
            const RouteEntry &dst = routes_snap[idx];
            std::optional<std::string> ack = net::call(dst.ip, dst.port, msg, 1000);
            if (ack.has_value() && *ack == expected_ack)
            {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(150));
        }
        audit_logger->log("SOURCE_SENT id=" + tuple_id);
    }

    audit_logger->log("SOURCE_DONE total_lines=" + std::to_string(line_num));
    return line_num;
}

} // namespace rs

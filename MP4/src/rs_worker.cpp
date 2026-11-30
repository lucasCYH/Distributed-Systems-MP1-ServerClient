#include <rs_worker.hpp>

#include <iostream>
#include <optional>
#include <unistd.h>

namespace rs {

RainStormWorker::RainStormWorker(const WorkerConfig &cfg)
    : config(cfg),
      audit_logger(std::make_unique<AuditLogger>(cfg.audit_file)),
      total_received(0)
{
    if (config.dkvs_port > 0)
    {
        dkvs_client = std::make_unique<DKVSClient>(config.dkvs_ip, config.dkvs_port);
    }
}

RainStormWorker::~RainStormWorker()
{
    stop();
}

int RainStormWorker::start()
{
    if (!op_proc.start(config.op_exe, config.op_args))
    {
        audit_logger->log("WORKER_START_FAILED task=" + config.task_id + " op=" + config.op_exe);
        return -1;
    }

    int bound = server.start(config.listen_port, [this](const std::string &req) {
        return handle_request(req);
    });
    if (bound < 0)
    {
        op_proc.stop();
        audit_logger->log("WORKER_BIND_FAILED task=" + config.task_id);
        return -1;
    }

    audit_logger->log("WORKER_START task=" + config.task_id +
                      " stage=" + std::to_string(config.stage) +
                      " pid=" + std::to_string(::getpid()) +
                      " port=" + std::to_string(bound) +
                      " op_exe=" + config.op_exe);
    return bound;
}

void RainStormWorker::stop()
{
    server.stop();
    op_proc.stop();
}

void RainStormWorker::set_routes(std::vector<RouteEntry> new_routes)
{
    std::lock_guard<std::mutex> lock(routes_mx);
    downstream_routes = std::move(new_routes);
}

void RainStormWorker::set_final_output_callback(FinalOutputFn cb)
{
    std::lock_guard<std::mutex> lock(cb_mx);
    final_cb = std::move(cb);
}

void RainStormWorker::emit_final_output(const std::string &out_id,
                                        const std::string &key,
                                        const std::string &value)
{
    // Continuously print final stage output to console as required by spec.
    std::cout << key << "\t" << value << "\n" << std::flush;

    if (dkvs_client)
    {
        std::string dkvs_key = config.dkvs_dest_file + "_" + out_id;
        dkvs_client->Put(dkvs_key, key + "\t" + value);
    }

    std::lock_guard<std::mutex> lock(cb_mx);
    if (final_cb)
    {
        final_cb(out_id, key, value);
    }
}

std::string RainStormWorker::handle_request(const std::string &req)
{
    std::vector<std::string> parts = split_char(req, '|');
    if (parts.empty())
    {
        return "ERR|empty";
    }

    const std::string &cmd = parts[0];
    if (cmd == "PING")
    {
        return "PONG";
    }
    if (cmd == "GET_STATS")
    {
        return "STATS|" + std::to_string(total_received.load());
    }
    if (cmd == "SET_ROUTES")
    {
        std::string payload = (parts.size() >= 2) ? parts[1] : "";
        set_routes(deserialize_routes(payload));
        return "OK";
    }
    if (cmd == "TUPLE")
    {
        // Format: TUPLE|<sender_id>|<tuple_id>|<esc_key>|<esc_val>
        if (parts.size() < 5)
        {
            return "ERR|bad_tuple";
        }
        total_received.fetch_add(1);

        const std::string &tuple_id = parts[2];
        std::string key = unescape_field(parts[3]);
        std::string value = unescape_field(parts[4]);

        // Run the external operator executable on (key, value).
        std::vector<std::pair<std::string, std::string>> outputs = op_proc.process(key, value);

        // Snapshot downstream routes once for this tuple.
        std::vector<RouteEntry> routes_snap;
        if (!config.is_final_stage)
        {
            std::lock_guard<std::mutex> lock(routes_mx);
            routes_snap = downstream_routes;
        }

        for (size_t idx = 0; idx < outputs.size(); ++idx)
        {
            const std::string &out_k = outputs[idx].first;
            const std::string &out_v = outputs[idx].second;
            std::string out_id = tuple_id + "#" + std::to_string(idx);

            audit_logger->log("OUTPUT id=" + out_id + " key=" + out_k + " val=" + out_v);

            if (config.is_final_stage)
            {
                emit_final_output(out_id, out_k, out_v);
            }
            else if (!routes_snap.empty())
            {
                size_t target_idx = hash_partition(out_k, routes_snap.size());
                const RouteEntry &dst = routes_snap[target_idx];
                std::string fwd = "TUPLE|" + config.task_id + "|" + out_id + "|" +
                                  escape_field(out_k) + "|" + escape_field(out_v);
                net::call(dst.ip, dst.port, fwd, 2000);
            }
        }

        return "ACK|" + tuple_id;
    }

    return "ERR|unknown";
}

} // namespace rs

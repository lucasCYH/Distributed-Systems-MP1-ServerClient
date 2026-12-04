#include <rs_worker.hpp>

#include <iostream>
#include <optional>
#include <unistd.h>

namespace rs {

namespace {
// Keep each DKVS batch well below the 1 MiB (1,048,576 bytes) hard limit.
constexpr size_t SAFE_DKVS_CHUNK_BYTES = 900 * 1024;
} // namespace

RainStormWorker::RainStormWorker(const WorkerConfig &cfg)
    : config(cfg),
      audit_logger(std::make_unique<AuditLogger>(cfg.audit_file)),
      total_received(0),
      in_flight_tuples(0),
      running(false),
      next_ticket(1),
      flushed_ticket(0),
      next_log_seq(0),
      next_final_seq(0),
      stateful_dirty(false)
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

void RainStormWorker::recover_from_dkvs()
{
    if (!config.exactly_once || !dkvs_client)
    {
        return;
    }

    // Prefix WAL keys with dkvs_dest_file so different runs never collide in DKVS.
    const std::string wal_prefix = config.dkvs_dest_file.empty()
        ? config.task_id
        : (config.dkvs_dest_file + "_" + config.task_id);

    // Read <wal_prefix>_meta to find how many log batches were persisted before crash.
    std::optional<std::string> meta = dkvs_client->Get(wal_prefix + "_meta");
    if (!meta.has_value())
    {
        return; // Fresh task with no prior log
    }

    uint64_t count = static_cast<uint64_t>(std::strtoull(meta->c_str(), nullptr, 10));
    for (uint64_t seq = 0; seq < count; ++seq)
    {
        std::optional<std::string> batch = dkvs_client->Get(
            wal_prefix + "_log_" + std::to_string(seq));
        if (!batch.has_value())
        {
            continue;
        }

        std::vector<std::string> lines = split_char(*batch, '\n');
        std::lock_guard<std::mutex> lock(state_mx);
        for (const std::string &ln : lines)
        {
            if (ln.empty()) continue;
            std::vector<std::string> cols = split_char(ln, '|');
            if (cols.empty()) continue;

            if (cols[0] == "IN" && cols.size() >= 2)
            {
                processed_inputs.insert(cols[1]);
            }
            else if (cols[0] == "OUT" && cols.size() >= 4)
            {
                PendingOutput po;
                po.key = unescape_field(cols[2]);
                po.value = unescape_field(cols[3]);
                po.last_sent = std::chrono::steady_clock::time_point{}; // Retry immediately
                unacked_outputs[cols[1]] = std::move(po);
            }
            else if (cols[0] == "ACKED" && cols.size() >= 2)
            {
                unacked_outputs.erase(cols[1]);
            }
        }
    }

    next_log_seq = count;

    size_t proc_cnt = 0;
    size_t unack_cnt = 0;
    {
        std::lock_guard<std::mutex> lock(state_mx);
        proc_cnt = processed_inputs.size();
        unack_cnt = unacked_outputs.size();
    }
    audit_logger->log("WORKER_RECOVERED task=" + config.task_id +
                      " batches=" + std::to_string(count) +
                      " processed=" + std::to_string(proc_cnt) +
                      " unacked=" + std::to_string(unack_cnt));
}

int RainStormWorker::start()
{
    if (!op_proc.start(config.op_exe, config.op_args))
    {
        audit_logger->log("WORKER_START_FAILED task=" + config.task_id + " op=" + config.op_exe);
        return -1;
    }

    // Recover prior exactly-once state before accepting new tuples.
    recover_from_dkvs();

    running = true;
    flusher_thread = std::thread(&RainStormWorker::flusher_loop, this);
    if (config.exactly_once && !config.is_final_stage)
    {
        retry_thread = std::thread(&RainStormWorker::retry_loop, this);
    }

    int bound = server.start(config.listen_port, [this](const std::string &req) {
        return handle_request(req);
    });
    if (bound < 0)
    {
        stop();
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
    if (running.exchange(false))
    {
        log_cv.notify_all();
        if (flusher_thread.joinable()) flusher_thread.join();
        if (retry_thread.joinable()) retry_thread.join();
    }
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

uint64_t RainStormWorker::enqueue_log_lines(const std::vector<std::string> &lines, bool wait_for_flush)
{
    if (!config.exactly_once || !dkvs_client || lines.empty())
    {
        return 0;
    }

    std::unique_lock<std::mutex> lock(log_mx);
    uint64_t ticket = next_ticket++;
    for (const std::string &ln : lines)
    {
        pending_log_lines.push_back(ln);
    }
    if (static_cast<int>(pending_log_lines.size()) >= config.batch_size)
    {
        log_cv.notify_all();
    }
    if (wait_for_flush)
    {
        log_cv.wait(lock, [this, ticket]() {
            return !running || flushed_ticket >= ticket;
        });
    }
    return ticket;
}

void RainStormWorker::flush_now()
{
    if (config.exactly_once && dkvs_client)
    {
        std::unique_lock<std::mutex> lock(log_mx);
        uint64_t target = next_ticket - 1;
        log_cv.notify_all();
        log_cv.wait(lock, [this, target]() {
            return !running || flushed_ticket >= target;
        });
    }
    flush_final_outputs_to_dkvs();
}

void RainStormWorker::flusher_loop()
{
    while (running)
    {
        std::vector<std::string> batch;
        uint64_t max_ticket = 0;

        {
            std::unique_lock<std::mutex> lock(log_mx);
            log_cv.wait_for(lock, std::chrono::milliseconds(config.flush_interval_ms), [this]() {
                return !running ||
                       static_cast<int>(pending_log_lines.size()) >= config.batch_size;
            });

            if (!pending_log_lines.empty())
            {
                batch.swap(pending_log_lines);
                max_ticket = next_ticket - 1;
            }
        }

        if (!batch.empty() && dkvs_client)
        {
            const std::string wal_prefix = config.dkvs_dest_file.empty()
                ? config.task_id
                : (config.dkvs_dest_file + "_" + config.task_id);

            // Split into < 900 KiB chunks to respect the 1 MiB DKVS limit.
            std::string chunk;
            for (const std::string &ln : batch)
            {
                if (!chunk.empty() && chunk.size() + ln.size() + 1 > SAFE_DKVS_CHUNK_BYTES)
                {
                    std::string key = wal_prefix + "_log_" + std::to_string(next_log_seq++);
                    dkvs_client->Put(key, chunk);
                    chunk.clear();
                }
                chunk += ln;
                chunk.push_back('\n');
            }
            if (!chunk.empty())
            {
                std::string key = wal_prefix + "_log_" + std::to_string(next_log_seq++);
                dkvs_client->Put(key, chunk);
            }
            dkvs_client->Put(wal_prefix + "_meta", std::to_string(next_log_seq));

            {
                std::lock_guard<std::mutex> lock(log_mx);
                flushed_ticket = std::max(flushed_ticket, max_ticket);
            }
            log_cv.notify_all();
        }

        // Also flush any buffered final-stage outputs to DKVS.
        if (config.is_final_stage)
        {
            flush_final_outputs_to_dkvs();
        }
    }
}

void RainStormWorker::flush_final_outputs_to_dkvs()
{
    if (!dkvs_client || !config.is_final_stage || config.dkvs_dest_file.empty())
    {
        return;
    }

    if (config.is_stateful)
    {
        std::unordered_map<std::string, std::string> snap;
        {
            std::lock_guard<std::mutex> lock(final_mx);
            if (!stateful_dirty) return;
            snap = stateful_latest;
            stateful_dirty = false;
        }
        std::string payload;
        for (const auto &kv : snap)
        {
            payload += kv.first + " " + kv.second + "\n";
        }
        // Write latest aggregate state so final_stage_output has zero duplicate keys.
        dkvs_client->Put(config.dkvs_dest_file + "_" + config.task_id + "_state", payload);
        return;
    }

    std::vector<std::string> lines;
    {
        std::lock_guard<std::mutex> lock(final_mx);
        if (final_out_buffer.empty()) return;
        lines.swap(final_out_buffer);
    }

    std::string chunk;
    for (const std::string &ln : lines)
    {
        if (!chunk.empty() && chunk.size() + ln.size() + 1 > SAFE_DKVS_CHUNK_BYTES)
        {
            std::string key = config.dkvs_dest_file + "_" + config.task_id +
                              "_out_" + std::to_string(next_final_seq++);
            dkvs_client->Put(key, chunk);
            chunk.clear();
        }
        chunk += ln;
        chunk.push_back('\n');
    }
    if (!chunk.empty())
    {
        std::string key = config.dkvs_dest_file + "_" + config.task_id +
                          "_out_" + std::to_string(next_final_seq++);
        dkvs_client->Put(key, chunk);
    }
    dkvs_client->Put(config.dkvs_dest_file + "_" + config.task_id + "_out_meta",
                     std::to_string(next_final_seq));
}

void RainStormWorker::retry_loop()
{
    while (running)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        if (!running) break;

        std::vector<RouteEntry> routes_snap;
        {
            std::lock_guard<std::mutex> lock(routes_mx);
            routes_snap = downstream_routes;
        }
        if (routes_snap.empty()) continue;

        auto now = std::chrono::steady_clock::now();
        std::vector<std::pair<std::string, PendingOutput>> to_resend;
        {
            std::lock_guard<std::mutex> lock(state_mx);
            for (auto &kv : unacked_outputs)
            {
                auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                    now - kv.second.last_sent).count();
                if (age >= 400)
                {
                    kv.second.last_sent = now;
                    to_resend.emplace_back(kv.first, kv.second);
                }
            }
        }

        for (const auto &item : to_resend)
        {
            const std::string &out_id = item.first;
            const PendingOutput &po = item.second;
            size_t idx = hash_partition(po.key, routes_snap.size());
            const RouteEntry &dst = routes_snap[idx];

            std::string fwd = "TUPLE|" + config.task_id + "|" + out_id + "|" +
                              escape_field(po.key) + "|" + escape_field(po.value);
            std::optional<std::string> ack = net::call(dst.ip, dst.port, fwd, 1000);
            if (ack.has_value() && *ack == ("ACK|" + out_id))
            {
                {
                    std::lock_guard<std::mutex> lock(state_mx);
                    unacked_outputs.erase(out_id);
                }
                enqueue_log_lines({"ACKED|" + out_id}, false);
            }
        }
    }
}

void RainStormWorker::emit_final_output(const std::string &out_id,
                                        const std::string &key,
                                        const std::string &value)
{
    // Continuously print final stage output to console as required by spec.
    if (config.is_stateful)
    {
        std::cout << key << " " << value << "\n" << std::flush;
    }
    else
    {
        std::cout << value << "\n" << std::flush;
    }

    if (dkvs_client && !config.dkvs_dest_file.empty())
    {
        std::lock_guard<std::mutex> lock(final_mx);
        if (config.is_stateful)
        {
            stateful_latest[key] = value;
            stateful_dirty = true;
        }
        else
        {
            final_out_buffer.push_back(value);
        }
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
    if (cmd == "DRAIN")
    {
        // Wait briefly until any in-flight TUPLE handlers finish, then flush DKVS.
        for (int i = 0; i < 50 && in_flight_tuples.load() > 0; ++i)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        flush_now();
        return "OK";
    }
    if (cmd == "SET_ROUTES")
    {
        std::string payload = (parts.size() >= 2) ? parts[1] : "";
        set_routes(deserialize_routes(payload));
        return "OK";
    }
    if (cmd == "TUPLE_BATCH")
    {
        // High-throughput batch format (used in max-throughput benchmarks when INPUT_RATE=0):
        // TUPLE_BATCH|<sender_id>|<batch_id>|<rec1>\n<rec2>...
        // where each record is: <tuple_id>\t<esc_key>\t<esc_val>
        if (parts.size() < 4)
        {
            return "ERR|bad_batch";
        }
        in_flight_tuples.fetch_add(1);
        struct InFlightGuard {
            std::atomic<int> &cnt;
            ~InFlightGuard() { cnt.fetch_sub(1); }
        } guard{in_flight_tuples};

        const std::string &batch_id = parts[2];
        std::vector<std::string> recs = split_char(parts[3], '\n');

        std::vector<RouteEntry> routes_snap;
        if (!config.is_final_stage)
        {
            std::lock_guard<std::mutex> lock(routes_mx);
            routes_snap = downstream_routes;
        }

        // Group outgoing tuples per downstream task so we send 1 batch RPC per target.
        std::vector<std::string> per_target_payloads(routes_snap.size());
        std::vector<std::string> wal_lines;
        uint64_t out_count = 0;

        for (const std::string &rec : recs)
        {
            if (rec.empty()) continue;
            size_t t1 = rec.find('\t');
            if (t1 == std::string::npos) continue;
            size_t t2 = rec.find('\t', t1 + 1);
            if (t2 == std::string::npos) continue;

            total_received.fetch_add(1);
            std::string tuple_id = rec.substr(0, t1);
            std::string key = unescape_field(rec.substr(t1 + 1, t2 - t1 - 1));
            std::string value = unescape_field(rec.substr(t2 + 1));

            if (config.exactly_once)
            {
                std::lock_guard<std::mutex> lock(state_mx);
                if (processed_inputs.find(tuple_id) != processed_inputs.end())
                {
                    continue;
                }
                processed_inputs.insert(tuple_id);
                wal_lines.push_back("IN|" + tuple_id);
            }

            std::vector<std::pair<std::string, std::string>> outputs = op_proc.process(key, value);
            for (size_t idx = 0; idx < outputs.size(); ++idx)
            {
                const std::string &out_k = outputs[idx].first;
                const std::string &out_v = outputs[idx].second;
                std::string out_id = tuple_id + "#" + std::to_string(idx);
                ++out_count;

                if (config.exactly_once)
                {
                    wal_lines.push_back("OUT|" + out_id + "|" +
                                        escape_field(out_k) + "|" +
                                        escape_field(out_v));
                }

                if (config.is_final_stage)
                {
                    if (dkvs_client && !config.dkvs_dest_file.empty())
                    {
                        std::lock_guard<std::mutex> lock(final_mx);
                        if (config.is_stateful)
                        {
                            stateful_latest[out_k] = out_v;
                            stateful_dirty = true;
                        }
                        else
                        {
                            final_out_buffer.push_back(out_v);
                        }
                    }
                    std::lock_guard<std::mutex> lock(cb_mx);
                    if (final_cb) final_cb(out_id, out_k, out_v);
                }
                else if (!routes_snap.empty())
                {
                    size_t target_idx = hash_partition(out_k, routes_snap.size());
                    if (!per_target_payloads[target_idx].empty())
                    {
                        per_target_payloads[target_idx].push_back('\n');
                    }
                    per_target_payloads[target_idx] +=
                        out_id + "\t" + escape_field(out_k) + "\t" + escape_field(out_v);
                }
            }
        }

        if (config.exactly_once && !wal_lines.empty())
        {
            enqueue_log_lines(wal_lines, true);
        }

        if (!config.is_final_stage)
        {
            for (size_t i = 0; i < routes_snap.size(); ++i)
            {
                if (per_target_payloads[i].empty()) continue;
                std::string sub_bid = batch_id + "_" + std::to_string(i);
                std::string fwd = "TUPLE_BATCH|" + config.task_id + "|" +
                                  sub_bid + "|" + per_target_payloads[i];
                std::string expected = "ACK_BATCH|" + sub_bid;
                for (int attempt = 0; attempt < 10; ++attempt)
                {
                    auto ack = net::call(routes_snap[i].ip, routes_snap[i].port, fwd, 10000);
                    if (ack.has_value() && *ack == expected) break;
                    std::this_thread::sleep_for(std::chrono::milliseconds(150));
                }
            }
        }

        audit_logger->log("OUTPUT_BATCH id=" + batch_id + " out_count=" + std::to_string(out_count));
        return "ACK_BATCH|" + batch_id;
    }
    if (cmd == "TUPLE")
    {
        // Format: TUPLE|<sender_id>|<tuple_id>|<esc_key>|<esc_val>
        if (parts.size() < 5)
        {
            return "ERR|bad_tuple";
        }
        total_received.fetch_add(1);
        in_flight_tuples.fetch_add(1);

        // Simple RAII guard so in_flight_tuples is always decremented on return.
        struct InFlightGuard {
            std::atomic<int> &cnt;
            ~InFlightGuard() { cnt.fetch_sub(1); }
        } guard{in_flight_tuples};

        const std::string &tuple_id = parts[2];

        // Exactly-once deduplication check: reject duplicate input tuples but still ACK.
        if (config.exactly_once)
        {
            std::lock_guard<std::mutex> lock(state_mx);
            if (processed_inputs.find(tuple_id) != processed_inputs.end())
            {
                audit_logger->log("REJECTED_DUP id=" + tuple_id);
                return "ACK|" + tuple_id;
            }
        }

        std::string key = unescape_field(parts[3]);
        std::string value = unescape_field(parts[4]);

        // Run the external operator executable on (key, value).
        std::vector<std::pair<std::string, std::string>> outputs = op_proc.process(key, value);

        // Prepare WAL lines (IN + OUTs) so they are committed atomically in one DKVS batch.
        std::vector<std::string> wal_lines;
        if (config.exactly_once)
        {
            wal_lines.push_back("IN|" + tuple_id);
            for (size_t idx = 0; idx < outputs.size(); ++idx)
            {
                std::string out_id = tuple_id + "#" + std::to_string(idx);
                wal_lines.push_back("OUT|" + out_id + "|" +
                                    escape_field(outputs[idx].first) + "|" +
                                    escape_field(outputs[idx].second));
            }

            {
                std::lock_guard<std::mutex> lock(state_mx);
                processed_inputs.insert(tuple_id);
                if (!config.is_final_stage)
                {
                    auto now = std::chrono::steady_clock::now();
                    for (size_t idx = 0; idx < outputs.size(); ++idx)
                    {
                        std::string out_id = tuple_id + "#" + std::to_string(idx);
                        unacked_outputs[out_id] = PendingOutput{
                            outputs[idx].first, outputs[idx].second, now};
                    }
                }
            }

            // Wait until (IN, OUTs) batch is persisted to DKVS BEFORE ACKing upstream!
            enqueue_log_lines(wal_lines, true);
        }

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
                std::optional<std::string> ack = net::call(dst.ip, dst.port, fwd, 1000);
                if (config.exactly_once && ack.has_value() && *ack == ("ACK|" + out_id))
                {
                    {
                        std::lock_guard<std::mutex> lock(state_mx);
                        unacked_outputs.erase(out_id);
                    }
                    enqueue_log_lines({"ACKED|" + out_id}, false);
                }
            }
        }

        return "ACK|" + tuple_id;
    }

    return "ERR|unknown";
}

} // namespace rs

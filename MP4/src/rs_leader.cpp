#include <rs_leader.hpp>

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <optional>
#include <unordered_set>

namespace rs {

RainStormLeader::RainStormLeader(std::vector<VMEndpoint> cluster_vms,
                                 const std::string &audit_log_path)
    : vms(std::move(cluster_vms)),
      rr_index(0),
      audit_logger(std::make_unique<AuditLogger>(audit_log_path)),
      next_port_counter(9800),
      next_task_seq(0),
      monitor_running(false),
      autoscale_running(false),
      autoscale_lw(0.0),
      autoscale_hw(0.0)
{
    audit_logger->log("LEADER_INIT vms=" + std::to_string(vms.size()));
}

RainStormLeader::~RainStormLeader()
{
    stop_autoscaler();
    stop_monitor();
}

const VMEndpoint *RainStormLeader::find_vm(int vm_id) const
{
    for (const VMEndpoint &vm : vms)
    {
        if (vm.vm_id == vm_id)
        {
            return &vm;
        }
    }
    return nullptr;
}

bool RainStormLeader::start_run(const RunSpec &spec)
{
    current_run = spec;
    if (current_run.input_rate <= 0 && current_run.batch_size < 200)
    {
        current_run.batch_size = 200;
    }
    current_run_id = iso_timestamp_now();
    run_start_time = std::chrono::steady_clock::now();
    next_port_counter.store(spec.base_worker_port);
    next_task_seq.store(spec.tasks_per_stage);

    audit_logger->log("RUN_START stages=" + std::to_string(spec.num_stages) +
                      " tasks_per_stage=" + std::to_string(spec.tasks_per_stage) +
                      " src=" + spec.input_src_file +
                      " dest=" + spec.dkvs_dest_file +
                      " eo=" + (spec.exactly_once ? "true" : "false") +
                      " autoscale=" + (spec.autoscale_enabled ? "true" : "false") +
                      " rate=" + std::to_string(spec.input_rate) +
                      " lw=" + std::to_string(spec.lw) +
                      " hw=" + std::to_string(spec.hw));

    // Spawn stages in reverse order (from final stage down to stage 1)
    // so downstream routes are known before upstream workers start.
    std::vector<std::vector<RouteEntry>> stage_routes(static_cast<size_t>(spec.num_stages + 1));

    for (int s = spec.num_stages; s >= 1; --s)
    {
        bool is_final = (s == spec.num_stages);
        const std::string &op_exe = spec.op_exes[static_cast<size_t>(s - 1)];
        const std::string &op_args = spec.op_args[static_cast<size_t>(s - 1)];
        bool is_stateful = (op_exe.find("aggregate") != std::string::npos);

        std::string down_routes_str = is_final ? "" : serialize_routes(stage_routes[static_cast<size_t>(s + 1)]);

        for (int t = 0; t < spec.tasks_per_stage; ++t)
        {
            std::string tid = "s" + std::to_string(s) + "_t" + std::to_string(t);
            int wport = next_port_counter.fetch_add(1);
            std::string audit_file = "logs/worker_" + tid + "_" + current_run_id + ".log";

            std::vector<std::string> args = {
                "--task", tid,
                "--stage", std::to_string(s),
                "--final", is_final ? "1" : "0",
                "--eo", spec.exactly_once ? "1" : "0",
                "--stateful", is_stateful ? "1" : "0",
                "--batch", std::to_string(current_run.batch_size),
                "--op", op_exe,
                "--args", op_args,
                "--audit", audit_file,
                "--port", std::to_string(wport),
                "--dkvs-port", std::to_string(spec.dkvs_port),
                "--dest", spec.dkvs_dest_file
            };
            if (!down_routes_str.empty())
            {
                args.push_back("--routes");
                args.push_back(down_routes_str);
            }

            TaskInfo info;
            if (!spawn_task(s, tid, spec.worker_bin, args, op_exe, op_args,
                            audit_file, wport, is_final, is_stateful, &info))
            {
                return false;
            }
            stage_routes[static_cast<size_t>(s)].push_back({tid, info.vm_ip, wport});
        }
    }

    // Give workers a brief moment to bind their listening ports.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // Spawn Source task (stage 0) pointing to Stage 1 routes.
    std::string src_ctrl_port = std::to_string(next_port_counter.fetch_add(1));
    std::string src_audit = "logs/source_" + current_run_id + ".log";
    std::string s1_routes_str = serialize_routes(stage_routes[1]);
    std::vector<std::string> src_args = {
        "--file", spec.input_src_file,
        "--rate", std::to_string(spec.input_rate),
        "--audit", src_audit,
        "--routes", s1_routes_str,
        "--port", src_ctrl_port
    };
    if (!spawn_task(0, "source", spec.source_bin, src_args, "source", spec.input_src_file,
                    src_audit, std::atoi(src_ctrl_port.c_str()), false, false, nullptr))
    {
        return false;
    }

    if (spec.exactly_once)
    {
        start_monitor();
    }
    if (spec.autoscale_enabled)
    {
        start_autoscaler(spec.lw, spec.hw);
    }

    std::cout << "RainStorm run started (" << spec.num_stages << " stages, "
              << spec.tasks_per_stage << " tasks/stage)." << std::endl;
    return true;
}

bool RainStormLeader::spawn_task(int stage,
                                 const std::string &task_id,
                                 const std::string &proc_exe,
                                 const std::vector<std::string> &proc_args,
                                 const std::string &op_exe,
                                 const std::string &op_args,
                                 const std::string &audit_file,
                                 int worker_port,
                                 bool is_final,
                                 bool is_stateful,
                                 TaskInfo *out_info)
{
    if (vms.empty())
    {
        return false;
    }

    VMEndpoint target_vm;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        target_vm = vms[rr_index % vms.size()];
        rr_index++;
    }

    std::vector<std::string> parts;
    parts.push_back("SPAWN");
    parts.push_back(proc_exe);
    for (const std::string &a : proc_args)
    {
        parts.push_back(a);
    }
    std::string req = join_char(parts, '|');

    std::optional<std::string> reply = net::call(target_vm.ip, target_vm.agent_port, req, 3000);
    if (!reply.has_value())
    {
        audit_logger->log("SPAWN_FAILED task=" + task_id + " vm=" + std::to_string(target_vm.vm_id) +
                          " reason=rpc_timeout");
        return false;
    }

    std::vector<std::string> rparts = split_char(*reply, '|');
    if (rparts.size() < 2 || rparts[0] != "OK")
    {
        audit_logger->log("SPAWN_FAILED task=" + task_id + " vm=" + std::to_string(target_vm.vm_id) +
                          " reply=" + *reply);
        return false;
    }

    pid_t pid = static_cast<pid_t>(std::atoi(rparts[1].c_str()));

    TaskInfo info;
    info.task_id = task_id;
    info.stage = stage;
    info.vm_id = target_vm.vm_id;
    info.vm_ip = target_vm.ip;
    info.agent_port = target_vm.agent_port;
    info.worker_port = worker_port;
    info.pid = pid;
    info.proc_exe = proc_exe;
    info.proc_args = proc_args;
    info.op_exe = op_exe;
    info.op_args = op_args;
    info.audit_file = audit_file;
    info.is_final_stage = is_final;
    info.is_stateful = is_stateful;
    info.missed_pings = 0;

    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        active_tasks.push_back(info);
        all_tasks_history.push_back(info);
    }

    audit_logger->log("TASK_START task=" + task_id +
                      " stage=" + std::to_string(stage) +
                      " vm=VM" + std::to_string(info.vm_id) +
                      " pid=" + std::to_string(info.pid) +
                      " op_exe=" + info.op_exe +
                      " audit_file=" + info.audit_file);

    if (out_info != nullptr)
    {
        *out_info = info;
    }
    return true;
}

std::vector<RouteEntry> RainStormLeader::build_routes_for_stage_locked(int stage) const
{
    std::vector<RouteEntry> routes;
    for (const TaskInfo &t : active_tasks)
    {
        if (t.stage == stage && t.worker_port > 0)
        {
            routes.push_back(RouteEntry{t.task_id, t.vm_ip, t.worker_port});
        }
    }
    return routes;
}

void RainStormLeader::broadcast_routes_to_upstream(int target_stage)
{
    std::vector<RouteEntry> next_routes;
    std::vector<TaskInfo> upstream_tasks;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        next_routes = build_routes_for_stage_locked(target_stage);
        for (const TaskInfo &t : active_tasks)
        {
            if (t.stage == target_stage - 1 && t.worker_port > 0)
            {
                upstream_tasks.push_back(t);
            }
        }
    }

    std::string msg = "SET_ROUTES|" + serialize_routes(next_routes);
    for (const TaskInfo &u : upstream_tasks)
    {
        net::call(u.vm_ip, u.worker_port, msg, 1500);
    }
}

void RainStormLeader::start_monitor()
{
    if (monitor_running.exchange(true))
    {
        return;
    }
    monitor_thread = std::thread(&RainStormLeader::monitor_loop, this);
}

void RainStormLeader::stop_monitor()
{
    if (!monitor_running.exchange(false))
    {
        return;
    }
    if (monitor_thread.joinable())
    {
        monitor_thread.join();
    }
}

void RainStormLeader::start_autoscaler(double lw, double hw)
{
    autoscale_lw = lw;
    autoscale_hw = hw;
    if (autoscale_running.exchange(true))
    {
        return;
    }
    autoscale_thread = std::thread(&RainStormLeader::autoscaler_loop, this);
}

void RainStormLeader::stop_autoscaler()
{
    if (!autoscale_running.exchange(false))
    {
        return;
    }
    if (autoscale_thread.joinable())
    {
        autoscale_thread.join();
    }
}

bool RainStormLeader::restart_failed_task(const TaskInfo &failed)
{
    TaskInfo restarted;
    if (!spawn_task(failed.stage,
                    failed.task_id,
                    failed.proc_exe,
                    failed.proc_args,
                    failed.op_exe,
                    failed.op_args,
                    failed.audit_file,
                    failed.worker_port,
                    failed.is_final_stage,
                    failed.is_stateful,
                    &restarted))
    {
        return false;
    }

    audit_logger->log("TASK_RESTART task=" + restarted.task_id +
                      " stage=" + std::to_string(restarted.stage) +
                      " vm=VM" + std::to_string(restarted.vm_id) +
                      " pid=" + std::to_string(restarted.pid) +
                      " op_exe=" + restarted.op_exe +
                      " audit_file=" + restarted.audit_file);

    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    if (!restarted.is_final_stage && restarted.worker_port > 0)
    {
        std::vector<RouteEntry> down_routes;
        {
            std::lock_guard<std::mutex> lock(tasks_mx);
            down_routes = build_routes_for_stage_locked(restarted.stage + 1);
        }
        net::call(restarted.vm_ip, restarted.worker_port,
                  "SET_ROUTES|" + serialize_routes(down_routes), 1500);
    }
    broadcast_routes_to_upstream(restarted.stage);
    return true;
}

void RainStormLeader::monitor_loop()
{
    while (monitor_running)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        if (!monitor_running) break;

        std::vector<TaskInfo> snapshot = get_tasks();
        std::vector<TaskInfo> to_restart;

        for (const TaskInfo &t : snapshot)
        {
            if (t.stage <= 0 || t.worker_port <= 0)
            {
                continue;
            }

            std::optional<std::string> pong = net::call(t.vm_ip, t.worker_port, "PING", 400);
            std::lock_guard<std::mutex> lock(tasks_mx);
            for (size_t i = 0; i < active_tasks.size(); ++i)
            {
                if (active_tasks[i].task_id == t.task_id && active_tasks[i].pid == t.pid)
                {
                    if (pong.has_value() && *pong == "PONG")
                    {
                        active_tasks[i].missed_pings = 0;
                    }
                    else
                    {
                        active_tasks[i].missed_pings++;
                        if (active_tasks[i].missed_pings >= 5)
                        {
                            TaskInfo dead = active_tasks[i];
                            active_tasks.erase(active_tasks.begin() + static_cast<long>(i));
                            audit_logger->log("TASK_FAILED task=" + dead.task_id +
                                              " vm=VM" + std::to_string(dead.vm_id) +
                                              " pid=" + std::to_string(dead.pid));
                            to_restart.push_back(std::move(dead));
                        }
                    }
                    break;
                }
            }
        }

        for (const TaskInfo &dead : to_restart)
        {
            restart_failed_task(dead);
        }
    }
}

bool RainStormLeader::scale_up_stage(int stage, double avg_rate)
{
    // Find a template task from this stage to copy op_exe, op_args, final/stateful flags.
    TaskInfo tmpl;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        for (const TaskInfo &t : active_tasks)
        {
            if (t.stage == stage)
            {
                tmpl = t;
                found = true;
                break;
            }
        }
    }
    if (!found) return false;

    int seq = next_task_seq.fetch_add(1);
    std::string new_tid = "s" + std::to_string(stage) + "_t" + std::to_string(seq);
    int new_port = next_port_counter.fetch_add(1);
    std::string audit_file = "logs/worker_" + new_tid + "_" + current_run_id + ".log";

    std::vector<std::string> args = {
        "--task", new_tid,
        "--stage", std::to_string(stage),
        "--final", tmpl.is_final_stage ? "1" : "0",
        "--eo", "0", // Exactly-once is disabled during autoscaling per spec
        "--stateful", tmpl.is_stateful ? "1" : "0",
        "--batch", std::to_string(current_run.batch_size > 0 ? current_run.batch_size : 20),
        "--op", tmpl.op_exe,
        "--args", tmpl.op_args,
        "--audit", audit_file,
        "--port", std::to_string(new_port),
        "--dkvs-port", std::to_string(current_run.dkvs_port),
        "--dest", current_run.dkvs_dest_file
    };

    TaskInfo spawned;
    if (!spawn_task(stage, new_tid, tmpl.proc_exe, args, tmpl.op_exe, tmpl.op_args,
                    audit_file, new_port, tmpl.is_final_stage, tmpl.is_stateful, &spawned))
    {
        return false;
    }

    // Wait until the new worker's TCP server responds to PING before routing traffic to it.
    for (int i = 0; i < 20; ++i)
    {
        auto pong = net::call(spawned.vm_ip, spawned.worker_port, "PING", 200);
        if (pong.has_value() && *pong == "PONG") break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    if (!spawned.is_final_stage)
    {
        std::vector<RouteEntry> down_routes;
        {
            std::lock_guard<std::mutex> lock(tasks_mx);
            down_routes = build_routes_for_stage_locked(stage + 1);
        }
        net::call(spawned.vm_ip, spawned.worker_port,
                  "SET_ROUTES|" + serialize_routes(down_routes), 1500);
    }

    broadcast_routes_to_upstream(stage);

    audit_logger->log("AUTOSCALE UPSCALE stage=" + std::to_string(stage) +
                      " avg_rate=" + std::to_string(avg_rate) +
                      " hw=" + std::to_string(autoscale_hw) +
                      " started_task=" + new_tid);
    return true;
}

bool RainStormLeader::scale_down_stage(int stage, double avg_rate)
{
    // Remove the last task of `stage` from active_tasks FIRST so upstream stops sending to it.
    TaskInfo victim;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        int count = 0;
        long last_idx = -1;
        for (size_t i = 0; i < active_tasks.size(); ++i)
        {
            if (active_tasks[i].stage == stage)
            {
                ++count;
                last_idx = static_cast<long>(i);
            }
        }
        if (count <= 1 || last_idx < 0)
        {
            return false; // Always keep at least 1 task per stage
        }
        victim = active_tasks[static_cast<size_t>(last_idx)];
        active_tasks.erase(active_tasks.begin() + last_idx);
        found = true;
    }
    if (!found) return false;

    // 1. Update upstream routes immediately so no new tuples go to `victim`.
    broadcast_routes_to_upstream(stage);

    // 2. Drain in-flight tuples on `victim` before killing it (at-least-once guarantee).
    net::call(victim.vm_ip, victim.worker_port, "DRAIN", 2000);

    // 3. Stop the drained process via its Agent.
    net::call(victim.vm_ip, victim.agent_port, "KILL|" + std::to_string(victim.pid), 2000);

    audit_logger->log("AUTOSCALE DOWNSCALE stage=" + std::to_string(stage) +
                      " avg_rate=" + std::to_string(avg_rate) +
                      " lw=" + std::to_string(autoscale_lw) +
                      " stopped_task=" + victim.task_id);
    return true;
}

void RainStormLeader::autoscaler_loop()
{
    std::unordered_map<std::string, uint64_t> prev_counts;
    std::unordered_map<int, std::chrono::steady_clock::time_point> stage_prev_time;
    int tick = 0;

    while (autoscale_running)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        if (!autoscale_running) break;
        ++tick;

        std::vector<TaskInfo> snapshot = get_tasks();

        // Group active tasks by stage (skip stage 0 = Source and stateful stages).
        std::unordered_map<int, std::vector<TaskInfo>> by_stage;
        for (const TaskInfo &t : snapshot)
        {
            if (t.stage >= 1 && !t.is_stateful && t.worker_port > 0)
            {
                by_stage[t.stage].push_back(t);
            }
        }

        for (const auto &entry : by_stage)
        {
            int stage = entry.first;
            const std::vector<TaskInfo> &tasks = entry.second;
            if (tasks.empty()) continue;

            auto now = std::chrono::steady_clock::now();
            if (stage_prev_time.find(stage) == stage_prev_time.end())
            {
                stage_prev_time[stage] = now;
            }
            double elapsed_sec = std::chrono::duration<double>(now - stage_prev_time[stage]).count();
            stage_prev_time[stage] = now;

            double total_rate = 0.0;
            bool all_had_prev = (elapsed_sec > 0.05);
            for (const TaskInfo &t : tasks)
            {
                std::optional<std::string> resp = net::call(t.vm_ip, t.worker_port, "GET_STATS", 400);
                if (!resp.has_value()) continue;
                std::vector<std::string> p = split_char(*resp, '|');
                if (p.size() < 2 || p[0] != "STATS") continue;

                uint64_t curr = static_cast<uint64_t>(std::strtoull(p[1].c_str(), nullptr, 10));
                auto it = prev_counts.find(t.task_id);
                if (it == prev_counts.end())
                {
                    prev_counts[t.task_id] = curr;
                    all_had_prev = false;
                }
                else
                {
                    double task_rate = static_cast<double>(curr - it->second) / elapsed_sec;
                    it->second = curr;
                    total_rate += task_rate;
                    if (tick % 2 == 0)
                    {
                        audit_logger->log("RATE stage=" + std::to_string(stage) +
                                          " task=" + t.task_id +
                                          " tuples_per_sec=" + std::to_string(task_rate));
                    }
                }
            }

            if (!all_had_prev) continue;

            double avg_rate = total_rate / static_cast<double>(tasks.size());
            bool scaled = false;
            if (autoscale_hw > 0.0 && avg_rate > autoscale_hw)
            {
                scaled = scale_up_stage(stage, avg_rate);
            }
            else if (autoscale_lw > 0.0 && avg_rate < autoscale_lw && tasks.size() > 1)
            {
                scaled = scale_down_stage(stage, avg_rate);
            }

            // Only reset this stage's baseline after its scaling event finishes;
            // other stages continue to be evaluated independently.
            if (scaled)
            {
                for (const TaskInfo &t : tasks)
                {
                    prev_counts.erase(t.task_id);
                }
                stage_prev_time.erase(stage);
            }
        }
    }
}

std::vector<TaskInfo> RainStormLeader::get_tasks()
{
    std::lock_guard<std::mutex> lock(tasks_mx);
    return active_tasks;
}

void RainStormLeader::list_tasks()
{
    std::vector<TaskInfo> snapshot = get_tasks();
    std::cout << "=== list_tasks (" << snapshot.size() << " active) ===\n";
    for (const TaskInfo &t : snapshot)
    {
        std::cout << "VM" << t.vm_id
                  << " | PID=" << t.pid
                  << " | task=" << t.task_id
                  << " | stage=" << t.stage
                  << " | op_exe=" << t.op_exe
                  << " | audit_file=" << t.audit_file << "\n";
    }
    std::cout << "list_tasks completed." << std::endl;
}

bool RainStormLeader::kill_task(int vm_id, pid_t pid)
{
    const VMEndpoint *vm = find_vm(vm_id);
    if (vm == nullptr)
    {
        std::cout << "kill_task failed: unknown VM" << vm_id << std::endl;
        return false;
    }

    std::string req = "KILL|" + std::to_string(pid);
    std::optional<std::string> reply = net::call(vm->ip, vm->agent_port, req, 3000);
    bool ok = reply.has_value() && (*reply == "OK");

    if (ok)
    {
        if (!monitor_running)
        {
            std::lock_guard<std::mutex> lock(tasks_mx);
            for (size_t i = 0; i < active_tasks.size(); ++i)
            {
                if (active_tasks[i].vm_id == vm_id && active_tasks[i].pid == pid)
                {
                    audit_logger->log("TASK_KILLED task=" + active_tasks[i].task_id +
                                      " vm=VM" + std::to_string(vm_id) +
                                      " pid=" + std::to_string(pid));
                    active_tasks.erase(active_tasks.begin() + static_cast<long>(i));
                    break;
                }
            }
        }
        std::cout << "kill_task completed: VM" << vm_id << " PID=" << pid << std::endl;
    }
    else
    {
        std::cout << "kill_task failed: VM" << vm_id << " PID=" << pid << std::endl;
    }
    return ok;
}

bool RainStormLeader::dump_log(int vm_id, pid_t pid, const std::string &filename, DKVSClient &dkvs)
{
    std::string target_task_id;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        for (const TaskInfo &t : all_tasks_history)
        {
            if (t.vm_id == vm_id && t.pid == pid)
            {
                target_task_id = t.task_id;
                break;
            }
        }
    }
    if (target_task_id.empty())
    {
        std::cout << "dump_log failed: task not found for VM" << vm_id << " PID=" << pid << std::endl;
        return false;
    }

    const std::string wal_prefix = current_run.dkvs_dest_file.empty()
        ? target_task_id
        : (current_run.dkvs_dest_file + "_" + target_task_id);

    std::optional<std::string> meta = dkvs.Get(wal_prefix + "_meta");
    if (!meta.has_value())
    {
        std::cout << "dump_log failed: no DKVS log for " << target_task_id << std::endl;
        return false;
    }

    std::ofstream ofs(filename);
    if (!ofs.is_open())
    {
        std::cout << "dump_log failed: cannot open " << filename << std::endl;
        return false;
    }

    uint64_t count = static_cast<uint64_t>(std::strtoull(meta->c_str(), nullptr, 10));
    for (uint64_t seq = 0; seq < count; ++seq)
    {
        std::optional<std::string> chunk = dkvs.Get(wal_prefix + "_log_" + std::to_string(seq));
        if (chunk.has_value())
        {
            ofs << *chunk;
        }
    }
    ofs.close();
    std::cout << "dump_log completed: wrote " << target_task_id << " log to " << filename << std::endl;
    return true;
}

bool RainStormLeader::final_stage_output(const std::string &dkvs_dest_file,
                                         const std::string &out_filename,
                                         DKVSClient &dkvs)
{
    std::vector<TaskInfo> final_tasks;
    std::unordered_set<std::string> seen_ids;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        for (const TaskInfo &t : all_tasks_history)
        {
            if (t.is_final_stage && seen_ids.insert(t.task_id).second)
            {
                final_tasks.push_back(t);
            }
        }
    }

    std::ofstream ofs(out_filename);
    if (!ofs.is_open())
    {
        std::cout << "final_stage_output failed: cannot open " << out_filename << std::endl;
        return false;
    }

    for (const TaskInfo &t : final_tasks)
    {
        if (t.is_stateful)
        {
            std::optional<std::string> state = dkvs.Get(dkvs_dest_file + "_" + t.task_id + "_state");
            if (state.has_value())
            {
                ofs << *state;
            }
        }
        else
        {
            std::optional<std::string> meta = dkvs.Get(dkvs_dest_file + "_" + t.task_id + "_out_meta");
            if (!meta.has_value()) continue;
            uint64_t cnt = static_cast<uint64_t>(std::strtoull(meta->c_str(), nullptr, 10));
            for (uint64_t seq = 0; seq < cnt; ++seq)
            {
                std::optional<std::string> chunk = dkvs.Get(
                    dkvs_dest_file + "_" + t.task_id + "_out_" + std::to_string(seq));
                if (chunk.has_value())
                {
                    ofs << *chunk;
                }
            }
        }
    }
    ofs.close();
    std::cout << "final_stage_output completed: wrote " << out_filename << std::endl;
    return true;
}

void RainStormLeader::wait_source_done()
{
    TaskInfo src{};
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        for (const TaskInfo &t : active_tasks)
        {
            if (t.stage == 0)
            {
                src = t;
                found = true;
                break;
            }
        }
    }
    if (!found)
    {
        std::cout << "wait_source_done: no source task active." << std::endl;
        return;
    }

    // Poll Source process via its Agent until it finishes reading and streaming all tuples.
    while (true)
    {
        auto reply = net::call(src.vm_ip, src.agent_port, "CHECK|" + std::to_string(src.pid), 2000);
        if (reply.has_value() && *reply == "DEAD")
        {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    // Drain final-stage workers so all buffered DKVS outputs are flushed before stopping timer.
    std::vector<TaskInfo> finals;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        for (const TaskInfo &t : active_tasks)
        {
            if (t.is_final_stage && t.worker_port > 0)
            {
                finals.push_back(t);
            }
        }
    }

    uint64_t total_out = 0;
    for (const TaskInfo &f : finals)
    {
        net::call(f.vm_ip, f.worker_port, "DRAIN", 5000);
        auto st = net::call(f.vm_ip, f.worker_port, "GET_STATS", 2000);
        if (st.has_value())
        {
            auto p = split_char(*st, '|');
            if (p.size() >= 2 && p[0] == "STATS")
            {
                total_out += static_cast<uint64_t>(std::strtoull(p[1].c_str(), nullptr, 10));
            }
        }
    }

    double elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - run_start_time).count();
    double tps = (elapsed > 0.0) ? (static_cast<double>(total_out) / elapsed) : 0.0;

    std::cout << "RESULT|rainstorm|" << current_run.dkvs_dest_file
              << "|out_tuples=" << total_out
              << "|elapsed_sec=" << elapsed
              << "|tps=" << tps << std::endl;
}

void RainStormLeader::terminate_run()
{
    stop_autoscaler();
    stop_monitor();
    for (const VMEndpoint &vm : vms)
    {
        net::call(vm.ip, vm.agent_port, "KILL_ALL", 3000);
    }

    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        active_tasks.clear();
    }

    audit_logger->log("RUN_TERMINATED");
    std::cout << "terminate_run completed." << std::endl;
}

} // namespace rs

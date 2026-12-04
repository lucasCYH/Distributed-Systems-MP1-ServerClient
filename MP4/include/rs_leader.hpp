#pragma once

#include <sys/types.h>
#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <dkvs_client.hpp>
#include <rs_common.hpp>
#include <rs_tuple.hpp>

namespace rs {

// Represents one VM running a RainStormAgent.
struct VMEndpoint
{
    int vm_id;
    std::string ip;
    int agent_port;
};

// Metadata for one running RainStorm task (Source or Worker).
struct TaskInfo
{
    std::string task_id;
    int stage = 0;          // 0 for Source, 1..3 for processing stages
    int vm_id = 0;
    std::string vm_ip;
    int agent_port = 0;
    int worker_port = 0;    // TCP port of worker (or Source control port)
    pid_t pid = -1;
    std::string proc_exe;   // Binary launched by agent (e.g. bin/rs_worker)
    std::vector<std::string> proc_args;
    std::string op_exe;
    std::string op_args;
    std::string audit_file;
    bool is_final_stage = false;
    bool is_stateful = false;
    int missed_pings = 0;
};

// Parameters for launching a complete RainStorm job.
struct RunSpec
{
    int num_stages = 1;
    int tasks_per_stage = 3;
    std::vector<std::string> op_exes;
    std::vector<std::string> op_args;
    std::string input_src_file;
    std::string dkvs_dest_file;
    bool exactly_once = true;
    bool autoscale_enabled = false;
    int input_rate = 100;
    double lw = 0.0;
    double hw = 0.0;
    std::string worker_bin = "./bin/rs_worker";
    std::string source_bin = "./bin/rs_source";
    int base_worker_port = 9800;
    int dkvs_port = 9580;
    int batch_size = 20;
};

// RainStormLeader coordinates task placement, failure detection & restart,
// autoscaling (ResourceManager), routing table updates, and demo commands.
class RainStormLeader
{
public:
    RainStormLeader(std::vector<VMEndpoint> cluster_vms, const std::string &audit_log_path);
    ~RainStormLeader();

    // Launch a full RainStorm application across the cluster according to `spec`.
    bool start_run(const RunSpec &spec);

    // Spawn a single task process on the next VM (round-robin) via its RainStormAgent.
    bool spawn_task(int stage,
                    const std::string &task_id,
                    const std::string &proc_exe,
                    const std::vector<std::string> &proc_args,
                    const std::string &op_exe,
                    const std::string &op_args,
                    const std::string &audit_file,
                    int worker_port = 0,
                    bool is_final = false,
                    bool is_stateful = false,
                    TaskInfo *out_info = nullptr);

    // Broadcast updated routes for `target_stage` to its upstream stage (target_stage - 1).
    void broadcast_routes_to_upstream(int target_stage);

    // Start/stop background failure-detection monitor (detects failures within ~1.5-2s).
    void start_monitor();
    void stop_monitor();

    // Start/stop background ResourceManager autoscaler (scales within <= 3s).
    void start_autoscaler(double lw, double hw);
    void stop_autoscaler();

    // Return a snapshot of all currently tracked active tasks.
    std::vector<TaskInfo> get_tasks();

    // Demo command: query and print all active streaming tasks.
    void list_tasks();

    // Demo command: abruptly kill a task via SIGKILL on the specified VM.
    bool kill_task(int vm_id, pid_t pid);

    // Demo command: concatenate a task's DKVS log entries into `filename`.
    bool dump_log(int vm_id, pid_t pid, const std::string &filename, DKVSClient &dkvs);

    // Demo command: reconstitute final stage output from DKVS into `out_filename`.
    bool final_stage_output(const std::string &dkvs_dest_file,
                            const std::string &out_filename,
                            DKVSClient &dkvs);

    // Demo command: shut down all RainStorm processes across all VMs.
    void terminate_run();

    // Benchmark helper: wait until Source exits, drain final stage, and print RESULT|rainstorm|...
    void wait_source_done();

    AuditLogger &audit() { return *audit_logger; }

private:
    const VMEndpoint *find_vm(int vm_id) const;
    void monitor_loop();
    void autoscaler_loop();
    bool restart_failed_task(const TaskInfo &failed);
    bool scale_up_stage(int stage, double avg_rate);
    bool scale_down_stage(int stage, double avg_rate);
    std::vector<RouteEntry> build_routes_for_stage_locked(int stage) const;

    std::vector<VMEndpoint> vms;
    size_t rr_index;
    std::mutex tasks_mx;
    std::vector<TaskInfo> active_tasks;
    std::vector<TaskInfo> all_tasks_history;
    std::unique_ptr<AuditLogger> audit_logger;

    RunSpec current_run;
    std::string current_run_id;
    std::chrono::steady_clock::time_point run_start_time;
    std::atomic<int> next_port_counter;
    std::atomic<int> next_task_seq;

    std::atomic<bool> monitor_running;
    std::thread monitor_thread;

    std::atomic<bool> autoscale_running;
    double autoscale_lw;
    double autoscale_hw;
    std::thread autoscale_thread;
};

} // namespace rs

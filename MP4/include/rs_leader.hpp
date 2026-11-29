#pragma once

#include <sys/types.h>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include <rs_common.hpp>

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
    int stage;          // 0 for Source, 1..3 for processing stages
    int vm_id;
    std::string vm_ip;
    int agent_port;
    pid_t pid;
    std::string op_exe;
    std::string op_args;
    std::string audit_file;
};

// RainStormLeader coordinates task placement, task tracking, and demo commands
// (list_tasks, kill_task, terminate_run, and later failure recovery / autoscaling).
class RainStormLeader
{
public:
    RainStormLeader(std::vector<VMEndpoint> cluster_vms, const std::string &audit_log_path);

    // Spawn a task process on the next VM (round-robin) via its RainStormAgent.
    // Returns true and populates `out_info` on success.
    bool spawn_task(int stage,
                    const std::string &task_id,
                    const std::string &proc_exe,
                    const std::vector<std::string> &proc_args,
                    const std::string &op_exe,
                    const std::string &op_args,
                    const std::string &audit_file,
                    TaskInfo *out_info = nullptr);

    // Return a snapshot of all currently tracked tasks.
    std::vector<TaskInfo> get_tasks();

    // Demo command: query and print all active streaming tasks.
    void list_tasks();

    // Demo command: abruptly kill a task via SIGKILL on the specified VM.
    bool kill_task(int vm_id, pid_t pid);

    // Demo command: shut down all RainStorm processes across all VMs.
    void terminate_run();

    // Access the leader's audit logger.
    AuditLogger &audit() { return *audit_logger; }

private:
    const VMEndpoint *find_vm(int vm_id) const;

    std::vector<VMEndpoint> vms;
    size_t rr_index; // Round-robin index for even task placement across VMs
    std::mutex tasks_mx;
    std::vector<TaskInfo> active_tasks;
    std::unique_ptr<AuditLogger> audit_logger;
};

} // namespace rs

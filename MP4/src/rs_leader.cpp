#include <rs_leader.hpp>

#include <iostream>
#include <optional>

namespace rs {

RainStormLeader::RainStormLeader(std::vector<VMEndpoint> cluster_vms,
                                 const std::string &audit_log_path)
    : vms(std::move(cluster_vms)),
      rr_index(0),
      audit_logger(std::make_unique<AuditLogger>(audit_log_path))
{
    audit_logger->log("LEADER_INIT vms=" + std::to_string(vms.size()));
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

bool RainStormLeader::spawn_task(int stage,
                                 const std::string &task_id,
                                 const std::string &proc_exe,
                                 const std::vector<std::string> &proc_args,
                                 const std::string &op_exe,
                                 const std::string &op_args,
                                 const std::string &audit_file,
                                 TaskInfo *out_info)
{
    if (vms.empty())
    {
        return false;
    }

    // Pick the next VM using round-robin placement so tasks are spread evenly.
    VMEndpoint target_vm;
    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        target_vm = vms[rr_index % vms.size()];
        rr_index++;
    }

    // Build SPAWN|<proc_exe>|<arg1>|<arg2>... message for the remote agent.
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
    info.pid = pid;
    info.op_exe = op_exe;
    info.op_args = op_args;
    info.audit_file = audit_file;

    {
        std::lock_guard<std::mutex> lock(tasks_mx);
        active_tasks.push_back(info);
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
        std::cout << "kill_task completed: VM" << vm_id << " PID=" << pid << std::endl;
    }
    else
    {
        std::cout << "kill_task failed: VM" << vm_id << " PID=" << pid << std::endl;
    }
    return ok;
}

void RainStormLeader::terminate_run()
{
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

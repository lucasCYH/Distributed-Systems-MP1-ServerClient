#include <rs_agent.hpp>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>

namespace rs {

RainStormAgent::RainStormAgent(int vm_id) : self_vm_id(vm_id) {}

RainStormAgent::~RainStormAgent()
{
    stop();
}

int RainStormAgent::start(int port)
{
    // Bind TCP server and route incoming requests to handle_request().
    return server.start(port, [this](const std::string &req) {
        return handle_request(req);
    });
}

void RainStormAgent::stop()
{
    server.stop();
    kill_all_processes();
}

void RainStormAgent::reap_finished_locked()
{
    // Non-blocking waitpid(-1, WNOHANG) reaps any exited child so no zombies remain.
    int status = 0;
    while (true)
    {
        pid_t done = ::waitpid(-1, &status, WNOHANG);
        if (done <= 0)
        {
            break;
        }
        auto it = std::find(child_pids.begin(), child_pids.end(), done);
        if (it != child_pids.end())
        {
            child_pids.erase(it);
        }
    }
}

pid_t RainStormAgent::spawn_process(const std::string &exe, const std::vector<std::string> &args)
{
    if (exe.empty())
    {
        return -1;
    }

    pid_t pid = ::fork();
    if (pid < 0)
    {
        return -1;
    }

    if (pid == 0)
    {
        // Child process: build argv array [exe, arg1, arg2, ..., nullptr] for execvp.
        std::vector<char *> argv_exec;
        argv_exec.push_back(const_cast<char *>(exe.c_str()));
        for (const std::string &a : args)
        {
            argv_exec.push_back(const_cast<char *>(a.c_str()));
        }
        argv_exec.push_back(nullptr);

        ::execvp(exe.c_str(), argv_exec.data());
        // execvp only returns if it failed.
        std::_Exit(127);
    }

    // Parent process: record child PID.
    std::lock_guard<std::mutex> lock(children_mx);
    reap_finished_locked();
    child_pids.push_back(pid);
    return pid;
}

bool RainStormAgent::kill_process(pid_t pid)
{
    if (pid <= 0)
    {
        return false;
    }

    // Send SIGKILL for an abrupt (non-graceful) termination as required by kill_task.
    if (::kill(pid, SIGKILL) != 0)
    {
        return false;
    }

    // Reap the killed process synchronously so it does not stay a zombie.
    int status = 0;
    ::waitpid(pid, &status, 0);

    std::lock_guard<std::mutex> lock(children_mx);
    auto it = std::find(child_pids.begin(), child_pids.end(), pid);
    if (it != child_pids.end())
    {
        child_pids.erase(it);
    }
    return true;
}

int RainStormAgent::kill_all_processes()
{
    std::lock_guard<std::mutex> lock(children_mx);
    reap_finished_locked();

    int killed = 0;
    for (pid_t pid : child_pids)
    {
        if (::kill(pid, SIGKILL) == 0)
        {
            int status = 0;
            ::waitpid(pid, &status, 0);
            ++killed;
        }
    }
    child_pids.clear();
    return killed;
}

bool RainStormAgent::is_process_alive(pid_t pid)
{
    if (pid <= 0)
    {
        return false;
    }
    std::lock_guard<std::mutex> lock(children_mx);
    reap_finished_locked();

    auto it = std::find(child_pids.begin(), child_pids.end(), pid);
    if (it == child_pids.end())
    {
        return false;
    }
    // kill(pid, 0) checks existence without sending an actual signal.
    return ::kill(pid, 0) == 0;
}

std::string RainStormAgent::handle_request(const std::string &req)
{
    // Protocol uses '|' as field delimiter: CMD|field1|field2...
    std::vector<std::string> parts = split_char(req, '|');
    if (parts.empty())
    {
        return "ERR|empty_request";
    }

    const std::string &cmd = parts[0];
    if (cmd == "PING")
    {
        return "PONG|" + std::to_string(self_vm_id);
    }
    if (cmd == "SPAWN")
    {
        if (parts.size() < 2 || parts[1].empty())
        {
            return "ERR|missing_exe";
        }
        std::vector<std::string> args;
        for (size_t i = 2; i < parts.size(); ++i)
        {
            args.push_back(parts[i]);
        }
        pid_t pid = spawn_process(parts[1], args);
        if (pid < 0)
        {
            return "ERR|fork_failed";
        }
        return "OK|" + std::to_string(pid);
    }
    if (cmd == "KILL")
    {
        if (parts.size() < 2)
        {
            return "ERR|missing_pid";
        }
        pid_t pid = static_cast<pid_t>(std::atoi(parts[1].c_str()));
        return kill_process(pid) ? "OK" : "ERR|kill_failed";
    }
    if (cmd == "KILL_ALL")
    {
        int n = kill_all_processes();
        return "OK|" + std::to_string(n);
    }
    if (cmd == "CHECK")
    {
        if (parts.size() < 2)
        {
            return "ERR|missing_pid";
        }
        pid_t pid = static_cast<pid_t>(std::atoi(parts[1].c_str()));
        return is_process_alive(pid) ? "ALIVE" : "DEAD";
    }

    return "ERR|unknown_cmd";
}

} // namespace rs

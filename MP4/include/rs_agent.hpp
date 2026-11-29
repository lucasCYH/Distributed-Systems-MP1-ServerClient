#pragma once

#include <sys/types.h>
#include <mutex>
#include <string>
#include <vector>
#include <rs_common.hpp>

namespace rs {

// Default TCP port for the per-VM RainStorm Agent daemon.
constexpr int DEFAULT_AGENT_PORT = 9700;

// RainStormAgent runs on each VM and manages local RainStorm child processes
// (spawning via fork/exec, abrupt termination via SIGKILL, and liveness checks).
class RainStormAgent
{
public:
    explicit RainStormAgent(int vm_id);
    ~RainStormAgent();

    // Start listening on `port` (0 = ephemeral port). Returns bound port or -1.
    int start(int port = DEFAULT_AGENT_PORT);

    // Stop the TCP server and kill any remaining child processes.
    void stop();

    int port() const { return server.port(); }

    // Direct local operations (also invoked by the TCP request handler).
    pid_t spawn_process(const std::string &exe, const std::vector<std::string> &args);
    bool kill_process(pid_t pid);
    int kill_all_processes();
    bool is_process_alive(pid_t pid);

private:
    std::string handle_request(const std::string &req);
    void reap_finished_locked();

    int self_vm_id;
    net::TcpServer server;
    std::mutex children_mx;
    std::vector<pid_t> child_pids;
};

} // namespace rs

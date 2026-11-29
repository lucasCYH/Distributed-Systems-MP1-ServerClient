// Entry point for the RainStorm Leader CLI.
// Usage: ./bin/rs_leader [-c <machines_config>] [-p <agent_port>]

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>
#include <machine.hpp>
#include <rs_agent.hpp>
#include <rs_common.hpp>
#include <rs_leader.hpp>

int main(int argc, char **argv)
{
    std::signal(SIGPIPE, SIG_IGN);

    std::string config_path = REMOTE_MACHINES_PATH;
    int agent_port = rs::DEFAULT_AGENT_PORT;

    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        if ((arg == "-c" || arg == "--config") && i + 1 < argc)
        {
            config_path = argv[++i];
        }
        else if (arg == "-p" && i + 1 < argc)
        {
            agent_port = std::atoi(argv[++i]);
        }
    }

    // Load cluster VMs using MP3's machine config helper.
    std::vector<machine_config> machines = read_all_machine_config(config_path);
    std::vector<rs::VMEndpoint> vms;
    for (const machine_config &m : machines)
    {
        vms.push_back(rs::VMEndpoint{m.id, m.ip, agent_port});
    }

    std::string log_path = "logs/leader_" + rs::iso_timestamp_now() + ".log";
    rs::RainStormLeader leader(vms, log_path);

    std::cout << "RainStorm Leader ready (" << vms.size() << " VMs). "
              << "Commands: list_tasks | kill_task <vm_id> <pid> | terminate_run | quit\n";

    std::string line;
    while (std::cout << "> " << std::flush && std::getline(std::cin, line))
    {
        std::istringstream iss(line);
        std::string cmd;
        if (!(iss >> cmd))
        {
            continue;
        }
        if (cmd == "list_tasks")
        {
            leader.list_tasks();
        }
        else if (cmd == "kill_task")
        {
            int vm_id = 0;
            pid_t pid = 0;
            if (iss >> vm_id >> pid)
            {
                leader.kill_task(vm_id, pid);
            }
            else
            {
                std::cout << "Usage: kill_task <vm_id> <pid>\n";
            }
        }
        else if (cmd == "terminate_run")
        {
            leader.terminate_run();
        }
        else if (cmd == "quit" || cmd == "exit")
        {
            break;
        }
        else
        {
            std::cout << "Unknown command: " << cmd << "\n";
        }
    }
    return 0;
}

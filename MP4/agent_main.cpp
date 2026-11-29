// Entry point for the per-VM RainStorm Agent daemon.
// Usage: ./bin/rs_agent -i <vm_id> [-p <port>]

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <rs_agent.hpp>

int main(int argc, char **argv)
{
    std::signal(SIGPIPE, SIG_IGN);

    int vm_id = -1;
    int port = rs::DEFAULT_AGENT_PORT;

    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        if (arg == "-i" && i + 1 < argc)
        {
            vm_id = std::atoi(argv[++i]);
        }
        else if (arg == "-p" && i + 1 < argc)
        {
            port = std::atoi(argv[++i]);
        }
        else
        {
            std::cerr << "Usage: " << argv[0] << " -i <vm_id> [-p <port>]\n";
            return 1;
        }
    }

    if (vm_id < 0)
    {
        std::cerr << "Missing -i <vm_id>\n";
        return 1;
    }

    rs::RainStormAgent agent(vm_id);
    int bound = agent.start(port);
    if (bound < 0)
    {
        std::cerr << "Failed to bind agent on port " << port << "\n";
        return 1;
    }

    std::cout << "RainStorm Agent VM" << vm_id << " listening on port " << bound << std::endl;

    // Keep daemon alive until terminated.
    while (true)
    {
        std::this_thread::sleep_for(std::chrono::hours(1));
    }
    return 0;
}

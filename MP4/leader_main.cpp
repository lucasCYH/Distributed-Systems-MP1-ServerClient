// Entry point for the RainStorm Leader CLI.
// Usage:
//   ./bin/rs_leader [-c <machines_config>] [-p <agent_port>] [--dkvs-port <p>]
//
// Inside CLI (or passed as positional RainStorm args):
//   RainStorm <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> ...
//             <input_src_file> <DKVS_dest_file> <exactly_once:true|false>
//             <autoscale_enabled:true|false> <INPUT_RATE> [<LW> <HW>]

#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <sstream>
#include <string>
#include <unistd.h>
#include <vector>

#include <dkvs_client.hpp>
#include <machine.hpp>
#include <rs_agent.hpp>
#include <rs_common.hpp>
#include <rs_leader.hpp>

// Parse a RainStorm invocation token list into a RunSpec.
// Expected tokens[0] == "RainStorm" (optional if called directly).
static bool parse_rainstorm_tokens(const std::vector<std::string> &tokens,
                                   int dkvs_port,
                                   rs::RunSpec &spec)
{
    size_t idx = 0;
    if (idx < tokens.size() && tokens[idx] == "RainStorm")
    {
        ++idx;
    }
    if (tokens.size() - idx < 2)
    {
        return false;
    }

    spec.num_stages = std::atoi(tokens[idx++].c_str());
    spec.tasks_per_stage = std::atoi(tokens[idx++].c_str());
    spec.dkvs_port = dkvs_port;

    if (spec.num_stages < 1 || spec.num_stages > 3 || spec.tasks_per_stage < 1)
    {
        return false;
    }

    size_t needed_ops = static_cast<size_t>(spec.num_stages) * 2;
    if (tokens.size() - idx < needed_ops + 5)
    {
        return false;
    }

    spec.op_exes.clear();
    spec.op_args.clear();
    for (int s = 0; s < spec.num_stages; ++s)
    {
        spec.op_exes.push_back(tokens[idx++]);
        spec.op_args.push_back(tokens[idx++]);
    }

    spec.input_src_file = tokens[idx++];
    spec.dkvs_dest_file = tokens[idx++];
    spec.exactly_once = (tokens[idx++] == "true");
    spec.autoscale_enabled = (tokens[idx++] == "true");
    spec.input_rate = std::atoi(tokens[idx++].c_str());

    if (idx + 1 < tokens.size())
    {
        spec.lw = std::atof(tokens[idx++].c_str());
        spec.hw = std::atof(tokens[idx++].c_str());
    }
    if (std::filesystem::exists("./MP4/bin/rs_worker"))
    {
        spec.worker_bin = "./MP4/bin/rs_worker";
        spec.source_bin = "./MP4/bin/rs_source";
    }
    return true;
}

// Tokenize a command line respecting double quotes (so op_args like "Bicycle --key-col 2" stay together).
static std::vector<std::string> tokenize_shell_line(const std::string &line)
{
    std::vector<std::string> out;
    std::string cur;
    bool in_quotes = false;
    bool has_token = false;

    for (size_t i = 0; i < line.size(); ++i)
    {
        char c = line[i];
        if (c == '"')
        {
            in_quotes = !in_quotes;
            has_token = true;
        }
        else if (std::isspace(static_cast<unsigned char>(c)) && !in_quotes)
        {
            if (has_token)
            {
                out.push_back(cur);
                cur.clear();
                has_token = false;
            }
        }
        else
        {
            cur.push_back(c);
            has_token = true;
        }
    }
    if (has_token)
    {
        out.push_back(cur);
    }
    return out;
}

int main(int argc, char **argv)
{
    std::signal(SIGPIPE, SIG_IGN);

    std::string config_path = REMOTE_MACHINES_PATH;
    int agent_port = rs::DEFAULT_AGENT_PORT;
    int dkvs_port = 9580;
    std::vector<std::string> startup_tokens;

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
        else if (arg == "--dkvs-port" && i + 1 < argc)
        {
            dkvs_port = std::atoi(argv[++i]);
        }
        else
        {
            for (int j = i; j < argc; ++j)
            {
                startup_tokens.push_back(argv[j]);
            }
            break;
        }
    }

    std::vector<machine_config> machines = read_all_machine_config(config_path);
    std::vector<rs::VMEndpoint> vms;
    for (const machine_config &m : machines)
    {
        vms.push_back(rs::VMEndpoint{m.id, m.ip, agent_port});
    }

    std::string log_path = "logs/leader_" + rs::iso_timestamp_now() + ".log";
    rs::RainStormLeader leader(vms, log_path);
    DKVSClient dkvs("127.0.0.1", dkvs_port);

    if (!startup_tokens.empty())
    {
        rs::RunSpec spec;
        if (parse_rainstorm_tokens(startup_tokens, dkvs_port, spec))
        {
            leader.start_run(spec);
        }
        else
        {
            std::cerr << "Invalid RainStorm startup arguments.\n";
        }
    }

    std::cout << "RainStorm Leader ready (" << vms.size() << " VMs). "
              << "Commands: RainStorm ... | list_tasks | kill_task <vm_id> <pid> | "
              << "dump_log <vm_id> <pid> <file> | final_stage_output <dest> | terminate_run | quit\n";

    bool interactive = (::isatty(STDIN_FILENO) != 0);
    std::string line;
    while (true)
    {
        if (interactive)
        {
            std::cout << "> " << std::flush;
        }
        if (!std::getline(std::cin, line))
        {
            break;
        }
        std::vector<std::string> tokens = tokenize_shell_line(line);
        if (tokens.empty())
        {
            continue;
        }

        const std::string &cmd = tokens[0];
        if (cmd == "RainStorm")
        {
            rs::RunSpec spec;
            if (parse_rainstorm_tokens(tokens, dkvs_port, spec))
            {
                leader.start_run(spec);
            }
            else
            {
                std::cout << "Usage: RainStorm <Nstages> <Mtasks> <op1> <args1> ... "
                          << "<src> <dest> <eo:true|false> <autoscale:true|false> <rate> [<LW> <HW>]\n";
            }
        }
        else if (cmd == "list_tasks")
        {
            leader.list_tasks();
        }
        else if (cmd == "kill_task" && tokens.size() >= 3)
        {
            leader.kill_task(std::atoi(tokens[1].c_str()),
                             static_cast<pid_t>(std::atoi(tokens[2].c_str())));
        }
        else if (cmd == "dump_log" && tokens.size() >= 4)
        {
            leader.dump_log(std::atoi(tokens[1].c_str()),
                            static_cast<pid_t>(std::atoi(tokens[2].c_str())),
                            tokens[3], dkvs);
        }
        else if (cmd == "final_stage_output" && tokens.size() >= 2)
        {
            leader.final_stage_output(tokens[1], tokens[1], dkvs);
        }
        else if (cmd == "terminate_run")
        {
            leader.terminate_run();
        }
        else if (cmd == "wait_done")
        {
            leader.wait_source_done();
        }
        else if (cmd == "quit" || cmd == "exit")
        {
            break;
        }
        else
        {
            std::cout << "Unknown or incomplete command: " << cmd << "\n";
        }
    }
    return 0;
}

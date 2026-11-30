// Entry point for the RainStorm Source process.
// Usage: ./bin/rs_source --file <input_csv> --rate <tuples_per_sec>
//        --audit <file> --routes <serialized_stage1_routes> [--port <ctrl_port>]

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <rs_source.hpp>

int main(int argc, char **argv)
{
    std::signal(SIGPIPE, SIG_IGN);

    rs::SourceConfig cfg;
    std::string init_routes;

    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        bool has_val = (i + 1 < argc);
        if (arg == "--file" && has_val)        cfg.input_file = argv[++i];
        else if (arg == "--rate" && has_val)   cfg.input_rate = std::atoi(argv[++i]);
        else if (arg == "--audit" && has_val)  cfg.audit_file = argv[++i];
        else if (arg == "--routes" && has_val) init_routes = argv[++i];
        else if (arg == "--port" && has_val)   cfg.control_port = std::atoi(argv[++i]);
    }

    if (cfg.input_file.empty() || cfg.audit_file.empty() || init_routes.empty())
    {
        std::cerr << "Missing required source arguments (--file, --audit, --routes)\n";
        return 1;
    }

    rs::RainStormSource source(cfg);
    source.set_routes(rs::deserialize_routes(init_routes));
    source.start_control_server();

    uint64_t sent = source.run();
    std::cout << "Source finished sending " << sent << " lines." << std::endl;
    return 0;
}

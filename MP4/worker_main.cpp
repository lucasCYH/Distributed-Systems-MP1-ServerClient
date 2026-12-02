// Entry point for a RainStorm Worker process.
// Usage: ./bin/rs_worker --task <id> --stage <n> --final <0|1>
//        --op <exe> --args <args> --audit <file> [--port <p>]
//        [--dkvs-port <p>] [--dest <prefix>] [--routes <serialized>]

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <rs_worker.hpp>

int main(int argc, char **argv)
{
    std::signal(SIGPIPE, SIG_IGN);

    rs::WorkerConfig cfg;
    std::string init_routes;

    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        bool has_val = (i + 1 < argc);
        if (arg == "--task" && has_val)           cfg.task_id = argv[++i];
        else if (arg == "--stage" && has_val)     cfg.stage = std::atoi(argv[++i]);
        else if (arg == "--final" && has_val)     cfg.is_final_stage = (std::atoi(argv[++i]) != 0);
        else if (arg == "--eo" && has_val)        cfg.exactly_once = (std::atoi(argv[++i]) != 0);
        else if (arg == "--stateful" && has_val)  cfg.is_stateful = (std::atoi(argv[++i]) != 0);
        else if (arg == "--batch" && has_val)     cfg.batch_size = std::atoi(argv[++i]);
        else if (arg == "--op" && has_val)        cfg.op_exe = argv[++i];
        else if (arg == "--args" && has_val)      cfg.op_args = argv[++i];
        else if (arg == "--audit" && has_val)     cfg.audit_file = argv[++i];
        else if (arg == "--port" && has_val)      cfg.listen_port = std::atoi(argv[++i]);
        else if (arg == "--dkvs-port" && has_val) cfg.dkvs_port = std::atoi(argv[++i]);
        else if (arg == "--dest" && has_val)      cfg.dkvs_dest_file = argv[++i];
        else if (arg == "--routes" && has_val)    init_routes = argv[++i];
    }

    if (cfg.task_id.empty() || cfg.op_exe.empty() || cfg.audit_file.empty())
    {
        std::cerr << "Missing required worker arguments (--task, --op, --audit)\n";
        return 1;
    }

    rs::RainStormWorker worker(cfg);
    if (!init_routes.empty())
    {
        worker.set_routes(rs::deserialize_routes(init_routes));
    }

    int bound = worker.start();
    if (bound < 0)
    {
        std::cerr << "Worker failed to start\n";
        return 1;
    }

    std::cout << "Worker " << cfg.task_id << " listening on port " << bound << std::endl;
    while (true)
    {
        std::this_thread::sleep_for(std::chrono::hours(1));
    }
    return 0;
}

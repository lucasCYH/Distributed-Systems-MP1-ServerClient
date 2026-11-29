#include <csignal>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <machine.hpp>
#include <orchestrator.hpp>

extern std::string INTRODUCER_IP;
extern std::string INTRODUCER_PORT;

struct Options {
    int machine_id = -1;
    bool cli = false;   // --cli: command loop on stdin; otherwise only serve
    std::string config_path = REMOTE_MACHINES_PATH;
};

static std::string parse_args(int argc, char** argv, Options& opt) {
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        bool has_value = i + 1 < argc;
        if (arg == "-i" && has_value)                              opt.machine_id = std::atoi(argv[++i]);
        else if ((arg == "-c" || arg == "--config") && has_value)  opt.config_path = argv[++i];
        else if (arg == "--cli")                                   opt.cli = true;
        else if (arg == "--remote")                                opt.cli = false;  // old flag, same as no flag
        else return "bad argument: " + arg;
    }
    if (opt.machine_id < 0) return "missing -i <machine_id>";
    return "";
}

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);

    Options opt;
    if (std::string err = parse_args(argc, argv, opt); !err.empty()) {
        std::cerr << err << "\nUsage: " << argv[0] << " -i <id> [-c <config>] [--cli]\n"
                  << "  --cli   type commands (put, get, ls, ...) after the node starts\n";
        return 1;
    }

    try {
        // Machine 1 是 introducer
        machine_config intro = read_machine_config(1, opt.config_path);
        INTRODUCER_IP = intro.ip;
        INTRODUCER_PORT = intro.port;

        Orchestrator orchistrator(opt.machine_id);
        orchistrator.serve();   // gossip + KV server on background threads, also in --cli mode

        if (!opt.cli) {
            std::cout << "machine " << opt.machine_id
                      << " serving (run with --cli to type commands)" << std::endl;
            for (;;) std::this_thread::sleep_for(std::chrono::hours(1));
        } else {
            orchistrator.cli();
        }
    } catch (const std::exception& e) {
        std::cerr << "setup failed: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
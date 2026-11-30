// Minimal test helpers shared by the MP3 tests.
//
// Usage inside a test file:
//   TEST(my_case) { CHECK(x); CHECK_EQ(a, b); }
//   int main(int argc, char** argv) { return tu::run_all("suite", argc, argv); }
//
// Run one case only:  MP3/bin/tests/test_kvstore strong_get
// (runs every case whose name contains the given text)
#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <connection.hpp>
#include <node.hpp>

inline std::ostream &operator<<(std::ostream &o, Status s) {
    switch (s) {
    case Status::OK:        return o << "OK";
    case Status::NOT_FOUND: return o << "NOT_FOUND";
    case Status::TIMEOUT:   return o << "TIMEOUT";
    case Status::ERROR:     return o << "ERROR";
    }
    return o << "Status(" << int(s) << ")";
}

inline std::ostream &operator<<(std::ostream &o, const Tag &t) {
    return o << "{ts=" << t.ts << ", node=" << t.node_id << "}";
}

namespace tu {

struct Case {
    const char *name;
    void (*fn)();
};

inline std::vector<Case> &registry() {
    static std::vector<Case> r;
    return r;
}

struct Register {
    Register(const char *name, void (*fn)()) { registry().push_back({name, fn}); }
};

inline int &failed_checks() {
    static int n = 0;
    return n;
}

// Printable form of a value; long or binary strings are shortened.
template <class T> std::string show(const T &v) {
    std::ostringstream o;
    o << v;
    return o.str();
}
inline std::string show(const std::string &s) {
    std::string out = "\"";
    for (size_t i = 0; i < s.size() && i < 40; ++i) {
        unsigned char c = s[i];
        if (c >= 32 && c < 127) out += char(c);
        else { char b[8]; std::snprintf(b, sizeof b, "\\x%02x", c); out += b; }
    }
    out += s.size() > 40 ? "...\"" : "\"";
    return out + " (" + std::to_string(s.size()) + " bytes)";
}
inline std::string show(const char *s) { return show(std::string(s)); }

inline void fail(const char *file, int line, const std::string &msg) {
    ++failed_checks();
    std::cout << "    FAIL " << file << ":" << line << ": " << msg << "\n";
}

// Runs every registered case (or those matching argv[1]) and exits.
// Uses _Exit so detached server threads don't race with static destructors.
inline int run_all(const char *suite, int argc, char **argv) {
    // Same as main.cpp: a peer closing the socket must not kill the process.
    std::signal(SIGPIPE, SIG_IGN);
    std::string filter = argc > 1 ? argv[1] : "";
    int passed = 0, failed = 0;
    std::cout << "=== " << suite << " ===\n";
    for (const Case &c : registry()) {
        if (!filter.empty() && std::string(c.name).find(filter) == std::string::npos)
            continue;
        std::cout << "[ RUN  ] " << c.name << std::endl;
        int before = failed_checks();
        auto start = std::chrono::steady_clock::now();
        try {
            c.fn();
        } catch (const std::exception &e) {
            fail(__FILE__, __LINE__, std::string("uncaught exception: ") + e.what());
        }
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - start).count();
        bool ok = failed_checks() == before;
        (ok ? passed : failed)++;
        std::cout << (ok ? "[  OK  ] " : "[ FAIL ] ") << c.name << " (" << ms << " ms)" << std::endl;
    }
    std::cout << "--- " << suite << ": " << passed << " passed, " << failed << " failed\n\n";
    std::fflush(stdout);
    std::_Exit(failed == 0 ? 0 : 1);
}

// ---- helpers for tests that need sockets / storage ----

// Ports below the OS ephemeral range, offset by pid so reruns don't collide.
inline int next_port() {
    static int port = 20000 + static_cast<int>(getpid() % 500) * 20;
    return port++;
}

inline bool port_accepts(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    bool ok = connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof addr) == 0;
    close(fd);
    return ok;
}

// Starts rpc::Serve on a background thread and waits until it accepts.
// rpc::Serve never returns, so the server lives until the test binary exits.
inline void start_server(int port, std::function<Response(const Request &)> handler) {
    std::thread([port, handler] { rpc::Serve(static_cast<uint16_t>(port), handler); }).detach();
    for (int i = 0; i < 200; ++i) {
        if (port_accepts(port)) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    throw std::runtime_error("server did not start on port " + std::to_string(port));
}

inline Node local_node(int port, int node_id = 0) {
    Node n;
    n.ip = "127.0.0.1";
    n.port = std::to_string(port);
    n.node_id = node_id;
    n.state = MachineState::Alive;
    return n;
}

// Fresh, empty directory under MP3/bin/tests/tmp (tests run from the repo root).
inline std::string tmp_dir(const std::string &name) {
    std::string dir = "MP4/bin/tests/tmp/" + name;
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(std::filesystem::path(dir).parent_path());
    return dir;
}

// The code reads MP2/config/... relative to the cwd, like the real binary does.
inline void require_repo_root() {
    if (!std::filesystem::exists("MP2/config/machines-remote.txt")) {
        std::cerr << "Run tests from the repo root (Distributed-Systems/), e.g. `make -C MP3 test`.\n";
        std::_Exit(2);
    }
}

using ms = std::chrono::milliseconds;

inline long long elapsed_ms(std::chrono::steady_clock::time_point since) {
    return std::chrono::duration_cast<ms>(std::chrono::steady_clock::now() - since).count();
}

} // namespace tu

#define TEST(name)                                     \
    static void name();                                \
    static tu::Register tu_register_##name(#name, name); \
    static void name()

#define CHECK(cond)                                              \
    do {                                                         \
        if (!(cond)) tu::fail(__FILE__, __LINE__, "CHECK(" #cond ")"); \
    } while (0)

// Copies both sides: a reference could dangle for things like opt->field.
#define CHECK_EQ(a, b)                                                      \
    do {                                                                    \
        const auto tu_a = (a);                                              \
        const auto tu_b = (b);                                              \
        if (!(tu_a == tu_b))                                                \
            tu::fail(__FILE__, __LINE__,                                    \
                     std::string(#a " == " #b "\n         left:  ") +       \
                         tu::show(tu_a) + "\n         right: " + tu::show(tu_b)); \
    } while (0)

// Stops the current case if a precondition fails (avoids follow-up crashes).
#define REQUIRE(cond)                                                \
    do {                                                             \
        if (!(cond)) {                                               \
            tu::fail(__FILE__, __LINE__, "REQUIRE(" #cond ")");      \
            return;                                                  \
        }                                                            \
    } while (0)

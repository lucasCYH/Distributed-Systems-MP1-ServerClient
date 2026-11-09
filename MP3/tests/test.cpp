// MP3 demo rehearsal: runs Tests 1-3 of the demo sheet on 10 real nodes.
//
// What it does
//   Starts `MP3/bin/mp3 -i <k> --cli` for k = 1..10 on this machine. VM k uses
//   IP 127.0.0.k and gossip port 19100+k (KV port 19600+k), and runs in its own
//   folder MP3/bin/tests/tmp/demo/vm<k> with its own config, MP3/.storage and
//   logs/. The test types the demo commands into each node's stdin, as you
//   would on the VMs, and checks what the nodes print. "kill -9" is a real
//   SIGKILL, and a restart starts the binary again in the same folder, so the
//   node comes back with its on-disk data.
//
//   The TA's random choices (keys, files, VMs to kill, reader VMs) come from a
//   seed printed at the top, so a failing run can be repeated with --seed.
//
// How to run (from the repo root)
//   make -C MP3 test_demo
//   make -C MP3 test_demo ARGS="--seed 42"
//   Options: --seed N, --bin <mp3 binary>, --data <dataset folder>
//
// Needs the addresses 127.0.0.1 - 127.0.0.10, because ring IDs are a hash of
// the IP. Linux (the VMs) has them. On macOS add them once (until reboot):
//   for i in $(seq 2 10); do sudo ifconfig lo0 alias 127.0.0.$i up; done
//
// The checks read the current CLI output: "status=OK", "tag=<ts, id>",
// "version=<ts, id>", "keyID=", "<ip>:<port> ringID=", the list_mem and
// list_mem_ids lines, and "<n>/<total> switched". To know a command has
// finished, the test types an unknown command (__sync_N__) right after it
// and waits for the node's "Unknown command: __sync_N__" reply.
//
// Log checks ("check logs on VMs that they processed these requests") look
// for the key name in a replica's stdout and in the files under its logs/
// folders. The read-repair check looks for the word "repair".
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace std::chrono_literals;

namespace {

constexpr int NUM_VMS = 10;
constexpr size_t N_REPLICAS = 5;
constexpr int BASE_PORT = 19100;   // VM k gossips on BASE_PORT + k
constexpr int KV_OFFSET = 500;     // and serves KV on BASE_PORT + k + 500
constexpr int TOTAL_POINTS = 60;   // Tests 1-3 of the demo sheet

// ------------------------------------------------------------------ checks

struct Step {
    std::string name;
    int points;   // share of the demo grade; 0 for setup steps
    int failed = 0;
};
std::vector<Step> g_steps;

void step(const std::string &name, int points) {
    g_steps.push_back({name, points});
    std::cout << "\n=== " << name;
    if (points) std::cout << " [" << points << "%]";
    std::cout << " ===" << std::endl;
}

bool check(bool ok, const std::string &what) {
    std::cout << (ok ? "  ok    " : "  FAIL  ") << what << std::endl;
    if (!ok && !g_steps.empty()) ++g_steps.back().failed;
    return ok;
}

void note(const std::string &what) { std::cout << "  ..    " << what << std::endl; }

// ------------------------------------------------------------------ text and files

std::string read_file(const std::string &path) {
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
}

void write_file(const std::string &path, const std::string &data) {
    std::ofstream(path, std::ios::binary) << data;
}

std::vector<std::string> split_lines(const std::string &s) {
    std::vector<std::string> out;
    std::stringstream ss(s);
    std::string line;
    while (std::getline(ss, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        out.push_back(line);
    }
    return out;
}

std::string lower(std::string s) {
    for (char &c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return s;
}

int count_lines_with(const std::string &text, const std::string &needle, bool any_case = false) {
    int n = 0;
    for (const std::string &line : split_lines(text))
        if ((any_case ? lower(line).find(lower(needle)) : line.find(needle)) != std::string::npos) ++n;
    return n;
}

// True if `line` contains `ip` as a whole address (127.0.0.1 is not in 127.0.0.10).
bool has_ip(const std::string &line, const std::string &ip) {
    for (size_t at = line.find(ip); at != std::string::npos; at = line.find(ip, at + 1)) {
        size_t end = at + ip.size();
        if (end == line.size() || !std::isdigit(static_cast<unsigned char>(line[end]))) return true;
    }
    return false;
}

std::optional<std::string> find(const std::string &text, const std::string &pattern) {
    std::smatch m;
    if (std::regex_search(text, m, std::regex(pattern))) return m[1].str();
    return std::nullopt;
}

std::string file_name(const std::string &path) { return fs::path(path).filename().string(); }

// ------------------------------------------------------------------ the 10 node processes

struct Vm {
    int id = 0;
    std::string ip, dir;
    pid_t pid = -1;
    int stdin_fd = -1;
    std::thread reader;
    int syncs = 0;
    bool running = false;   // guarded by g_mu
    std::string out;        // everything the node printed, restarts included (g_mu)
};

std::mutex g_mu;
std::condition_variable g_cv;
Vm g_vm[NUM_VMS + 1];   // g_vm[k] is VM k
std::string g_bin;      // absolute path of the mp3 binary
std::string g_repo;     // absolute path of the repo root

std::string vm_name(int k) { return "VM" + std::to_string(k); }

std::string vm_names(const std::vector<int> &ks) {
    std::string s;
    for (int k : ks) s += (s.empty() ? "" : " ") + vm_name(k);
    return s.empty() ? "(none)" : s;
}

int vm_of(const std::string &ip, const std::string &port = "") {
    for (int k = 1; k <= NUM_VMS; ++k)
        if (g_vm[k].ip == ip && (port.empty() || port == std::to_string(BASE_PORT + k))) return k;
    return -1;
}

// Copies the node's stdout+stderr into vm.out and vm<k>/stdout.log.
void read_output(Vm *v, int fd, pid_t pid) {
    std::ofstream log(v->dir + "/stdout.log", std::ios::app);
    log << "----- [test] started " << vm_name(v->id) << " (pid " << pid << ") -----\n" << std::flush;
    char buf[4096];
    for (;;) {
        ssize_t n = read(fd, buf, sizeof buf);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        log.write(buf, n);
        log.flush();
        std::lock_guard<std::mutex> g(g_mu);
        v->out.append(buf, static_cast<size_t>(n));
        g_cv.notify_all();
    }
    close(fd);
    std::lock_guard<std::mutex> g(g_mu);
    v->running = false;
    g_cv.notify_all();
}

void start_vm(int k) {
    Vm &v = g_vm[k];
    int in[2], out[2];
    if (pipe(in) != 0 || pipe(out) != 0) {
        perror("pipe");
        std::_Exit(2);
    }
    // Only the node itself may hold its pipe ends, or EOF never arrives.
    for (int fd : {in[0], in[1], out[0], out[1]}) fcntl(fd, F_SETFD, FD_CLOEXEC);

    std::string id = std::to_string(k);
    const char *argv[] = {g_bin.c_str(), "-i", id.c_str(), "--cli", nullptr};
    pid_t pid = fork();
    if (pid == 0) {
        if (chdir(v.dir.c_str()) != 0) _exit(126);
        dup2(in[0], 0);
        dup2(out[1], 1);
        dup2(out[1], 2);
        execv(argv[0], const_cast<char **>(argv));
        _exit(127);
    }
    close(in[0]);
    close(out[1]);
    v.pid = pid;
    v.stdin_fd = in[1];
    {
        std::lock_guard<std::mutex> g(g_mu);
        v.running = true;
    }
    v.reader = std::thread(read_output, &v, out[0], pid);
}

void kill_vm(int k) {
    Vm &v = g_vm[k];
    if (v.pid > 0) {
        kill(v.pid, SIGKILL);
        waitpid(v.pid, nullptr, 0);
    }
    if (v.stdin_fd >= 0) close(v.stdin_fd);
    if (v.reader.joinable()) v.reader.join();
    v.pid = -1;
    v.stdin_fd = -1;
}

void stop_all() {
    for (int k = 1; k <= NUM_VMS; ++k) kill_vm(k);
}

// ------------------------------------------------------------------ typing commands

struct Pending {
    int vm;
    std::string line, marker;
    size_t from;   // where this command's output starts in vm.out
};

Pending send(int k, const std::string &line) {
    Vm &v = g_vm[k];
    Pending p{k, line, "__sync_" + std::to_string(++v.syncs) + "__", 0};
    {
        std::lock_guard<std::mutex> g(g_mu);
        p.from = v.out.size();
    }
    std::string text = line + "\n" + p.marker + "\n";
    for (size_t off = 0; off < text.size() && v.stdin_fd >= 0;) {
        ssize_t n = write(v.stdin_fd, text.data() + off, text.size() - off);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;   // the node is gone; wait_for reports it
        off += static_cast<size_t>(n);
    }
    return p;
}

// What the node printed for the command, or nullopt if it exited or took too long.
std::optional<std::string> wait_for(const Pending &p, std::chrono::seconds limit = 20s) {
    Vm &v = g_vm[p.vm];
    std::unique_lock<std::mutex> lk(g_mu);
    size_t at = std::string::npos;
    g_cv.wait_for(lk, limit, [&] {
        at = v.out.find(p.marker, p.from);
        return at != std::string::npos || !v.running;
    });
    if (at == std::string::npos) return std::nullopt;
    size_t end = v.out.rfind('\n', at);   // drop the "Unknown command: __sync" line
    end = (end == std::string::npos || end < p.from) ? p.from : end + 1;
    return v.out.substr(p.from, end - p.from);
}

// Shortens absolute repo paths for printing.
std::string shown(std::string s) {
    const std::string prefix = g_repo + "/";
    for (size_t at; (at = s.find(prefix)) != std::string::npos;) s.erase(at, prefix.size());
    return s;
}

void print_command(int k, const std::string &line, const std::string &out) {
    std::cout << "  " << lower(vm_name(k)) << "$ " << shown(line) << "\n";
    std::vector<std::string> lines = split_lines(out);
    const size_t limit = 14;
    for (size_t i = 0; i < lines.size() && i < limit; ++i) std::cout << "          " << shown(lines[i]) << "\n";
    if (lines.size() > limit) std::cout << "          ... (" << lines.size() - limit << " more lines)\n";
    std::cout << std::flush;
}

std::string finish(const Pending &p, bool print) {
    std::optional<std::string> out = wait_for(p);
    if (print) print_command(p.vm, p.line, out.value_or(""));
    if (!out) check(false, vm_name(p.vm) + " did not finish `" + shown(p.line) + "` (exited, or no answer in 20 s)");
    return out.value_or("");
}

// Types `line` on VM k and returns what it printed.
std::string run(int k, const std::string &line, bool print = true) { return finish(send(k, line), print); }

// ------------------------------------------------------------------ reading the CLI output

struct Version {
    long long ts = 0;
    int node = 0;
    bool operator==(const Version &o) const { return ts == o.ts && node == o.node; }
    bool operator!=(const Version &o) const { return !(*this == o); }
    bool operator<(const Version &o) const { return ts != o.ts ? ts < o.ts : node < o.node; }
    std::string str() const { return "<" + std::to_string(ts) + ", " + std::to_string(node) + ">"; }
};

// "tag=<ts, id>" or "version=<ts, id>"
std::optional<Version> find_version(const std::string &text) {
    std::smatch m;
    if (!std::regex_search(text, m, std::regex(R"((?:tag|version)=<\s*(-?\d+)\s*,\s*(-?\d+)\s*>)")))
        return std::nullopt;
    return Version{std::stoll(m[1].str()), std::stoi(m[2].str())};
}

std::string version_str(const std::optional<Version> &v) { return v ? v->str() : "<none>"; }

struct Result {
    std::string status;   // "OK", "NOT_FOUND", "TIMEOUT", ...
    std::optional<Version> version;
};

Result parse_result(const std::string &out) {
    return {find(out, R"(status=(\w+))").value_or("<none>"), find_version(out)};
}

// list_mem: "<ip> <port> <heartbeat>" for every live member.
std::set<int> parse_members(const std::string &out) {
    static const std::regex row(R"(\s*(\d+\.\d+\.\d+\.\d+)\s+(\d+)\s+(-?\d+)\s*)");
    std::set<int> vms;
    for (const std::string &line : split_lines(out)) {
        std::smatch m;
        if (std::regex_match(line, m, row) && vm_of(m[1].str(), m[2].str()) > 0)
            vms.insert(vm_of(m[1].str(), m[2].str()));
    }
    return vms;
}

// list_mem_ids: "<ringID> <ip> <port> <heartbeat>", sorted by ring ID.
struct RingEntry {
    uint64_t id;
    int vm;
};

std::vector<RingEntry> parse_ring(const std::string &out) {
    static const std::regex row(R"(\s*(\d+)\s+(\d+\.\d+\.\d+\.\d+)\s+(\d+)\s+(-?\d+)\s*)");
    std::vector<RingEntry> ring;
    for (const std::string &line : split_lines(out)) {
        std::smatch m;
        if (std::regex_match(line, m, row))
            ring.push_back({std::stoull(m[1].str()), vm_of(m[2].str(), m[3].str())});
    }
    return ring;
}

std::optional<uint64_t> ring_id_in(const std::vector<RingEntry> &ring, int vm) {
    for (const RingEntry &e : ring)
        if (e.vm == vm) return e.id;
    return std::nullopt;
}

// ls: "keyID=<id>" then "<ip>:<port> ringID=<id>" for each replica.
struct LsResult {
    std::optional<uint64_t> key_id;
    std::vector<int> replicas;
};

LsResult parse_ls(const std::string &out) {
    static const std::regex row(R"((\d+\.\d+\.\d+\.\d+):(\d+)\s+ringID=(\d+))");
    LsResult r;
    if (auto id = find(out, R"(keyID=(\d+))")) r.key_id = std::stoull(*id);
    for (const std::string &line : split_lines(out)) {
        std::smatch m;
        if (std::regex_search(line, m, row)) r.replicas.push_back(vm_of(m[1].str(), m[2].str()));
    }
    return r;
}

// liststore: "<key> keyID=<id>" for each stored key.
std::set<std::string> parse_liststore(const std::string &out) {
    static const std::regex row(R"(\s*(\S+)\s+keyID=\d+\s*)");
    std::set<std::string> keys;
    for (const std::string &line : split_lines(out)) {
        std::smatch m;
        if (std::regex_match(line, m, row)) keys.insert(m[1].str());
    }
    return keys;
}

// The first n nodes with ringID >= keyID, wrapping around the ring.
std::vector<int> successors(const std::vector<RingEntry> &ring, uint64_t key_id, size_t n) {
    std::vector<int> out;
    size_t start = 0;
    while (start < ring.size() && ring[start].id < key_id) ++start;
    if (start == ring.size()) start = 0;
    for (size_t i = 0; i < n && i < ring.size(); ++i) out.push_back(ring[(start + i) % ring.size()].vm);
    return out;
}

// A node's stdout plus every file under its logs/ folders.
std::string logs_of(int k) {
    std::string all;
    {
        std::lock_guard<std::mutex> g(g_mu);
        all = g_vm[k].out;
    }
    for (const char *sub : {"/logs", "/MP3/logs"}) {
        std::error_code ec;
        for (const auto &e : fs::recursive_directory_iterator(g_vm[k].dir + sub, ec))
            if (e.is_regular_file()) all += read_file(e.path().string());
    }
    return all;
}

// Lines in a node's logs that mention `key`, except the CLI's own replies
// ("[put] key=...") on the VM where the command was typed.
int request_lines(int k, const std::string &key) {
    int n = 0;
    for (const std::string &line : split_lines(logs_of(k))) {
        size_t s = line.find_first_not_of(" \t");
        bool reply = false;
        for (const char *tag : {"[put]", "[get]", "[getfromreplica]", "[multiput]"})
            reply = reply || (s != std::string::npos && line.compare(s, std::strlen(tag), tag) == 0);
        if (!reply && line.find(key) != std::string::npos) ++n;
    }
    return n;
}

// The demo's `diff fetched_copy dataset_copy`.
bool same_file(const std::string &fetched, const std::string &original, std::string *why) {
    if (!fs::exists(fetched)) {
        *why = "no file was written";
        return false;
    }
    std::string a = read_file(fetched), b = read_file(original);
    *why = a == b ? "identical" : "differ (" + std::to_string(a.size()) + " vs " + std::to_string(b.size()) + " bytes)";
    return a == b;
}

bool check_same_file(const std::string &fetched, const std::string &original) {
    std::string why;
    bool ok = same_file(fetched, original, &why);
    return check(ok, "diff " + shown(fetched) + " " + shown(original) + ": " + why);
}

// The demo's `tail`: the last line of the fetched file.
void show_tail(const std::string &path) {
    std::vector<std::string> lines = split_lines(read_file(path));
    while (!lines.empty() && lines.back().empty()) lines.pop_back();
    if (lines.empty()) return;
    std::string last = lines.back().substr(0, 70);
    note("tail -n 1 " + shown(path) + ": " + last + (lines.back().size() > 70 ? "..." : ""));
}

// ------------------------------------------------------------------ the demo

class Demo {
public:
    Demo(unsigned seed, std::vector<std::string> files) : rng_(seed), files_(std::move(files)) {
        std::shuffle(files_.begin(), files_.end(), rng_);
    }

    bool start_cluster();
    void test1();
    void test2();
    void test3();
    bool have_replicas() const { return replicas_.size() == N_REPLICAS; }

private:
    int pick(const std::vector<int> &from) {
        if (from.empty()) {
            std::cout << "  no VM left to pick from; stopping\n";
            stop_all();
            std::_Exit(1);
        }
        return from[std::uniform_int_distribution<size_t>(0, from.size() - 1)(rng_)];
    }
    std::vector<int> pick_n(std::vector<int> from, size_t n) {
        std::shuffle(from.begin(), from.end(), rng_);
        from.resize(std::min(n, from.size()));
        return from;
    }
    // Running VMs, minus `except`.
    std::vector<int> up(const std::vector<int> &except = {}) const {
        std::vector<int> out;
        for (int k : up_)
            if (std::find(except.begin(), except.end(), k) == except.end()) out.push_back(k);
        return out;
    }
    std::string take_file() {
        std::string f = files_.back();
        files_.pop_back();
        return f;
    }
    std::string fetched(int vm, const std::string &name) const { return g_vm[vm].dir + "/fetched/" + name; }

    void crash(int k) {
        kill_vm(k);
        up_.erase(k);
        note("kill -9 " + vm_name(k));
    }
    void restart(int k) {
        start_vm(k);
        up_.insert(k);
        note("restart " + vm_name(k) + " (same folder, so it keeps its on-disk data)");
    }

    Result put(int vm, const std::string &key, const std::string &file) {
        return parse_result(run(vm, "put " + key + " " + file));
    }
    Result get(int vm, const std::string &key, const std::string &dest) {
        fs::remove(dest);
        return parse_result(run(vm, "get " + key + " " + dest));
    }
    Result get_from_replica(int vm, int replica, const std::string &key, const std::string &dest) {
        fs::remove(dest);
        return parse_result(run(vm, "getfromreplica " + g_vm[replica].ip + " " + key + " " + dest));
    }

    void switch_mode(const std::string &mode);
    bool wait_membership(std::chrono::seconds limit);

    std::mt19937 rng_;
    std::vector<std::string> files_;   // dataset files not used yet
    std::set<int> up_;                 // VMs whose process is running
    std::map<int, uint64_t> ring_id_;  // each VM's ring ID when the cluster started

    // The key followed through Tests 1-3.
    std::string key_;
    std::vector<int> replicas_;
    std::string file1_, file2_, file3_;   // values written in Test 1, 2, 3
    Version version1_, version2_, version3_;
    std::vector<int> down_after_test2_;
};

// Polls list_mem on every running VM until each lists exactly the running VMs.
bool Demo::wait_membership(std::chrono::seconds limit) {
    auto deadline = std::chrono::steady_clock::now() + limit;
    for (;;) {
        int wrong = -1;
        std::set<int> seen;
        for (int k : up_) {
            seen = parse_members(run(k, "list_mem", false));
            if (seen != up_) {
                wrong = k;
                break;
            }
        }
        if (wrong < 0) return true;
        if (std::chrono::steady_clock::now() > deadline) {
            note(vm_name(wrong) + " sees " + vm_names({seen.begin(), seen.end()}) + ", want " +
                 vm_names({up_.begin(), up_.end()}));
            return false;
        }
        std::this_thread::sleep_for(300ms);
    }
}

void Demo::switch_mode(const std::string &mode) {
    std::string out = run(pick(up()), "consistency_mode " + mode);
    std::smatch m;
    bool all = std::regex_search(out, m, std::regex(R"((\d+)\s*/\s*(\d+))")) &&
               std::stoi(m[1].str()) == NUM_VMS && std::stoi(m[2].str()) == NUM_VMS;
    check(all, "consistency_mode " + mode + " reached all 10 nodes");
}

bool Demo::start_cluster() {
    step("Setup: start 10 nodes", 0);
    start_vm(1);   // the introducer, before anyone tries to join
    up_.insert(1);
    std::this_thread::sleep_for(1500ms);
    for (int k = 2; k <= NUM_VMS; ++k) {
        start_vm(k);
        up_.insert(k);
    }
    note("started VM1 (introducer), then VM2-VM10");
    if (!check(wait_membership(30s), "all 10 nodes joined and see each other")) return false;

    std::vector<RingEntry> ring = parse_ring(run(1, "list_mem_ids", false));
    std::set<uint64_t> ids;
    for (const RingEntry &e : ring) {
        ring_id_[e.vm] = e.id;
        ids.insert(e.id);
    }
    if (!check(ring.size() == NUM_VMS, "list_mem_ids on VM1 lists 10 nodes")) return false;
    return check(ids.size() == NUM_VMS, "all 10 ring IDs are different");
}

// Test 1 (Put + Get + correct replicas on ring) [15%]
void Demo::test1() {
    step("Setup: switch every node to strong", 0);
    switch_mode("strong");

    step("Test 1 Put: 5 keys, one after the other", 5);
    int writer = pick(up());
    std::vector<std::string> keys, files;
    std::vector<Version> versions;
    for (int i = 0; i < 5; ++i) {
        std::string file = take_file();
        std::string key = fs::path(file).stem().string();
        Result r = put(writer, key, file);
        check(r.status == "OK", "put " + key + " from " + vm_name(writer) + ": status=" + r.status);
        keys.push_back(key);
        files.push_back(file);
        versions.push_back(r.version.value_or(Version{}));
    }

    step("Test 1 Check1: get from a different VM", 5);
    size_t i = std::uniform_int_distribution<size_t>(0, keys.size() - 1)(rng_);
    key_ = keys[i];
    file1_ = files[i];
    version1_ = versions[i];
    int reader = pick(up({writer}));
    note("TA picks key " + key_ + ", writer " + vm_name(writer) + ", reader " + vm_name(reader));
    std::string dest = fetched(reader, key_ + ".test1");
    Result g = get(reader, key_, dest);
    check(g.status == "OK", "get " + key_ + " on " + vm_name(reader) + ": status=" + g.status);
    show_tail(dest);
    check_same_file(dest, file1_);
    // Read the logs now: the ls/liststore output below prints key names too.
    std::set<int> logged_key;
    for (int k : up())
        if (request_lines(k, key_) > 0) logged_key.insert(k);

    step("Test 1 Check2: the key is on the first 5 successors of keyID", 5);
    LsResult ls = parse_ls(run(reader, "ls " + key_));
    replicas_ = ls.replicas;
    check(ls.key_id.has_value(), "ls printed the keyID");
    check(replicas_.size() == N_REPLICAS, "ls lists 5 replicas: " + vm_names(replicas_));

    std::vector<RingEntry> ring = parse_ring(run(reader, "list_mem_ids"));
    check(ring.size() == NUM_VMS, "list_mem_ids lists 10 nodes");
    check(std::is_sorted(ring.begin(), ring.end(), [](auto &a, auto &b) { return a.id < b.id; }),
          "list_mem_ids is sorted by ring ID");
    if (ls.key_id) {
        std::vector<int> want = successors(ring, *ls.key_id, N_REPLICAS);
        check(replicas_ == want, "replicas are the first 5 nodes with ringID >= keyID (wrapping): " +
                                     vm_names(want));
    }

    // Every VM has to agree, or puts and gets from different VMs use different replicas.
    std::vector<int> disagree;
    for (int k : up())
        if (parse_ls(run(k, "ls " + key_, false)).replicas != replicas_) disagree.push_back(k);
    check(disagree.empty(), "ls " + key_ + " gives the same replicas on all 10 VMs" +
                                (disagree.empty() ? "" : " (differs on " + vm_names(disagree) + ")"));

    if (replicas_.empty()) return;
    int holder = pick(replicas_);
    check(parse_liststore(run(holder, "liststore")).count(key_) == 1,
          "liststore on " + vm_name(holder) + " shows " + key_);
    std::vector<int> stored;
    for (int k : up())
        if (parse_liststore(run(k, "liststore", false)).count(key_)) stored.push_back(k);
    std::vector<int> sorted_replicas = replicas_;
    std::sort(sorted_replicas.begin(), sorted_replicas.end());
    check(stored == sorted_replicas, "liststore on all 10 VMs: only the 5 replicas store " + key_ +
                                         " (stored on " + vm_names(stored) + ")");

    for (int k : replicas_)
        check(logged_key.count(k) == 1, vm_name(k) + "'s log mentions " + key_ + " (it processed the put/get)");
}

// Test 2 (Failures + Strong Consistency) [20%]
void Demo::test2() {
    step("Test 2 Put with 2 replicas killed", 5);
    // "We may pick the coordinator": always kill the key's first replica, plus one more.
    int a = replicas_[0];
    int b = pick({replicas_.begin() + 1, replicas_.end()});
    crash(a);
    crash(b);
    int client = pick(up());
    file2_ = take_file();
    Result p = put(client, key_, file2_);
    check(p.status == "OK", "put " + key_ + " " + file_name(file2_) + " from " + vm_name(client) +
                                " with 2 replicas down: status=" + p.status);
    version2_ = p.version.value_or(Version{});
    check(p.version && version1_ < *p.version,
          "new version " + version_str(p.version) + " is newer than " + version1_.str());

    step("Test 2 Pre-check: getfromreplica on the 2 restarted VMs", 5);
    restart(a);
    restart(b);
    check(wait_membership(30s), vm_name(a) + " and " + vm_name(b) + " rejoined; all 10 nodes see each other");

    std::vector<int> rest;
    for (int r : replicas_)
        if (r != a && r != b) rest.push_back(r);
    std::vector<int> cd = pick_n(rest, 2);
    int e = rest[0] != cd[0] && rest[0] != cd[1] ? rest[0] : rest[1] != cd[0] && rest[1] != cd[1] ? rest[1] : rest[2];
    crash(cd[0]);
    crash(cd[1]);
    down_after_test2_ = cd;
    note("alive replicas of " + key_ + ": " + vm_names({a, b, e}));

    client = pick(up());
    for (int r : {a, b}) {
        std::string dest = fetched(client, key_ + ".test2.from_vm" + std::to_string(r));
        Result g = get_from_replica(client, r, key_, dest);
        check(g.status == "OK", "getfromreplica " + vm_name(r) + ": status=" + g.status);
        check(g.version == version1_, vm_name(r) + " still has its pre-crash version " + version1_.str() +
                                          " (got " + version_str(g.version) + ")");
        check_same_file(dest, file1_);
    }
    // "marked up with their original ring identities"
    std::set<int> alive = parse_members(run(client, "list_mem"));
    std::vector<RingEntry> ring = parse_ring(run(client, "list_mem_ids"));
    for (int r : {a, b}) {
        check(alive.count(r) == 1, vm_name(r) + " is alive in " + vm_name(client) + "'s membership list");
        check(ring_id_in(ring, r) == ring_id_[r],
              vm_name(r) + " is on the ring with its original ring ID " + std::to_string(ring_id_[r]));
        std::vector<RingEntry> own = parse_ring(run(r, "list_mem_ids", false));
        check(ring_id_in(own, r) == ring_id_[r] && own.size() == NUM_VMS,
              vm_name(r) + "'s own list_mem_ids has its original ring ID and all 10 nodes");
    }

    step("Test 2 Check1: get with only 3 replicas alive", 5);
    int reader = pick(up());
    std::string dest = fetched(reader, key_ + ".test2");
    Result g = get(reader, key_, dest);
    check(g.status == "OK", "get " + key_ + " on " + vm_name(reader) + ": status=" + g.status);
    check(g.version == version2_, "get returns the Test 2 version " + version2_.str() + " (got " +
                                      version_str(g.version) + ")");
    show_tail(dest);
    check_same_file(dest, file2_);

    step("Test 2 Check2: getfromreplica on the 3 alive replicas", 5);
    client = pick(up(replicas_));   // a non-replica, so replica logs only come from these requests
    std::map<int, int> before;
    for (int r : {a, b, e}) before[r] = request_lines(r, key_);
    for (int r : {a, b, e}) {
        std::string copy = fetched(client, key_ + ".test2.check2.from_vm" + std::to_string(r));
        Result res = get_from_replica(client, r, key_, copy);
        check(res.status == "OK", "getfromreplica " + vm_name(r) + ": status=" + res.status);
        check(res.version == version2_, vm_name(r) + " has version " + version2_.str() + " (got " +
                                            version_str(res.version) + ")");
        check_same_file(copy, file2_);
    }
    for (int r : {a, b, e})
        check(request_lines(r, key_) > before[r],
              vm_name(r) + "'s log shows it handled the getfromreplica for " + key_);
}

// Test 3 (Concurrent PUTs under eventual RR) [25%]
void Demo::test3() {
    step("Setup: restart the 2 VMs killed in Test 2, switch to eventual-RR", 0);
    for (int k : down_after_test2_) restart(k);
    check(wait_membership(30s), "all 10 nodes are up and see each other");
    switch_mode("eventual-RR");

    step("Test 3 Failure-free put + get", 10);
    int writer = pick(up());
    file3_ = take_file();
    Result p = put(writer, key_, file3_);
    check(p.status == "OK", "put " + key_ + " " + file_name(file3_) + " from " + vm_name(writer) +
                                ": status=" + p.status);
    version3_ = p.version.value_or(Version{});
    note("waiting 3 s");
    std::this_thread::sleep_for(3s);
    int reader = pick(up({writer}));
    std::string dest = fetched(reader, key_ + ".test3");
    Result g = get(reader, key_, dest);
    check(g.status == "OK", "get " + key_ + " on " + vm_name(reader) + ": status=" + g.status);
    show_tail(dest);
    check_same_file(dest, file3_);

    step("Test 3 Concurrent puts with 1 replica down", 5);
    int failed = pick(replicas_);
    crash(failed);

    // The demo's command: multiput <key> <VM1> ... <VMn>
    std::vector<int> targets = pick_n(up(), 7);
    std::string line = "multiput " + key_;
    for (int t : targets) line += " " + g_vm[t].ip;
    std::string out = run(pick(up()), line);
    if (check(out.find_first_not_of(" \t\r\n") != std::string::npos, "multiput printed a result")) {
        for (int t : targets) {
            bool ok = false;
            for (const std::string &l : split_lines(out)) ok = ok || (has_ip(l, g_vm[t].ip) && l.find("OK") != std::string::npos);
            check(ok, "multiput: the put from " + vm_name(t) + " (" + g_vm[t].ip + ") succeeded");
        }
    }

    // 7 clients put a different dataset file at the same moment.
    std::vector<int> clients = pick_n(up(), 7);
    std::vector<std::string> inputs;
    std::vector<Pending> pending;
    for (int c : clients) {
        inputs.push_back(take_file());
        pending.push_back(send(c, "put " + key_ + " " + inputs.back()));
    }
    note("typed `put " + key_ + " <file>` on " + vm_names(clients) + " at once, one file each");
    std::optional<Version> newest;
    std::string newest_file;
    for (size_t i = 0; i < pending.size(); ++i) {
        Result r = parse_result(finish(pending[i], true));
        check(r.status == "OK", "concurrent put from " + vm_name(clients[i]) + " (" + file_name(inputs[i]) +
                                    "): status=" + r.status);
        if (r.version && (!newest || *newest < *r.version)) {
            newest = r.version;
            newest_file = inputs[i];
        }
    }
    note("newest concurrent put: " + version_str(newest) + " " + file_name(newest_file));

    step("Test 3 Restart the failed replica, then get", 0);
    restart(failed);
    check(wait_membership(30s), vm_name(failed) + " rejoined; all 10 nodes see each other");
    int client = pick(up());
    std::string copy = fetched(client, key_ + ".test3.from_vm" + std::to_string(failed));
    Result old = get_from_replica(client, failed, key_, copy);
    check(old.status == "OK", "getfromreplica " + vm_name(failed) + ": status=" + old.status);
    check(old.version == version3_, vm_name(failed) + " came back with its pre-crash version " +
                                        version3_.str() + " (got " + version_str(old.version) + ")");
    check_same_file(copy, file3_);

    reader = pick(up());
    std::map<int, int> repairs_before;
    for (int k : up()) repairs_before[k] = count_lines_with(logs_of(k), "repair", true);
    dest = fetched(reader, key_ + ".test3.after");
    g = get(reader, key_, dest);
    check(g.status == "OK", "get " + key_ + " on " + vm_name(reader) + ": status=" + g.status);
    check(newest && g.version == newest, "get returns the newest concurrent version " + version_str(newest) +
                                             " (got " + version_str(g.version) + ")");
    if (!newest_file.empty()) check_same_file(dest, newest_file);

    std::vector<int> logged;
    for (auto deadline = std::chrono::steady_clock::now() + 3s;
         logged.empty() && std::chrono::steady_clock::now() < deadline;) {
        std::this_thread::sleep_for(200ms);
        for (int k : up())
            if (count_lines_with(logs_of(k), "repair", true) > repairs_before[k]) logged.push_back(k);
    }
    check(!logged.empty(), "a read-repair log line appeared after the get" +
                               (logged.empty() ? "" : " (on " + vm_names(logged) + ")"));

    step("Test 3 Read repair correctness", 10);
    note("waiting 3 s");
    std::this_thread::sleep_for(3s);
    client = pick(up());
    std::set<std::string> values;
    std::set<std::string> versions;
    for (int r : replicas_) {
        std::string path = fetched(client, key_ + ".test3.final.from_vm" + std::to_string(r));
        Result res = get_from_replica(client, r, key_, path);
        check(res.status == "OK", "getfromreplica " + vm_name(r) + ": status=" + res.status +
                                      " version=" + version_str(res.version));
        values.insert(fs::exists(path) ? read_file(path) : "<no file>");
        versions.insert(version_str(res.version));
    }
    check(versions.size() == 1, "all 5 replicas have the same version (" + std::to_string(versions.size()) +
                                    " different)");
    check(values.size() == 1, "all 5 fetched files are identical (" + std::to_string(values.size()) +
                                  " different)");
    std::string match;
    for (const std::string &f : inputs)
        if (values.size() == 1 && *values.begin() == read_file(f)) match = file_name(f);
    check(!match.empty(), "the value is one of the concurrent input files" + (match.empty() ? "" : ": " + match));
}

// ------------------------------------------------------------------ setup

bool loopback_ready() {
    for (int k = 1; k <= NUM_VMS; ++k) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        inet_pton(AF_INET, ("127.0.0." + std::to_string(k)).c_str(), &addr.sin_addr);
        bool ok = bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof addr) == 0;
        close(fd);
        if (!ok) {
            std::cerr << "127.0.0." << k << " is not usable on this machine. Each node needs its own IP\n"
                      << "(ring IDs are a hash of the IP). On macOS add the addresses once:\n"
                      << "  for i in $(seq 2 10); do sudo ifconfig lo0 alias 127.0.0.$i up; done\n"
                      << "or run this test on a VM (Linux has 127.0.0.0/8 already).\n";
            return false;
        }
    }
    return true;
}

bool port_free(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    bool ok = bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof addr) == 0;
    close(fd);
    return ok;
}

// One folder per VM, with the config files the binary reads from its cwd.
void make_vm_folders() {
    std::string root = g_repo + "/MP3/bin/tests/tmp/demo";
    fs::remove_all(root);
    std::string config;
    for (int k = 1; k <= NUM_VMS; ++k)
        config += std::to_string(k) + " 127.0.0." + std::to_string(k) + " " + std::to_string(BASE_PORT + k) + "\n";
    for (int k = 1; k <= NUM_VMS; ++k) {
        Vm &v = g_vm[k];
        v.id = k;
        v.ip = "127.0.0." + std::to_string(k);
        v.dir = root + "/vm" + std::to_string(k);
        for (const char *sub : {"/MP2/config", "/MP3/config", "/fetched"}) fs::create_directories(v.dir + sub);
        write_file(v.dir + "/MP2/config/machines-remote.txt", config);
        write_file(v.dir + "/MP3/config/machines-remote.txt", config);
    }
}

} // namespace

int main(int argc, char **argv) {
    std::signal(SIGPIPE, SIG_IGN);
    unsigned seed = std::random_device{}();
    std::string bin = "MP3/bin/mp3", data = "mp3_dataset_demo";
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--seed" && i + 1 < argc) seed = static_cast<unsigned>(std::stoul(argv[++i]));
        else if (arg == "--bin" && i + 1 < argc) bin = argv[++i];
        else if (arg == "--data" && i + 1 < argc) data = argv[++i];
        else {
            std::cerr << "usage: " << argv[0] << " [--seed N] [--bin MP3/bin/mp3] [--data mp3_dataset_demo]\n";
            return 2;
        }
    }

    if (!fs::exists("MP3/main.cpp")) {
        std::cerr << "Run from the repo root (Distributed-Systems/), e.g. `make -C MP3 test_demo`.\n";
        return 2;
    }
    if (!fs::exists(bin)) {
        std::cerr << bin << " not found; build it with `make -C MP3`.\n";
        return 2;
    }
    std::vector<std::string> files;
    std::error_code ec;
    for (const auto &e : fs::directory_iterator(data, ec))
        if (e.is_regular_file() && e.path().filename().string().rfind("LICENSE", 0) != 0)
            files.push_back(fs::absolute(e.path()).string());
    std::sort(files.begin(), files.end());
    if (files.size() < 14) {   // 5 (Test 1) + 1 (Test 2) + 1 + 7 (Test 3)
        std::cerr << "need at least 14 dataset files in " << data << ", found " << files.size() << "\n";
        return 2;
    }
    if (!loopback_ready()) return 2;
    for (int k = 1; k <= NUM_VMS; ++k)
        for (int port : {BASE_PORT + k, BASE_PORT + k + KV_OFFSET})
            if (!port_free(port)) {
                std::cerr << "port " << port << " is in use. Nodes left from an earlier run? Try: pkill -f bin/mp3\n";
                return 2;
            }

    g_repo = fs::current_path().string();
    g_bin = fs::absolute(bin).string();
    make_vm_folders();

    std::cout << "MP3 demo rehearsal, seed " << seed << " (same picks again: --seed " << seed << ")\n";
    Demo demo(seed, files);
    if (demo.start_cluster()) {
        demo.test1();
        if (demo.have_replicas()) {
            demo.test2();
            demo.test3();
        } else {
            std::cout << "\nSkipping Tests 2-3: they need the key's 5 replicas from `ls`.\n";
        }
    }
    stop_all();

    int earned = 0, failed_steps = 0;
    std::cout << "\n=== Summary (seed " << seed << ") ===\n";
    for (const Step &s : g_steps) {
        if (s.failed) ++failed_steps;
        if (!s.points && !s.failed) continue;
        std::cout << (s.failed ? "  FAIL  " : "  pass  ") << s.name;
        if (s.points) std::cout << " [" << s.points << "%]";
        if (s.failed) std::cout << "  (" << s.failed << " check" << (s.failed > 1 ? "s" : "") << " failed)";
        std::cout << "\n";
        if (s.points && !s.failed) earned += s.points;
    }
    std::cout << "  score " << earned << "/" << TOTAL_POINTS << "\n"
              << "  node output: MP3/bin/tests/tmp/demo/vm<k>/stdout.log (and logs/ in the same folder)\n";
    std::cout << std::flush;
    std::_Exit(failed_steps == 0 && earned == TOTAL_POINTS ? 0 : 1);
}

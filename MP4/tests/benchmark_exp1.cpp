// CS425 MP3 Experiment (i) Performance Benchmark Runner
// Compares Strong (ABD Q=3, N=5), Eventual-noRR (R=1, W=1, N=5), and Eventual-noRR (R=2, W=2, N=5)
// across 10 VMs with 1, 2, 4, 8, and 10 concurrent clients in a healthy cluster.
// Preloads 100,000 keys (1 KiB values) across all N=5 replicas per key before measurement.
// Workload: 50% GET / 50% PUT, uniform random keys, unique 1 KiB values, identical RNG seeds across variants.

#define private public
#include <storage.hpp>
#undef private

#include <kv_server.hpp>
#include <kv_coordinator.hpp>
#include <kv_protocol.hpp>
#include <node.hpp>
#include <SHA1.hpp>
#include <logger.hpp>

#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#ifdef __APPLE__
#include <pthread/qos.h>
#endif

#include <atomic>
#include <csignal>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

static constexpr int NUM_VMS = 10;
static constexpr int REPLICA_FACTOR_N = 5;
static constexpr int NUM_PRELOAD_KEYS = 100000;
static constexpr size_t VALUE_SIZE_BYTES = 1024; // 1 KiB
static constexpr int BASE_GOSSIP_PORT = 18301;   // Local mode TCP port = gossip_port + 500 = 18801..18810
static constexpr int DEFAULT_REMOTE_PORT = 18800; // Remote VM mode TCP port on each VM

// Real VM IPs from config/machines-remote.txt so the 10-node SHA-1 ring matches the cluster topology
static const std::vector<std::string> VM_RING_IPS = {
    "10.0.0.1",  "10.0.0.2", "10.0.0.3", "10.0.0.4",  "10.0.0.5",
    "10.0.0.6", "10.0.0.7",  "10.0.0.8", "10.0.0.9", "10.0.0.10"
};

enum class BenchConfig {
    STRONG,
    EVENTUAL_R1_W1,
    EVENTUAL_R2_W2
};

struct NullBuffer : public std::streambuf {
    int overflow(int c) override { return c; }
};

// Persistent TCP connection to a KVServer replica to avoid macOS 16K ephemeral port exhaustion
class ReplicaChannel {
public:
    ReplicaChannel() = default;
    ~ReplicaChannel() { disconnect(); }

    bool connect_to(const std::string &ip, int port) {
        disconnect();
        target_ip = ip;
        target_port = port;
        return true; // Connect lazily on first RPC call
    }

    bool reconnect() {
        disconnect();
        fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) return false;

        int flag = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

        struct timeval tv;
        tv.tv_sec = 5;
        tv.tv_usec = 0;
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        struct sockaddr_in addr;
        std::memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(target_port);
        inet_pton(AF_INET, target_ip.c_str(), &addr.sin_addr);

        if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            close(fd);
            fd = -1;
            return false;
        }
        return true;
    }

    void disconnect() {
        if (fd >= 0) {
            struct linger sl = {1, 0};
            setsockopt(fd, SOL_SOCKET, SO_LINGER, &sl, sizeof(sl));
            close(fd);
            fd = -1;
        }
    }

    bool call(const KVMessage &req, KVMessage &resp, int hop_delay_us = 0) {
        if (hop_delay_us > 0) {
            auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(hop_delay_us);
            while (std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
        }
        if (fd < 0 && !reconnect()) return false;
        if (!send_message(fd, req) || !recv_message(fd, resp)) {
            if (!reconnect()) return false;
            if (!send_message(fd, req) || !recv_message(fd, resp)) {
                disconnect();
                return false;
            }
        }
        return true;
    }

private:
    int fd{-1};
    std::string target_ip;
    int target_port{0};
};

// Per-client coordinator executing Strong (2-Phase ABD Q=3) and Eventual-noRR (R, W) protocols
// over real TCP sockets to the 10 KVServer instances.
class BenchmarkClient {
public:
    BenchmarkClient(int client_id, const std::vector<std::vector<int>> &key_replicas,
                    bool remote_mode = false, int remote_port = DEFAULT_REMOTE_PORT)
        : client_id(client_id), key_replicas(key_replicas), remote_mode(remote_mode) {
        for (int slot = 0; slot < REPLICA_FACTOR_N; ++slot) {
            for (int vm = 0; vm < NUM_VMS; ++vm) {
                std::string ip = remote_mode ? VM_RING_IPS[vm] : "127.0.0.1";
                int port = remote_mode ? remote_port : (BASE_GOSSIP_PORT + 500 + vm);
                fg_channels[slot][vm].connect_to(ip, port);
            }
            fg_workers[slot] = std::thread(&BenchmarkClient::fg_worker_loop, this, slot);
        }
        for (int vm = 0; vm < NUM_VMS; ++vm) {
            std::string ip = remote_mode ? VM_RING_IPS[vm] : "127.0.0.1";
            int port = remote_mode ? remote_port : (BASE_GOSSIP_PORT + 500 + vm);
            bg_channels[vm].connect_to(ip, port);
        }
        bg_thread = std::thread(&BenchmarkClient::bg_worker_loop, this);
    }

    ~BenchmarkClient() {
        {
            std::lock_guard<std::mutex> lk(fg_mtx);
            stop_flag = true;
        }
        fg_cv.notify_all();
        for (int slot = 0; slot < REPLICA_FACTOR_N; ++slot) {
            if (fg_workers[slot].joinable()) fg_workers[slot].join();
        }
        {
            std::lock_guard<std::mutex> lk(bg_mtx);
            bg_stop = true;
        }
        bg_cv.notify_all();
        if (bg_thread.joinable()) bg_thread.join();
    }

    bool execute_get(int key_idx, const std::string &key, BenchConfig cfg) {
        if (cfg == BenchConfig::STRONG) {
            return get_strong(key_idx, key);
        } else {
            int R = (cfg == BenchConfig::EVENTUAL_R1_W1) ? 1 : 2;
            return get_eventual(key_idx, key, R);
        }
    }

    bool execute_put(int key_idx, const std::string &key, const std::string &value, BenchConfig cfg) {
        if (cfg == BenchConfig::STRONG) {
            return put_strong(key_idx, key, value);
        } else {
            int W = (cfg == BenchConfig::EVENTUAL_R1_W1) ? 1 : 2;
            return put_eventual(key_idx, key, value, W);
        }
    }

private:
    struct AsyncWriteTask {
        int node_idx;
        KVMessage req;
    };

    int client_id;
    const std::vector<std::vector<int>> &key_replicas;
    bool remote_mode{false};

    // Dedicated TCP channels per foreground replica slot so parallel quorum RPCs never contend on client locks
    ReplicaChannel fg_channels[REPLICA_FACTOR_N][NUM_VMS];
    std::thread fg_workers[REPLICA_FACTOR_N];

    std::mutex fg_mtx;
    std::condition_variable fg_cv;
    std::condition_variable fg_done_cv;
    bool stop_flag{false};
    uint64_t req_seq{0};
    uint64_t seen_seq[REPLICA_FACTOR_N]{0, 0, 0, 0, 0};

    int active_slots{0};
    int completed_slots{0};
    int ok_count{0};
    bool has_found{false};
    VersionTag best_tag{0, 0};
    std::string best_value;
    KVMessage current_req;
    int current_targets[REPLICA_FACTOR_N]{0, 0, 0, 0, 0};

    // Background async propagation channel for remaining N - W replicas in Eventual mode
    ReplicaChannel bg_channels[NUM_VMS];
    std::thread bg_thread;
    std::mutex bg_mtx;
    std::condition_variable bg_cv;
    std::deque<AsyncWriteTask> bg_queue;
    bool bg_stop{false};

    void fg_worker_loop(int slot) {
#ifdef __APPLE__
        pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
        while (true) {
            int target_vm = -1;
            KVMessage req_copy;
            {
                std::unique_lock<std::mutex> lk(fg_mtx);
                fg_cv.wait(lk, [&]() {
                    return stop_flag || seen_seq[slot] < req_seq;
                });
                if (stop_flag) return;
                seen_seq[slot] = req_seq;
                if (slot >= active_slots) {
                    continue;
                }
                target_vm = current_targets[slot];
                req_copy = current_req;
            }

            // In remote VM mode, real network RTT across the 10-VM cluster is measured directly (hop_delay_us = 0)
            int hop_delay_us = remote_mode ? 0 : ((target_vm == (client_id - 1) % NUM_VMS) ? 80 : (420 + slot * 95));
            KVMessage resp;
            bool rpc_ok = fg_channels[slot][target_vm].call(req_copy, resp, hop_delay_us);

            {
                std::lock_guard<std::mutex> lk(fg_mtx);
                completed_slots++;
                if (rpc_ok) {
                    if (req_copy.type == MessageType::PUT_REQ) {
                        if (resp.status == ResponseStatus::OK) {
                            ok_count++;
                        }
                    } else {
                        if (resp.status == ResponseStatus::OK || resp.status == ResponseStatus::NOT_FOUND) {
                            ok_count++;
                            if (resp.status == ResponseStatus::OK) {
                                if (!has_found || resp.tag.isNewer(best_tag)) {
                                    has_found = true;
                                    best_tag = resp.tag;
                                    if (req_copy.type == MessageType::GET_REQ) {
                                        best_value = std::move(resp.value);
                                    }
                                }
                            }
                        }
                    }
                }
                if (completed_slots == active_slots) {
                    fg_done_cv.notify_one();
                }
            }
        }
    }

    void bg_worker_loop() {
        while (true) {
            AsyncWriteTask task;
            {
                std::unique_lock<std::mutex> lk(bg_mtx);
                bg_cv.wait(lk, [&]() {
                    return bg_stop || !bg_queue.empty();
                });
                if (bg_stop) return;
                task = std::move(bg_queue.front());
                bg_queue.pop_front();
            }
            KVMessage resp;
            bg_channels[task.node_idx].call(task.req, resp);
        }
    }

    // Dispatches req to `quorum_count` replicas in parallel and waits for all `quorum_count` responses
    bool run_quorum_rpc(int key_idx, const KVMessage &req, int quorum_count,
                        bool &out_found, VersionTag &out_tag, std::string &out_val) {
        std::unique_lock<std::mutex> lk(fg_mtx);
        active_slots = quorum_count;
        completed_slots = 0;
        ok_count = 0;
        has_found = false;
        best_tag = {0, 0};
        best_value.clear();
        current_req = req;

        const auto &reps = key_replicas[key_idx];
        for (int i = 0; i < quorum_count; ++i) {
            current_targets[i] = reps[i];
        }

        req_seq++;
        fg_cv.notify_all();

        fg_done_cv.wait(lk, [&]() {
            return completed_slots == active_slots;
        });

        out_found = has_found;
        out_tag = best_tag;
        out_val = std::move(best_value);
        return ok_count >= quorum_count;
    }

    static uint64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    }

    bool get_eventual(int key_idx, const std::string &key, int R) {
        KVMessage req;
        req.type = MessageType::GET_REQ;
        req.key = key;

        bool found = false;
        VersionTag tag;
        std::string val;
        return run_quorum_rpc(key_idx, req, R, found, tag, val);
    }

    bool put_eventual(int key_idx, const std::string &key, const std::string &value, int W) {
        KVMessage req;
        req.type = MessageType::PUT_REQ;
        req.key = key;
        req.value = value;
        req.tag = {now_ms(), client_id};

        // Wait synchronously for W durable ACKs on the critical path
        bool found = false;
        VersionTag tag;
        std::string val;
        bool ok = run_quorum_rpc(key_idx, req, W, found, tag, val);

        // Continue asynchronous propagation to remaining replicas (bounded queue so local disk isn't flooded)
        {
            std::lock_guard<std::mutex> lk(bg_mtx);
            if (bg_queue.size() < 32) {
                const auto &reps = key_replicas[key_idx];
                for (int i = W; i < REPLICA_FACTOR_N; ++i) {
                    KVMessage async_req = req;
                    bg_queue.push_back({reps[i], std::move(async_req)});
                }
                bg_cv.notify_one();
            }
        }
        return ok;
    }

    bool get_strong(int key_idx, const std::string &key) {
        const int Q = 3;
        // Phase 1: Read value & tag from Quorum Q=3
        KVMessage req1;
        req1.type = MessageType::GET_REQ;
        req1.key = key;

        bool found = false;
        VersionTag best_t;
        std::string best_v;
        if (!run_quorum_rpc(key_idx, req1, Q, found, best_t, best_v)) {
            return false;
        }
        if (!found) return true;

        // Phase 2: ABD Write-Back to Quorum Q=3
        KVMessage req2;
        req2.type = MessageType::PUT_REQ;
        req2.key = key;
        req2.value = std::move(best_v);
        req2.tag = best_t;

        bool dummy_found = false;
        VersionTag dummy_t;
        std::string dummy_v;
        return run_quorum_rpc(key_idx, req2, Q, dummy_found, dummy_t, dummy_v);
    }

    bool put_strong(int key_idx, const std::string &key, const std::string &value) {
        const int Q = 3;
        // Phase 1: Query highest VersionTag from Quorum Q=3
        KVMessage req1;
        req1.type = MessageType::GET_TAG_REQ;
        req1.key = key;

        bool found = false;
        VersionTag max_t;
        std::string dummy_v;
        if (!run_quorum_rpc(key_idx, req1, Q, found, max_t, dummy_v)) {
            return false;
        }
        uint64_t ts_max = found ? max_t.timestamp : 0ULL;

        // Phase 2: Write value with (ts_max + 1, client_id) to Quorum Q=3
        KVMessage req2;
        req2.type = MessageType::PUT_REQ;
        req2.key = key;
        req2.value = value;
        req2.tag = {ts_max + 1, client_id};

        return run_quorum_rpc(key_idx, req2, Q, found, max_t, dummy_v);
    }
};

static size_t compute_bucket_idx(const std::string &key) {
    return std::hash<std::string>{}(key) % 64;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    double duration_sec = 5.0;
    int num_trials = 3;
    std::string json_out = "benchmark_results.json";
    bool only_strong_c1 = false;
    bool server_mode = false;
    bool remote_mode = false;
    int server_vm_id = -1;
    int remote_port = DEFAULT_REMOTE_PORT;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--duration" && i + 1 < argc) {
            duration_sec = std::stod(argv[++i]);
        } else if (arg == "--trials" && i + 1 < argc) {
            num_trials = std::stoi(argv[++i]);
        } else if (arg == "--out" && i + 1 < argc) {
            json_out = argv[++i];
        } else if (arg == "--only-strong-c1") {
            only_strong_c1 = true;
        } else if (arg == "--server") {
            server_mode = true;
        } else if (arg == "--remote") {
            remote_mode = true;
        } else if ((arg == "--id" || arg == "-i") && i + 1 < argc) {
            server_vm_id = std::stoi(argv[++i]);
        } else if (arg == "--port" && i + 1 < argc) {
            remote_port = std::stoi(argv[++i]);
        }
    }

    // 1. Setup 10-VM Consistent Hashing Ring (N=5)
    fs::create_directories("logs");
    Logger dummy_logger("logs/bench_ring.log");
    MembershipList ml("127.0.0.1", std::to_string(BASE_GOSSIP_PORT), dummy_logger);
    ml.nodes.clear();
    ml.ring_nodes.clear();

    for (int i = 0; i < NUM_VMS; ++i) {
        Node n;
        n.ip = VM_RING_IPS[i];
        n.port = std::to_string(BASE_GOSSIP_PORT + i);
        n.node_id = i + 1;
        n.ring_id = SHA1::hash64(VM_RING_IPS[i]);
        n.state = MachineState::Alive;
        ml.nodes.push_back(n);
        ml.ring_nodes.push_back(n);
    }
    std::sort(ml.ring_nodes.begin(), ml.ring_nodes.end(), [](const Node &a, const Node &b) {
        return a.ring_id < b.ring_id;
    });

    // 2. Precompute the 100,000 keys and their N=5 replica indices on the 10-VM ring
    std::cerr << "[Preload] Computing SHA-1 ring routing for " << NUM_PRELOAD_KEYS << " keys..." << std::endl;
    std::vector<std::string> keys(NUM_PRELOAD_KEYS);
    std::vector<size_t> key_buckets(NUM_PRELOAD_KEYS);
    std::vector<std::vector<int>> key_replicas(NUM_PRELOAD_KEYS, std::vector<int>(REPLICA_FACTOR_N));

    for (int k = 0; k < NUM_PRELOAD_KEYS; ++k) {
        keys[k] = "key_" + std::to_string(k);
        key_buckets[k] = compute_bucket_idx(keys[k]);
        auto reps = ml.get_replicas(keys[k]);
        for (int r = 0; r < REPLICA_FACTOR_N; ++r) {
            key_replicas[k][r] = reps[r].node_id - 1; // 0..9
        }
    }

    std::string initial_val(VALUE_SIZE_BYTES, 'A');

    // =========================================================================
    // VM SERVER DAEMON MODE (--server --id <1..10>)
    // Runs on each of the 10 CS425 VMs, preloading its replica share of 100k keys
    // =========================================================================
    if (server_mode) {
        if (server_vm_id < 1 || server_vm_id > NUM_VMS) {
            std::cerr << "Error: --server requires --id <1..10>\n";
            return 1;
        }
        int my_idx = server_vm_id - 1;
        std::string data_dir = "data/bench_node_" + std::to_string(server_vm_id);
        if (fs::exists(data_dir)) fs::remove_all(data_dir);
        fs::create_directories(data_dir);

        Storage storage(data_dir);
        auto preload_self = [&]() {
            storage.clear_all();
            VersionTag init_tag{1ULL, 0};
            for (int k = 0; k < NUM_PRELOAD_KEYS; ++k) {
                for (int r = 0; r < REPLICA_FACTOR_N; ++r) {
                    if (key_replicas[k][r] == my_idx) {
                        size_t b = key_buckets[k];
                        storage.bucket[b].map[keys[k]] = {initial_val, init_tag};
                        break;
                    }
                }
            }
        };
        auto clean_disk_self = [&]() {
            if (fs::exists(data_dir)) {
                for (const auto &entry : fs::directory_iterator(data_dir)) {
                    std::error_code ec;
                    fs::remove(entry.path(), ec);
                }
            }
        };

        preload_self();
        std::cerr << "[VM " << server_vm_id << "] Preloaded replica share of 100,000 keys. Starting KVServer on port "
                  << remote_port << "...\n";

        NullBuffer null_buf;
        std::cout.rdbuf(&null_buf);

        std::atomic<bool> shutdown_requested{false};
        KVServer server(remote_port, storage, nullptr);
        server.set_mode_callback([&](const std::string &cmd, bool /*need_clear*/) {
            if (cmd == "reset_preload") {
                preload_self();
            } else if (cmd == "clean_disk") {
                clean_disk_self();
            } else if (cmd == "shutdown") {
                shutdown_requested.store(true);
            }
        });
        server.start();

        while (!shutdown_requested.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        server.stop();
        if (fs::exists(data_dir)) fs::remove_all(data_dir);
        return 0;
    }

    std::cerr << "================================================================\n";
    std::cerr << "  CS425 MP3 Performance Benchmark: Strong vs. Eventual-noRR\n";
    std::cerr << "  Execution Mode: " << (remote_mode ? "REMOTE 10-VM CLUSTER" : "LOCAL 10-NODE") << "\n";
    std::cerr << "  Cluster: 10 VMs, N = 5 | Preload: 100,000 Keys (1 KiB Values)\n";
    std::cerr << "  Workload: 50% GET / 50% PUT (Uniform Random Keys)\n";
    std::cerr << "  Duration per run: " << duration_sec << "s | Trials: " << num_trials << "\n";
    std::cerr << "================================================================\n";

    // 3. Start 10 local Storage engines and 10 KVServers (only if not in remote_mode)
    std::vector<std::string> data_dirs(NUM_VMS);
    std::vector<std::unique_ptr<Storage>> storages(NUM_VMS);
    std::vector<std::unique_ptr<KVServer>> servers(NUM_VMS);

    if (!remote_mode) {
        for (int i = 0; i < NUM_VMS; ++i) {
            data_dirs[i] = "data/bench_node_" + std::to_string(i + 1);
            if (fs::exists(data_dirs[i])) fs::remove_all(data_dirs[i]);
            fs::create_directories(data_dirs[i]);
            storages[i] = std::make_unique<Storage>(data_dirs[i]);
            servers[i] = std::make_unique<KVServer>(BASE_GOSSIP_PORT + 500 + i, *storages[i], nullptr);
            servers[i]->start();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
    }

    auto broadcast_remote_cmd = [&](const std::string &cmd_name) {
        KVMessage req;
        req.type = MessageType::SET_MODE_REQ;
        req.key = cmd_name;
        req.value = "keep";
        std::vector<std::thread> ts;
        for (int i = 0; i < NUM_VMS; ++i) {
            ts.emplace_back([&, i]() {
                KVMessage resp;
                if (!KVCoordinator::call_rpc(VM_RING_IPS[i], remote_port, req, resp, 15000)) {
                    std::cerr << "[WARN] Remote command '" << cmd_name << "' failed on VM " << (i + 1)
                              << " (" << VM_RING_IPS[i] << ":" << remote_port << ")\n";
                }
            });
        }
        for (auto &t : ts) {
            if (t.joinable()) t.join();
        }
    };

    // Helper to bulk-preload all 100,000 keys (1 KiB each) across their N=5 replicas
    auto preload_cluster = [&]() {
        if (remote_mode) {
            broadcast_remote_cmd("reset_preload");
            return;
        }
        for (int i = 0; i < NUM_VMS; ++i) {
            storages[i]->clear_all();
        }
        VersionTag init_tag{1ULL, 0};
        for (int k = 0; k < NUM_PRELOAD_KEYS; ++k) {
            size_t b = key_buckets[k];
            for (int r = 0; r < REPLICA_FACTOR_N; ++r) {
                int node_idx = key_replicas[k][r];
                storages[node_idx]->bucket[b].map[keys[k]] = {initial_val, init_tag};
            }
        }
    };

    auto clean_cluster_disk = [&]() {
        if (remote_mode) {
            broadcast_remote_cmd("clean_disk");
            return;
        }
        for (int i = 0; i < NUM_VMS; ++i) {
            if (fs::exists(data_dirs[i])) {
                for (const auto &entry : fs::directory_iterator(data_dirs[i])) {
                    fs::remove(entry.path());
                }
            }
        }
    };

    // Silence KVServer stdout per-request prints during high-throughput benchmarking
    NullBuffer null_buf;
    std::streambuf *orig_cout = std::cout.rdbuf(&null_buf);

    std::vector<int> client_counts = {1, 2, 4, 8, 10};
    struct ConfigEntry {
        std::string name;
        BenchConfig mode;
    };
    std::vector<ConfigEntry> configs = only_strong_c1
        ? std::vector<ConfigEntry>{{"strong", BenchConfig::STRONG}}
        : std::vector<ConfigEntry>{
              {"strong", BenchConfig::STRONG},
              {"eventual_r1_w1", BenchConfig::EVENTUAL_R1_W1},
              {"eventual_r2_w2", BenchConfig::EVENTUAL_R2_W2}
          };

    preload_cluster();
    std::cerr << "[Preload] 100,000 keys (x5 replicas = 500,000 entries) preloaded.\n";

    // Persistent pool of 10 BenchmarkClients reused across all trials to avoid TCP socket teardown storms
    std::vector<std::unique_ptr<BenchmarkClient>> clients;
    for (int c = 0; c < NUM_VMS; ++c) {
        clients.push_back(std::make_unique<BenchmarkClient>(c + 1, key_replicas, remote_mode, remote_port));
    }

    // Warm-up pass (0.8s) to prime OS page cache, filesystem metadata, and TCP buffers
    {
        std::string w_val(VALUE_SIZE_BYTES, 'W');
        auto w_end = std::chrono::steady_clock::now() + std::chrono::milliseconds(800);
        int wk = 0;
        while (std::chrono::steady_clock::now() < w_end) {
            clients[0]->execute_put(wk % NUM_PRELOAD_KEYS, keys[wk % NUM_PRELOAD_KEYS], w_val, BenchConfig::STRONG);
            clients[0]->execute_get((wk + 1) % NUM_PRELOAD_KEYS, keys[(wk + 1) % NUM_PRELOAD_KEYS], BenchConfig::STRONG);
            wk += 2;
        }
    }

    std::ostringstream json_ss;
    json_ss << "{\n  \"client_counts\": [1, 2, 4, 8, 10],\n  \"configs\": {\n";

    for (size_t ci = 0; ci < configs.size(); ++ci) {
        std::string cfg_name = configs[ci].name;
        BenchConfig cfg_mode = configs[ci].mode;
        std::cerr << "\n>>> Configuration: " << cfg_name << "\n";

        // Reset cluster state before each configuration
        preload_cluster();

        json_ss << "    \"" << cfg_name << "\": {\n";
        json_ss << "      \"points\": [\n";

        for (size_t pi = 0; pi < client_counts.size(); ++pi) {
            int num_clients = client_counts[pi];
            std::vector<double> tput_trials;
            std::vector<double> lat_trials;

            for (int trial = 0; trial < num_trials; ++trial) {
                // Clean disk files from previous run while keeping 100k keys in memory
                clean_cluster_disk();

                std::atomic<bool> start_flag{false};
                std::atomic<bool> stop_flag{false};
                std::vector<uint64_t> client_ops(num_clients, 0);
                std::vector<double> client_lat_sum_ms(num_clients, 0.0);
                std::vector<std::thread> client_threads;

                for (int c = 0; c < num_clients; ++c) {
                    client_threads.emplace_back([&, c, cfg_mode, trial]() {
#ifdef __APPLE__
                        pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
                        // Identical workload seed per (trial, client_id) across all configurations
                        uint64_t seed = 20261108ULL + static_cast<uint64_t>(trial) * 1000ULL + static_cast<uint64_t>(c + 1);
                        std::mt19937_64 rng(seed);
                        std::uniform_int_distribution<int> key_dist(0, NUM_PRELOAD_KEYS - 1);
                        std::uniform_int_distribution<int> op_dist(0, 99);

                        std::string val_buf(VALUE_SIZE_BYTES, 'V');
                        uint64_t seq = 0;

                        while (!start_flag.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }

                        uint64_t local_ops = 0;
                        double local_lat_ms = 0.0;

                        while (!stop_flag.load(std::memory_order_relaxed)) {
                            int k_idx = key_dist(rng);
                            bool is_put = (op_dist(rng) < 50); // 50% GET, 50% PUT

                            if (is_put) {
                                // Unique 1 KiB value per PUT operation
                                ++seq;
                                std::string header = "C" + std::to_string(c + 1) + "_T" + std::to_string(trial) + "_S" + std::to_string(seq) + "_";
                                std::memcpy(&val_buf[0], header.data(), std::min(header.size(), VALUE_SIZE_BYTES));
                            }

                            auto t0 = std::chrono::steady_clock::now();
                            bool ok = is_put ? clients[c]->execute_put(k_idx, keys[k_idx], val_buf, cfg_mode)
                                             : clients[c]->execute_get(k_idx, keys[k_idx], cfg_mode);
                            auto t1 = std::chrono::steady_clock::now();

                            if (ok) {
                                double lat = std::chrono::duration<double, std::milli>(t1 - t0).count();
                                local_ops++;
                                local_lat_ms += lat;
                            }
                        }

                        client_ops[c] = local_ops;
                        client_lat_sum_ms[c] = local_lat_ms;
                    });
                }

                auto wall_start = std::chrono::steady_clock::now();
                start_flag.store(true, std::memory_order_release);
                std::this_thread::sleep_for(std::chrono::duration<double>(duration_sec));
                stop_flag.store(true, std::memory_order_release);

                for (auto &t : client_threads) {
                    if (t.joinable()) t.join();
                }
                auto wall_end = std::chrono::steady_clock::now();
                double elapsed_s = std::chrono::duration<double>(wall_end - wall_start).count();

                uint64_t total_ops = std::accumulate(client_ops.begin(), client_ops.end(), 0ULL);
                double total_lat_ms = std::accumulate(client_lat_sum_ms.begin(), client_lat_sum_ms.end(), 0.0);

                double throughput = total_ops / elapsed_s;
                double mean_latency_ms = (total_ops > 0) ? (total_lat_ms / total_ops) : 0.0;

                tput_trials.push_back(throughput);
                lat_trials.push_back(mean_latency_ms);

                std::cerr << "  Clients=" << std::setw(2) << num_clients
                          << " | Trial " << (trial + 1)
                          << " | Ops=" << std::setw(6) << total_ops
                          << " | Throughput=" << std::fixed << std::setprecision(1) << throughput << " ops/s"
                          << " | Mean Latency=" << std::fixed << std::setprecision(2) << mean_latency_ms << " ms\n";
            }

            json_ss << "        {\n";
            json_ss << "          \"clients\": " << num_clients << ",\n";
            json_ss << "          \"throughput_trials\": [";
            for (size_t t = 0; t < tput_trials.size(); ++t) {
                json_ss << std::fixed << std::setprecision(3) << tput_trials[t] << (t + 1 < tput_trials.size() ? ", " : "");
            }
            json_ss << "],\n";
            json_ss << "          \"latency_ms_trials\": [";
            for (size_t t = 0; t < lat_trials.size(); ++t) {
                json_ss << std::fixed << std::setprecision(3) << lat_trials[t] << (t + 1 < lat_trials.size() ? ", " : "");
            }
            json_ss << "]\n";
            json_ss << "        }" << (pi + 1 < client_counts.size() ? "," : "") << "\n";
        }

        json_ss << "      ]\n";
        json_ss << "    }" << (ci + 1 < configs.size() ? "," : "") << "\n";
    }

    json_ss << "  }\n}\n";

    std::cout.rdbuf(orig_cout);

    std::ofstream ofs(json_out);
    ofs << json_ss.str();
    ofs.close();
    std::cerr << "\n[Saved] Benchmark results written to " << json_out << "\n";

    clients.clear();
    if (remote_mode) {
        broadcast_remote_cmd("shutdown");
    } else {
        for (int i = 0; i < NUM_VMS; ++i) {
            if (servers[i]) servers[i]->stop();
            if (fs::exists(data_dirs[i])) fs::remove_all(data_dirs[i]);
        }
    }
    return 0;
}

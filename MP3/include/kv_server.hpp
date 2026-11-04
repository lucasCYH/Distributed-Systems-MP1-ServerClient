#pragma once
#include <atomic>
#include <string>
#include <thread>
#include <storage.hpp>
#include <functional>

class KVServer {
public:
    // Recommended port is gossip_port + 500
    KVServer(int port, Storage &storage);
    ~KVServer();

    void start();
    void stop();
    void set_mode_callback(std::function<void(const std::string&, bool)> cb) {
        on_set_mode = cb;
    }

private:
    int port;
    Storage &storage;
    int server_fd{-1};
    std::atomic<bool> is_running{false};
    std::thread listen_thread;

    void listen_loop();
    void handle_client(int client_fd);
    static std::string get_timestamp_str();
    std::function<void(const std::string&, bool)> on_set_mode;
};
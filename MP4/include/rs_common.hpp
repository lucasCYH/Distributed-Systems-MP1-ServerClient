#pragma once

#include <atomic>
#include <fstream>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace rs {

// Return current local wall-clock time as an ISO-8601 string:
// "YYYY-MM-DDTHH:MM:SS.mmm"
std::string iso_timestamp_now();

// Split a string by a single character delimiter (keeps empty fields).
std::vector<std::string> split_char(const std::string &s, char delim);

// Join a vector of strings using a single character delimiter.
std::string join_char(const std::vector<std::string> &parts, char delim);

// Thread-safe Audit Trail logger.
// Each run / task opens a new file and appends lines prefixed with an ISO timestamp.
class AuditLogger
{
public:
    explicit AuditLogger(const std::string &file_path);
    ~AuditLogger();

    // Append one timestamped line to the audit log file.
    void log(const std::string &message);

    // Return the path of this audit log file.
    const std::string &path() const { return log_path; }

private:
    std::string log_path;
    std::ofstream ofs;
    std::mutex mx;
};

// Simple length-prefixed TCP helpers for RainStorm control & data messages.
// Wire format: [4-byte big-endian payload length][payload bytes].
namespace net {

// Send a single request string to (ip, port) and wait for one reply string.
// Returns std::nullopt on connect/send/recv failure or timeout.
std::optional<std::string> call(const std::string &ip, int port,
                                const std::string &request, int timeout_ms = 2000);

// Lightweight multi-threaded TCP server that handles one request->reply per connection.
class TcpServer
{
public:
    using HandlerFn = std::function<std::string(const std::string &)>;

    TcpServer();
    ~TcpServer();

    // Bind to `port` (0 = OS picks a free ephemeral port) and start accepting in background.
    // Returns the actual bound port, or -1 on error.
    int start(int port, HandlerFn handler);

    // Stop the accept loop and join the background thread.
    void stop();

    int port() const { return bound_port; }

private:
    void accept_loop();

    int listen_fd;
    int bound_port;
    std::atomic<bool> running;
    HandlerFn req_handler;
    std::thread accept_thread;
};

} // namespace net
} // namespace rs

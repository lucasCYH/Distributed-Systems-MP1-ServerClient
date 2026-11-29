#pragma once

#include <atomic>
#include <chrono>
#include <optional>
#include <string>
#include <connection.hpp>
#include <node.hpp>

// Lightweight client used by RainStorm processes to talk to the local DKVS (mp3) node.
// It sends CLIENT_PUT / CLIENT_GET over TCP to 127.0.0.1:<kv_port>.
class DKVSClient
{
public:
    // Construct a client pointing to a DKVS node (defaults to 127.0.0.1 and port 9580).
    explicit DKVSClient(const std::string &ip = "127.0.0.1", int kv_port = 9580);

    // Store (key, value) into DKVS. Returns true if the write succeeded (Status::OK).
    bool Put(const std::string &key, const std::string &value);

    // Fetch the value for key from DKVS.
    // Returns the value string if found, or std::nullopt if not found / timeout / error.
    std::optional<std::string> Get(const std::string &key);

private:
    Node target_node;                // Destination DKVS node (IP + KV port)
    std::atomic<int> next_req_id;    // Monotonically increasing request ID for RPC tracking
    std::chrono::milliseconds timeout_ms; // Per-RPC timeout
};

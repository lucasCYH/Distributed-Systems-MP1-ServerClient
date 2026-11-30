#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace rs {

// A single data record flowing between RainStorm stages.
struct Tuple
{
    std::string id;    // Deterministic unique ID (e.g., "src_1" or "src_1#0")
    std::string key;   // Partitioning key
    std::string value; // Payload (e.g., CSV line or column value)
};

// Downstream routing entry for one task in the next stage.
struct RouteEntry
{
    std::string task_id;
    std::string ip;
    int port;
};

// Escape '\', '|', '\t', '\n', '\r' so arbitrary CSV text can be safely sent
// over line-delimited pipes or '|' delimited TCP messages.
std::string escape_field(const std::string &s);

// Reverse of escape_field().
std::string unescape_field(const std::string &s);

// Partition key uniformly across `num_tasks` using std::hash.
size_t hash_partition(const std::string &key, size_t num_tasks);

// Serialize/deserialize a list of RouteEntry: "id@ip:port,id2@ip2:port2".
std::string serialize_routes(const std::vector<RouteEntry> &routes);
std::vector<RouteEntry> deserialize_routes(const std::string &s);

} // namespace rs

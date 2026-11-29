#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <node.hpp>

// A node's KV server listens on its gossip port + KV_PORT_OFFSET (9080 -> 9580).
constexpr int KV_PORT_OFFSET{500};
inline Node kvNode(Node n) { n.port = std::to_string(std::stoi(n.port) + KV_PORT_OFFSET); return n; }
constexpr std::chrono::milliseconds TIMEOUT{1000};

enum class Op : uint8_t
{
    READ,      // ABD phase 1 / eventual get：return (value, tag)
    WRITE,     // Write with tag，只有比本機新才覆蓋
    GET_LOCAL, // getfromreplica：only read local machine, no repair
    SET_MODE,  // switch mode（Strong ↔ Eventual clear the data）
    LISTSTORE, // 選用
    MULTIPUT,
    GET_MODE,  // a restarting node asks a peer for the current mode
    REPAIR,    // eventual-RR read repair: same as WRITE, but logged as a repair
    CLIENT_PUT, // external/RainStorm client asks local DKVS node to Put(key, value)
    CLIENT_GET, // external/RainStorm client asks local DKVS node to Get(key)
};

enum class Status : uint8_t
{
    OK,
    NOT_FOUND,
    TIMEOUT,
    ERROR
};
enum class Mode : uint8_t
{
    STRONG,
    EVENTUAL_NORR,
    EVENTUAL_RR
};

struct Tag
{
    long long ts = 0; // Strong：counter；Eventual：timestamp
    int node_id = 0;
    bool operator<(const Tag &o) const
    {
        return ts != o.ts ? ts < o.ts : node_id < o.node_id;
    }
    bool operator==(const Tag &o) const { return ts == o.ts && node_id == o.node_id; }
};

struct Request
{
    int id;
    int from;
    Op op;
    Mode mode; // declined when replica mode does not match
    std::string key;
    Tag tag;           // used by write only
    std::string value; // used by write only
};

struct Response
{
    int id;
    int from;
    Status status;
    Tag tag;           // replica 本機的 tag，NOT_FOUND 時為 {0,0}
    std::string value; // 只有 READ / GET_LOCAL 且 OK 時才有值
};

std::string serializeRequest(const Request &r);
std::string serializeResponse(const Response &r);

std::optional<Request> deserializeRequest(std::string_view buf);
std::optional<Response> deserializeResponse(std::string_view buf);

bool readFull(int fd, char *buf, size_t n);
bool writeFull(int fd, const char *buf, size_t n);

namespace rpc
{
    std::optional<Response> Call(const Node &to, const Request &req,
                                 std::chrono::milliseconds timeout);
    std::vector<Response> BroadCast(const Request &req, const std::vector<Node> &nodes, const std::chrono::milliseconds timeout, int first_n);
    void Serve(uint16_t port, std::function<Response(const Request &)> handler);
}

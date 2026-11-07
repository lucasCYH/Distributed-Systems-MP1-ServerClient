#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <node.hpp>

constexpr int KVPORT {8083};
constexpr std::chrono::milliseconds TIMEOUT {1000};

enum class Op : uint8_t {
    READ,        // ABD phase 1 / eventual get：回傳 (value, tag)
    WRITE,       // 帶 tag 寫入，只有比本機新才覆蓋
    GET_LOCAL,   // getfromreplica：只讀本機，不做 repair
    SET_MODE,    // 切換模式（Strong ↔ Eventual 時清空資料）
    LISTSTORE,   // 選用
};

enum class Status : uint8_t { OK, NOT_FOUND, TIMEOUT, ERROR };
enum class Mode   : uint8_t { STRONG, EVENTUAL_NORR, EVENTUAL_RR };

struct Tag {
    long long ts = 0;       // Strong：counter；Eventual：timestamp
    int node_id = 0;
    bool operator<(const Tag& o) const {
        return ts != o.ts ? ts < o.ts : node_id < o.node_id;
    }
    bool operator==(const Tag& o) const { return ts == o.ts && node_id == o.node_id; }
};

struct Request {
    int         id;
    int         from;
    Op          op;
    Mode        mode;   // declined when replica mode does not match
    std::string key;
    Tag         tag;    // used by write only
    std::string value;  // used by write only
};

struct Response {
    int         id;
    int         from;
    Status      status;
    Tag         tag;    // replica 本機的 tag，NOT_FOUND 時為 {0,0}
    std::string value;  // 只有 READ / GET_LOCAL 且 OK 時才有值
};

std::string serializeRequest(const Request& r);
std::string serializeResponse(const Response& r);

std::optional<Request>  deserializeRequest(std::string_view buf);
std::optional<Response> deserializeResponse(std::string_view buf);

bool ReadFull(int fd, char* buf, size_t n);
bool WriteFull(int fd, const char* buf, size_t n);

namespace rpc {
    std::optional<Response> Call(const Node& to, const Request& req,
                                 std::chrono::milliseconds timeout);
    void Serve(uint16_t port, std::function<Response(const Request&)> handler);
}

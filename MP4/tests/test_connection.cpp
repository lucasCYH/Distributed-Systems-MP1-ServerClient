// Tests for connection.cpp: request/response encoding and rpc::Call / rpc::Serve.
#include <atomic>
#include <chrono>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <connection.hpp>
#include "test_util.hpp"

namespace {

std::string binary_blob(size_t n) {
    std::string s(n, '\0');
    for (size_t i = 0; i < n; ++i) s[i] = static_cast<char>((i * 131 + 7) & 0xFF);
    return s;
}

Request sample_request() {
    return Request{123456, 3, Op::WRITE, Mode::STRONG, std::string("k\0ey", 4),
                   Tag{-5, 9}, std::string("va\0l\nue", 7)};
}

// Echo server: value = key + "|" + value, tag and id copied back.
Response echo(const Request &r) {
    return Response{r.id, 42, Status::OK, r.tag, r.key + "|" + r.value};
}

} // namespace

// ---------------- serialization ----------------

TEST(request_roundtrip_keeps_every_field) {
    Request in = sample_request();
    std::optional<Request> out = deserializeRequest(serializeRequest(in));
    REQUIRE(out.has_value());
    CHECK_EQ(out->id, in.id);
    CHECK_EQ(out->from, in.from);
    CHECK(out->op == in.op);
    CHECK(out->mode == in.mode);
    CHECK_EQ(out->key, in.key);
    CHECK_EQ(out->tag, in.tag);
    CHECK_EQ(out->value, in.value);
}

TEST(response_roundtrip_keeps_every_field) {
    Response in{77, 5, Status::NOT_FOUND, Tag{1LL << 40, 3}, std::string("x\0y", 3)};
    std::optional<Response> out = deserializeResponse(serializeResponse(in));
    REQUIRE(out.has_value());
    CHECK_EQ(out->id, in.id);
    CHECK_EQ(out->from, in.from);
    CHECK_EQ(out->status, in.status);
    CHECK_EQ(out->tag, in.tag);
    CHECK_EQ(out->value, in.value);
}

TEST(roundtrip_with_empty_strings) {
    Request in{0, 0, Op::READ, Mode::EVENTUAL_RR, "", Tag{}, ""};
    std::optional<Request> out = deserializeRequest(serializeRequest(in));
    REQUIRE(out.has_value());
    CHECK_EQ(out->key, std::string());
    CHECK_EQ(out->value, std::string());
}

TEST(roundtrip_with_1mib_binary_value) {
    Request in = sample_request();
    in.value = binary_blob(1 << 20);
    std::optional<Request> out = deserializeRequest(serializeRequest(in));
    REQUIRE(out.has_value());
    CHECK_EQ(out->value, in.value);
}

TEST(truncated_buffers_are_rejected) {
    std::string req = serializeRequest(sample_request());
    for (size_t len = 0; len < req.size(); ++len)
        if (deserializeRequest(std::string_view(req).substr(0, len)))
            tu::fail(__FILE__, __LINE__, "request accepted at length " + std::to_string(len));

    std::string res = serializeResponse(Response{1, 2, Status::OK, Tag{3, 4}, "abc"});
    for (size_t len = 0; len < res.size(); ++len)
        if (deserializeResponse(std::string_view(res).substr(0, len)))
            tu::fail(__FILE__, __LINE__, "response accepted at length " + std::to_string(len));
}

TEST(trailing_bytes_are_rejected) {
    CHECK(!deserializeRequest(serializeRequest(sample_request()) + "x"));
    CHECK(!deserializeResponse(serializeResponse(Response{1, 2, Status::OK, Tag{}, ""}) + "x"));
}

// ---------------- rpc::Call / rpc::Serve ----------------

TEST(rpc_call_reaches_server_and_gets_reply) {
    int port = tu::next_port();
    tu::start_server(port, echo);

    Request req = sample_request();
    std::optional<Response> res = rpc::Call(tu::local_node(port), req, tu::ms(1000));
    REQUIRE(res.has_value());
    CHECK_EQ(res->id, req.id);
    CHECK_EQ(res->from, 42);
    CHECK_EQ(res->status, Status::OK);
    CHECK_EQ(res->tag, req.tag);
    CHECK_EQ(res->value, req.key + "|" + req.value);
}

TEST(rpc_call_carries_1mib_binary_value) {
    int port = tu::next_port();
    tu::start_server(port, echo);

    Request req = sample_request();
    req.key = "big";
    req.value = binary_blob(1 << 20);
    std::optional<Response> res = rpc::Call(tu::local_node(port), req, tu::ms(3000));
    REQUIRE(res.has_value());
    CHECK_EQ(res->value, "big|" + req.value);
}

TEST(rpc_many_sequential_calls) {
    int port = tu::next_port();
    tu::start_server(port, echo);

    int ok = 0;
    for (int i = 0; i < 50; ++i) {
        Request req{i, 1, Op::READ, Mode::STRONG, "k" + std::to_string(i), Tag{}, ""};
        std::optional<Response> res = rpc::Call(tu::local_node(port), req, tu::ms(1000));
        if (res && res->id == i && res->value == req.key + "|") ++ok;
    }
    CHECK_EQ(ok, 50);
}

TEST(rpc_concurrent_calls_get_their_own_reply) {
    int port = tu::next_port();
    tu::start_server(port, echo);

    std::atomic<int> ok{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 16; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 5; ++i) {
                int id = t * 100 + i;
                Request req{id, t, Op::READ, Mode::STRONG, "key" + std::to_string(id), Tag{}, ""};
                std::optional<Response> res = rpc::Call(tu::local_node(port), req, tu::ms(2000));
                if (res && res->id == id && res->value == req.key + "|") ++ok;
            }
        });
    }
    for (auto &th : threads) th.join();
    CHECK_EQ(ok.load(), 80);
}

TEST(rpc_call_to_closed_port_fails_fast) {
    int port = tu::next_port(); // nothing listens here
    auto start = std::chrono::steady_clock::now();
    std::optional<Response> res = rpc::Call(tu::local_node(port), sample_request(), tu::ms(1000));
    CHECK(!res.has_value());
    CHECK(tu::elapsed_ms(start) < 500);
}

TEST(rpc_call_times_out_on_slow_server) {
    int port = tu::next_port();
    tu::start_server(port, [](const Request &r) {
        std::this_thread::sleep_for(tu::ms(1500));
        return echo(r);
    });

    auto start = std::chrono::steady_clock::now();
    std::optional<Response> res = rpc::Call(tu::local_node(port), sample_request(), tu::ms(300));
    long long took = tu::elapsed_ms(start);
    CHECK(!res.has_value());
    CHECK(took >= 250);
    CHECK(took < 1200);
}

int main(int argc, char **argv) { return tu::run_all("test_connection", argc, argv); }

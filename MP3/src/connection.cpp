#include <connection.hpp>
#include <sys/socket.h>
#include <netinet/in.h>
#include <functional>
#include <arpa/inet.h>
#include <unistd.h>
#include <sys/time.h>
#include <cerrno>
#include <condition_variable>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>
#include <thread>

bool writeFull(int fd, const char *buf, size_t n)
{
    size_t sent = 0;
    while (sent < n)
    {
        ssize_t r = ::send(fd, buf + sent, n - sent, 0);
        if (r < 0)
        {
            if (errno == EINTR)
                continue;
            return false;
        }
        sent += r;
    }
    return true;
}

bool readFull(int fd, char *buf, size_t n)
{
    size_t got = 0;
    while (got < n)
    {
        ssize_t r = ::recv(fd, buf + got, n - got, 0);
        if (r == 0)
            return false; // 對方關閉
        if (r < 0)
        {
            if (errno == EINTR)
                continue;
            return false;
        }
        got += r;
    }
    return true;
}

namespace
{
    template <class T>
    void put(std::string &o, T v) { o.append((const char *)&v, sizeof v); }
    void put(std::string &o, const std::string &s)
    {
        put(o, (uint32_t)s.size());
        o += s;
    }

    template <class T>
    bool get(std::string_view &i, T &v)
    {
        if (i.size() < sizeof v)
            return false;
        memcpy(&v, i.data(), sizeof v);
        i.remove_prefix(sizeof v);
        return true;
    }
    bool get(std::string_view &i, std::string &s)
    {
        uint32_t n;
        if (!get(i, n) || i.size() < n)
            return false;
        s.assign(i.data(), n);
        i.remove_prefix(n);
        return true;
    }
} // namespace

std::string serializeRequest(const Request &r)
{
    std::string o;
    o.reserve(34 + r.key.size() + r.value.size());
    put(o, r.id);
    put(o, r.from);
    put(o, r.op);
    put(o, r.mode);
    put(o, r.tag.ts);
    put(o, r.tag.node_id);
    put(o, r.key);
    put(o, r.value);
    return o;
}

std::string serializeResponse(const Response &r)
{
    std::string o;
    o.reserve(29 + r.value.size());
    put(o, r.id);
    put(o, r.from);
    put(o, r.status);
    put(o, r.tag.ts);
    put(o, r.tag.node_id);
    put(o, r.value);
    return o;
}

std::optional<Request> deserializeRequest(std::string_view i)
{
    Request r;
    if (get(i, r.id) && get(i, r.from) && get(i, r.op) && get(i, r.mode) &&
        get(i, r.tag.ts) && get(i, r.tag.node_id) && get(i, r.key) && get(i, r.value) && i.empty())
        return r;
    return std::nullopt;
}

std::optional<Response> deserializeResponse(std::string_view i)
{
    Response r;
    if (get(i, r.id) && get(i, r.from) && get(i, r.status) &&
        get(i, r.tag.ts) && get(i, r.tag.node_id) && get(i, r.value) && i.empty())
        return r;
    return std::nullopt;
}

std::optional<Response> rpc::Call(const Node &to, const Request &req,
                                  std::chrono::milliseconds timeout)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return std::nullopt;

    timeval tv{};
    tv.tv_sec = timeout.count() / 1000;
    tv.tv_usec = (timeout.count() % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    // Close with RST instead of FIN: one connection per RPC would otherwise
    // leave a TIME_WAIT socket per call and run out of ports under load. We
    // only close after the whole response arrived (or we gave up on it).
    linger lg{1, 0};
    setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(std::stoi(to.port));
    if (inet_pton(AF_INET, to.ip.c_str(), &addr.sin_addr) != 1)
    {
        close(fd);
        return std::nullopt;
    }

    if (connect(fd, (sockaddr *)&addr, sizeof addr) < 0)
    {
        close(fd);
        return std::nullopt;
    }

    std::string frame = serializeRequest(req);
    uint32_t flen = htonl(frame.size());
    if (!writeFull(fd, (char *)&flen, 4) ||
        !writeFull(fd, frame.data(), frame.size()))
    {
        close(fd);
        return std::nullopt;
    }

    // Read byte first then read the whole message
    uint32_t len;
    if (!readFull(fd, reinterpret_cast<char *>(&len), 4))
    {
        close(fd);
        return std::nullopt;
    }
    len = ntohl(len);
    std::string payload(len, '\0');
    if (len > 0 && !readFull(fd, payload.data(), len))
    {
        close(fd);
        return std::nullopt;
    }

    close(fd);
    return deserializeResponse(payload); // return optional<Response>
}

void rpc::Serve(uint16_t port, std::function<Response(const Request &)> handler)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0)
        throw std::runtime_error("socket failed");

    int opt = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);
    if (bind(lfd, (sockaddr *)&addr, sizeof(addr)) < 0 || listen(lfd, SOMAXCONN) < 0)
        throw std::runtime_error("bind/listen failed");

    for (;;)
    {
        int cfd = accept(lfd, nullptr, nullptr);
        if (cfd < 0)
            continue;

        std::thread([cfd, handler]
                    {
            timeval tv{30, 0};
            setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

            for (;;)
            {
                uint32_t len;
                if (!readFull(cfd, reinterpret_cast<char *>(&len), 4))
                    break;
                len = ntohl(len);
                if (len > (2u << 20))
                    break;

                std::string buf(len, '\0');
                if (len > 0 && !readFull(cfd, buf.data(), len))
                    break;

                std::optional<Request> req = deserializeRequest(buf);
                if (!req)
                    break;

                std::string out = serializeResponse(handler(*req));
                uint32_t olen = htonl(out.size());
                if (!writeFull(cfd, reinterpret_cast<char *>(&olen), 4) ||
                    !writeFull(cfd, out.data(), out.size()))
                    break;
            }
            close(cfd); })
            .detach();
    }
}

std::vector<Response> rpc::BroadCast(const Request &req, const std::vector<Node> &nodes, const std::chrono::milliseconds timeout, int need)
{
    struct Shared
    {
        int arrived = 0;
        std::mutex m;
        std::condition_variable cv;
        std::vector<Response> responses;
    };
    auto s = std::make_shared<Shared>();
    const int total = static_cast<int>(nodes.size());

    int node_size = nodes.size();
    for (int i = 0; i < node_size; ++i)
    {
        const Node& n = nodes[i];
        std::thread([s, n, req, timeout]
                    {
            std::optional<Response> res = rpc::Call(n, req, timeout);
            {
                std::lock_guard<std::mutex> lg(s->m);
                ++s->arrived;
                if (res)
                    s->responses.push_back(std::move(*res));
            }
            s->cv.notify_all(); })
            .detach();
    }
    std::unique_lock<std::mutex> lk(s->m);
    s->cv.wait_for(lk, timeout, [&]
                   { return s->responses.size() >= static_cast<size_t>(need) || s->arrived == total; });
    return s->responses;
}
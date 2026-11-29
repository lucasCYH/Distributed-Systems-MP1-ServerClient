#include <rs_common.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <filesystem>

namespace rs {

std::string iso_timestamp_now()
{
    // Get current system clock time and extract milliseconds.
    auto now = std::chrono::system_clock::now();
    auto ms_total = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch());
    long long ms_part = ms_total.count() % 1000;
    std::time_t sec = std::chrono::system_clock::to_time_t(now);

    // Convert to local calendar time (thread-safe localtime_r).
    std::tm tm_local{};
    localtime_r(&sec, &tm_local);

    char buf[32];
    std::snprintf(buf, sizeof(buf), "%04d-%02d-%02dT%02d:%02d:%02d.%03lld",
                  tm_local.tm_year + 1900,
                  tm_local.tm_mon + 1,
                  tm_local.tm_mday,
                  tm_local.tm_hour,
                  tm_local.tm_min,
                  tm_local.tm_sec,
                  ms_part);
    return std::string(buf);
}

std::vector<std::string> split_char(const std::string &s, char delim)
{
    std::vector<std::string> out;
    size_t start = 0;
    while (true)
    {
        size_t pos = s.find(delim, start);
        if (pos == std::string::npos)
        {
            out.push_back(s.substr(start));
            break;
        }
        out.push_back(s.substr(start, pos - start));
        start = pos + 1;
    }
    return out;
}

std::string join_char(const std::vector<std::string> &parts, char delim)
{
    std::string out;
    for (size_t i = 0; i < parts.size(); ++i)
    {
        if (i > 0)
        {
            out.push_back(delim);
        }
        out += parts[i];
    }
    return out;
}

AuditLogger::AuditLogger(const std::string &file_path) : log_path(file_path)
{
    // Create parent directory if it does not exist yet.
    std::filesystem::path p(file_path);
    if (p.has_parent_path())
    {
        std::filesystem::create_directories(p.parent_path());
    }
    // Open in append mode so existing entries are never truncated.
    ofs.open(file_path, std::ios::out | std::ios::app);
}

AuditLogger::~AuditLogger()
{
    std::lock_guard<std::mutex> lock(mx);
    if (ofs.is_open())
    {
        ofs.flush();
        ofs.close();
    }
}

void AuditLogger::log(const std::string &message)
{
    std::lock_guard<std::mutex> lock(mx);
    if (!ofs.is_open())
    {
        return;
    }
    ofs << "[" << iso_timestamp_now() << "] " << message << "\n";
    ofs.flush(); // Flush immediately so TA can tail/grep the file in real time.
}

namespace net {

// Helper: write exactly `n` bytes to `fd`. Returns false if socket closes or errors.
static bool write_exact(int fd, const char *buf, size_t n)
{
    size_t sent = 0;
    while (sent < n)
    {
        ssize_t w = ::send(fd, buf + sent, n - sent, 0);
        if (w <= 0)
        {
            if (w < 0 && errno == EINTR) continue;
            return false;
        }
        sent += static_cast<size_t>(w);
    }
    return true;
}

// Helper: read exactly `n` bytes from `fd`. Returns false if socket closes or errors.
static bool read_exact(int fd, char *buf, size_t n)
{
    size_t got = 0;
    while (got < n)
    {
        ssize_t r = ::recv(fd, buf + got, n - got, 0);
        if (r <= 0)
        {
            if (r < 0 && errno == EINTR) continue;
            return false;
        }
        got += static_cast<size_t>(r);
    }
    return true;
}

// Helper: send a 4-byte length header followed by the payload bytes.
static bool send_frame(int fd, const std::string &msg)
{
    uint32_t len_net = htonl(static_cast<uint32_t>(msg.size()));
    if (!write_exact(fd, reinterpret_cast<const char *>(&len_net), sizeof(len_net)))
    {
        return false;
    }
    if (msg.empty())
    {
        return true;
    }
    return write_exact(fd, msg.data(), msg.size());
}

// Helper: receive a 4-byte length header followed by the payload bytes.
static std::optional<std::string> recv_frame(int fd)
{
    uint32_t len_net = 0;
    if (!read_exact(fd, reinterpret_cast<char *>(&len_net), sizeof(len_net)))
    {
        return std::nullopt;
    }
    uint32_t len = ntohl(len_net);
    // Sanity limit: 16 MiB max frame size to avoid bad allocations.
    if (len > 16u * 1024u * 1024u)
    {
        return std::nullopt;
    }
    std::string payload(len, '\0');
    if (len > 0 && !read_exact(fd, &payload[0], len))
    {
        return std::nullopt;
    }
    return payload;
}

std::optional<std::string> call(const std::string &ip, int port,
                                const std::string &request, int timeout_ms)
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
    {
        return std::nullopt;
    }

    // Set send/recv timeouts so RPCs never hang forever.
    struct timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) <= 0)
    {
        ::close(fd);
        return std::nullopt;
    }

    if (::connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0)
    {
        ::close(fd);
        return std::nullopt;
    }

    if (!send_frame(fd, request))
    {
        ::close(fd);
        return std::nullopt;
    }

    std::optional<std::string> reply = recv_frame(fd);
    ::close(fd);
    return reply;
}

TcpServer::TcpServer() : listen_fd(-1), bound_port(-1), running(false) {}

TcpServer::~TcpServer()
{
    stop();
}

int TcpServer::start(int port, HandlerFn handler)
{
    req_handler = handler;
    listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0)
    {
        return -1;
    }

    int opt = 1;
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (::bind(listen_fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0)
    {
        ::close(listen_fd);
        listen_fd = -1;
        return -1;
    }

    if (::listen(listen_fd, 64) < 0)
    {
        ::close(listen_fd);
        listen_fd = -1;
        return -1;
    }

    // Query the actual assigned port (useful when caller passed port = 0).
    sockaddr_in actual{};
    socklen_t alen = sizeof(actual);
    if (::getsockname(listen_fd, reinterpret_cast<sockaddr *>(&actual), &alen) == 0)
    {
        bound_port = ntohs(actual.sin_port);
    }

    running = true;
    accept_thread = std::thread(&TcpServer::accept_loop, this);
    return bound_port;
}

void TcpServer::stop()
{
    if (!running.exchange(false))
    {
        return;
    }
    if (listen_fd >= 0)
    {
        ::shutdown(listen_fd, SHUT_RDWR);
        ::close(listen_fd);
        listen_fd = -1;
    }
    if (accept_thread.joinable())
    {
        accept_thread.join();
    }
}

void TcpServer::accept_loop()
{
    while (running)
    {
        // Use poll with a short timeout so stop() wakes up promptly.
        struct pollfd pfd{};
        pfd.fd = listen_fd;
        pfd.events = POLLIN;
        int ret = ::poll(&pfd, 1, 100);
        if (ret <= 0)
        {
            continue;
        }

        int client_fd = ::accept(listen_fd, nullptr, nullptr);
        if (client_fd < 0)
        {
            continue;
        }

        // Handle each client request in a detached worker thread.
        std::thread([this, client_fd]() {
            std::optional<std::string> req = recv_frame(client_fd);
            if (req.has_value() && req_handler)
            {
                std::string resp = req_handler(*req);
                send_frame(client_fd, resp);
            }
            ::close(client_fd);
        }).detach();
    }
}

} // namespace net
} // namespace rs

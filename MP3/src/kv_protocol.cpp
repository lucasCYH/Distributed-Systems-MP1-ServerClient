#include <kv_protocol.hpp>
#include <unistd.h>
#include <sys/socket.h>

bool write_all(int fd, const void* buf, size_t len){
    const char* ptr = static_cast<const char*>(buf);
    size_t total = 0;
    while(total < len) {
        ssize_t n = write(fd, ptr + total, len - total);
        if (n <= 0) return false;
        total = total + n;
    }

    return true;
}

bool read_all(int fd, void* buf, size_t len) {
    char* ptr = static_cast<char*>(buf);
    size_t total = 0;
    while(total < len) {
        ssize_t n = read(fd, ptr + total, len - total);
        if (n <= 0) return false;
        total = total + n;
    }

    return true;
}

bool send_message(int fd, const KVMessage& msg) {
    uint8_t type = static_cast<uint8_t>(msg.type);
    uint8_t status = static_cast<uint8_t>(msg.status);
    uint64_t ts = msg.tag.timestamp;
    int32_t pid = msg.tag.process_id;
    uint32_t klen = static_cast<uint32_t>(msg.key.size());
    uint32_t vlen = static_cast<uint32_t>(msg.value.size());

    // check length of message
    if (! write_all(fd, &type, sizeof(type)) || 
        ! write_all(fd, &status, sizeof(status)) ||
        ! write_all(fd, &ts, sizeof(ts)) || 
        ! write_all(fd, &pid, sizeof(pid)) ||
        ! write_all(fd, &klen, sizeof(klen)) ||
        ! write_all(fd, &vlen, sizeof(vlen))) 
        return false;

    if (klen > 0) {
        if (! write_all(fd, msg.key.data(), klen)) return false;
    }

    if (vlen > 0) {
        if (! write_all(fd, msg.value.data(), vlen)) return false;
    }

    return true;
}

bool recv_message(int fd, KVMessage& msg) {
    uint8_t type = 0;
    uint8_t status = 0;
    uint64_t ts = 0;
    int32_t pid = 0;
    uint32_t klen = 0;
    uint32_t vlen = 0;

    // check length of message
    if (! read_all(fd, &type, sizeof(type)) || 
        ! read_all(fd, &status, sizeof(status)) ||
        ! read_all(fd, &ts, sizeof(ts)) || 
        ! read_all(fd, &pid, sizeof(pid)) ||
        ! read_all(fd, &klen, sizeof(klen)) ||
        ! read_all(fd, &vlen, sizeof(vlen))) 
        return false;

    msg.type = static_cast<MessageType>(type);
    msg.status = static_cast<ResponseStatus>(status);
    msg.tag.timestamp = ts;
    msg.tag.process_id = pid;

    if (klen > 0) {
        msg.key.resize(klen);
        if (! read_all(fd, &msg.key[0], klen)) return false;
    } else {
        msg.key.clear();
    }

    if (vlen > 0) {
        // 2MiB prevent memory leak
        if (vlen > 2 * 1024 * 1024) return false;
        msg.value.resize(vlen);
        if (! read_all(fd, &msg.value[0], vlen)) return false;
    } else {
        msg.value.clear();
    }

    return true;
}
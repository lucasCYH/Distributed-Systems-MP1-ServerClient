#include <fcntl.h>
#include <store.hpp>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <fstream>

LocalStorage::LocalStorage(const std::string& dir) {
    mkdir(dir.c_str(), 0755);
    std::string path = dir + "/kv.log";
    file_path = path;
    mode_path = dir + "/mode";
    fd = open(path.c_str(), O_RDWR | O_CREAT | O_APPEND, 0644);
    if (fd < 0)
        throw std::runtime_error("open " + path + ": " + strerror(errno));
}

LocalStorage::~LocalStorage() {
    if (fd >= 0) close(fd);
}

std::vector<std::string> LocalStorage::ListKeys() {
    std::lock_guard<std::mutex> g(mx);
    std::vector<std::string> out;
    for (auto [k,_]: store) {
        out.push_back(k);
    }
    return out;
}

bool LocalStorage::Write(const std::string& k, const std::string& v, const Tag& tag) {
    std::lock_guard<std::mutex> g(mx);

    auto it = store.find(k);
    bool update = (it == store.end()) || (it->second.first < tag);
    if (!update)
        return true;

    if (!_AppendEntry({k, v, tag}))
        return false;

    store[k] = {tag, v};
    return true;
}

std::optional<std::pair<Tag, std::string>> LocalStorage::Find(const std::string& k) {
    std::lock_guard<std::mutex> g(mx);
    if (store.find(k) != store.end())
        return store[k];
    return std::nullopt;
}

void LocalStorage::Clear() {
    std::lock_guard<std::mutex> g(mx);
    store.clear();
    ftruncate(fd, 0);   // fd is O_APPEND, so later writes start at 0
}

bool LocalStorage::_AppendEntry(const Entry& e) {
    uint32_t klen = e.k.size();
    uint32_t vlen = e.v.size();

    std::string rec;
    rec.append((const char*)&klen, 4);
    rec.append(e.k);
    rec.append((const char*)&e.tag.ts, sizeof(e.tag.ts));
    rec.append((const char*)&e.tag.node_id, sizeof(e.tag.node_id));
    rec.append((const char*)&vlen, 4);
    rec.append(e.v);

    size_t off = 0;
    while (off < rec.size()) {
        ssize_t n = write(fd, rec.data() + off, rec.size() - off);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        off += n;
    }
    return fsync(fd) == 0;
}

void LocalStorage::Restore() {
    std::lock_guard<std::mutex> g(mx);
    store.clear();

    std::ifstream in(file_path, std::ios::binary);
    off_t good = 0;
    Entry e;
    uint32_t klen, vlen;

    while (in.read((char*)&klen, 4)) {
        e.k.resize(klen);
        e.v.clear();
        if (!in.read(e.k.data(), klen)) break;
        if (!in.read((char*)&e.tag.ts, sizeof e.tag.ts)) break;
        if (!in.read((char*)&e.tag.node_id, sizeof e.tag.node_id)) break;
        if (!in.read((char*)&vlen, 4)) break;
        e.v.resize(vlen);
        if (!in.read(e.v.data(), vlen)) break;

        good = in.tellg();
        auto it = store.find(e.k);
        if (it == store.end() || it->second.first < e.tag)
            store[e.k] = {e.tag, e.v};
    }

    ftruncate(fd, good);
}

std::optional<Mode> LocalStorage::LoadMode() {
    std::ifstream in(mode_path);
    int m;
    if (!(in >> m) || m < 0 || m > static_cast<int>(Mode::EVENTUAL_RR))
        return std::nullopt;
    return static_cast<Mode>(m);
}

void LocalStorage::SaveMode(Mode m) {
    std::ofstream out(mode_path, std::ios::trunc);
    out << static_cast<int>(m) << "\n";
}


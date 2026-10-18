#include <storage.hpp>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <iomanip>
#include <unistd.h>
#include <fcntl.h>
#include <iostream>

namespace fs = std::filesystem;

// prevent keys like '/' or other special char
static std::string key_to_hex(const std::string &key) {
  std::ostringstream oss;
  for (unsigned char c : key) {
    oss << std::hex << std::setw(2) << std::setfill('0') << (int)c;
  }
  return oss.str();
}

// calculate index of bucket
static size_t get_bucket_idx(const std::string &key) {
  return std::hash<std::string>{}(key) % 64;
}

Storage::Storage(const std::string &data_dir) : data_dir(data_dir) {
    fs::create_directories(data_dir);
    recover();
}

bool Storage::put(const std::string &key, const std::string &value, VersionTag &tag) {
    size_t idx = get_bucket_idx(key);
    std::lock_guard<std::mutex> lk(bucket[idx].mtx);

    // last write win
    auto it = bucket[idx].map.find(key);
    if (it != bucket[idx].map.end()) {
        if (it->second.tag.isOlder(tag)) {
            return false;
        }
    }

    std::string hex_name = key_to_hex(key);
    std::string tmp_path = data_dir + "/" + hex_name + ".tmp";
    std::string dat_path = data_dir + "/" + hex_name + ".dat";

    // 0644: -rw-r--r-- (file permission)
    int fd = open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return false;

    // write as binary
    uint64_t ts = tag.timestamp;
    int32_t pid = tag.process_id;
    uint32_t klen = key.size();
    uint32_t vlen = value.size();

    write(fd, &ts, sizeof(ts));
    write(fd, &pid, sizeof(pid));
    write(fd, &klen, sizeof(klen));
    write(fd, key.data(), klen);
    write(fd, &vlen, sizeof(vlen));
    write(fd, value.data(), vlen);

    // atomic fsync
    fsync(fd);
    close(fd);

    rename(tmp_path.c_str(), dat_path.c_str());

    bucket[idx].map[key] = {value, tag};
    return true;
}

GetResult Storage::get(const std::string &key) {
    size_t idx = get_bucket_idx(key);
    std::lock_guard<std::mutex> lk(bucket[idx].mtx);

    auto it = bucket[idx].map.find(key);
    if (it == bucket[idx].map.end()) {
        return {GetStatus::NOT_FOUND, "", {0, 0}};
    }

    return {GetStatus::FOUND, it->second.value, it->second.tag};
}

bool Storage::remove(const std::string &key) {
    size_t idx = get_bucket_idx(key);
    std::lock_guard<std::mutex> lk(bucket[idx].mtx);

    auto it = bucket[idx].map.find(key);
    if (it == bucket[idx].map.end()) return false;

    bucket[idx].map.erase(it);
    std::string dat_path = data_dir + "/" + key_to_hex(key) + ".dat";
    unlink(dat_path.c_str());
    return true;
}

void Storage::clear_all() {
    for (size_t i = 0 ; i < NUM_STRIPES ; i++) {
        std::lock_guard<std::mutex> lk(bucket[i].mtx);
        bucket[i].map.clear();
    }

    if (fs::exists(data_dir)) {
        for (const auto &entry : fs::directory_iterator(data_dir)) {
            fs::remove(entry.path());
        }
    }
}

std::vector<std::string> Storage::get_all_keys() {
    std::vector<std::string> keys;

    for (size_t i = 0 ; i < NUM_STRIPES ; i++) {
        std::lock_guard<std::mutex> lk(bucket[i].mtx);
        for (const auto &[k, v] : bucket[i].map) {
            keys.push_back(k);
        }
    }

    return keys;
}

void Storage::recover() {

    if (!fs::exists(data_dir)) return;

    for (const auto &entry : fs::directory_iterator(data_dir)) {
        std::string path = entry.path().string();
        
        // delete tmp file while recover (not write in yet)
        if (entry.path().extension() == ".tmp") {
            fs::remove(entry.path());
            continue;
        }

        if (entry.path().extension() == ".dat") {
            int fd = open(path.c_str(), O_RDONLY);
            if (fd < 0) continue;
            uint64_t ts;
            int32_t pid;
            uint32_t klen, vlen;

            if (read(fd, &ts, sizeof(ts)) != sizeof(ts) ||
                read(fd, &pid, sizeof(pid)) != sizeof(pid) ||
                read(fd, &klen, sizeof(klen)) != sizeof(klen)) {
                
                close(fd);
                continue;
            }

            std::string key(klen, '\0');
            if (read(fd, &key[0], klen) != (ssize_t)klen ||
                read(fd, &vlen, sizeof(vlen)) != sizeof(vlen)) {
                close(fd);
                continue;
            }

            std::string val(vlen, '\0');
            if (read(fd, &val[0], vlen) != (ssize_t)vlen) {
                close(fd);
                continue;
            }
            close(fd);

            VersionTag tag{ts, pid};
            size_t idx = get_bucket_idx(key);
            bucket[idx].map[key] = {val, tag};
        }
    }
}
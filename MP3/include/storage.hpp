#pragma once
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>


struct VersionTag {
    uint64_t timestamp{0};
    int process_id{0};

    bool isOlder(const VersionTag &other) {
        if (timestamp != other.timestamp) return timestamp > other.timestamp;
        return process_id > other.process_id;
    }

    bool isSame(const VersionTag &other) {
        return timestamp == other.timestamp && process_id == other.process_id;
    }
};

enum class GetStatus {FOUND, NOT_FOUND};

struct GetResult {
    GetStatus status {GetStatus::NOT_FOUND};
    std::string value;
    VersionTag tag;
};

class Storage {
    /*
    ┌───────────┬────────────┬────────────┬──────────────┬────────────┬─────────┐
    │ ts (8B)   │ pid (4B)   │ klen (4B)  │ key          │ vlen (4B)  │ value   │
    └───────────┴────────────┴────────────┴──────────────┴────────────┴─────────┘
    */

public:
    explicit Storage(const std::string &data_dir);

    bool put(const std::string &key, const std::string &value, VersionTag &tag);

    GetResult get(const std::string &key);

    bool remove(const std::string &key);

    void clear_all();

    std::vector<std::string> get_all_keys();

    void recover();

private:
    struct  StorageEntry {
        std::string value;
        VersionTag tag;
    };
    
    static constexpr size_t NUM_STRIPES = 64;
    struct Bucket {
        mutable std::mutex mtx;
        std::unordered_map<std::string, StorageEntry> map;
    };

    std::string data_dir;
    Bucket bucket[NUM_STRIPES];
};
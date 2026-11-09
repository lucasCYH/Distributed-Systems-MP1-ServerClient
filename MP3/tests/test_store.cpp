// Tests for store.cpp (LocalStorage) and handler.cpp (Handler).
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <connection.hpp>
#include <handler.hpp>
#include <store.hpp>
#include "test_util.hpp"

namespace fs = std::filesystem;

namespace {

std::string value_of(LocalStorage &s, const std::string &k) {
    auto f = s.Find(k);
    return f ? f->second : "<missing>";
}

} // namespace

// ---------------- LocalStorage ----------------

TEST(store_write_then_find) {
    LocalStorage s(tu::tmp_dir("store_write_then_find"));
    CHECK(s.Write("hello", "world", Tag{1000, 1}));
    auto f = s.Find("hello");
    REQUIRE(f.has_value());
    CHECK_EQ(f->second, std::string("world"));
    CHECK_EQ(f->first, (Tag{1000, 1}));
}

TEST(store_find_missing_key) {
    LocalStorage s(tu::tmp_dir("store_find_missing_key"));
    CHECK(!s.Find("ghost").has_value());
}

TEST(store_newer_tag_overwrites) {
    LocalStorage s(tu::tmp_dir("store_newer_tag_overwrites"));
    s.Write("k", "v1", Tag{1, 1});
    CHECK(s.Write("k", "v2", Tag{2, 1}));
    CHECK_EQ(value_of(s, "k"), std::string("v2"));
}

TEST(store_older_or_equal_tag_is_ignored) {
    LocalStorage s(tu::tmp_dir("store_older_or_equal_tag_is_ignored"));
    s.Write("k", "new", Tag{5, 1});
    s.Write("k", "older", Tag{4, 9});
    CHECK_EQ(value_of(s, "k"), std::string("new"));
    s.Write("k", "same-tag", Tag{5, 1});
    CHECK_EQ(value_of(s, "k"), std::string("new"));
}

TEST(store_same_ts_higher_node_id_wins) {
    LocalStorage s(tu::tmp_dir("store_same_ts_higher_node_id_wins"));
    s.Write("k", "from-node-2", Tag{7, 2});
    s.Write("k", "from-node-1", Tag{7, 1});
    CHECK_EQ(value_of(s, "k"), std::string("from-node-2"));
    s.Write("k", "from-node-3", Tag{7, 3});
    CHECK_EQ(value_of(s, "k"), std::string("from-node-3"));
}

TEST(store_binary_and_empty_values) {
    LocalStorage s(tu::tmp_dir("store_binary_and_empty_values"));
    std::string bin("a\0b\nc\xff", 6);
    s.Write("bin", bin, Tag{1, 1});
    s.Write("empty", "", Tag{1, 1});
    CHECK_EQ(value_of(s, "bin"), bin);
    REQUIRE(s.Find("empty").has_value());
    CHECK_EQ(value_of(s, "empty"), std::string());
}

TEST(store_list_keys) {
    LocalStorage s(tu::tmp_dir("store_list_keys"));
    for (int i = 0; i < 20; ++i) s.Write("key" + std::to_string(i), "v", Tag{1, 1});
    s.Write("key3", "again", Tag{2, 1});
    std::vector<std::string> keys = s.ListKeys();
    std::sort(keys.begin(), keys.end());
    CHECK_EQ(keys.size(), size_t(20));
    CHECK(std::binary_search(keys.begin(), keys.end(), std::string("key0")));
    CHECK(std::binary_search(keys.begin(), keys.end(), std::string("key19")));
}

TEST(store_restore_after_restart) {
    std::string dir = tu::tmp_dir("store_restore_after_restart");
    {
        LocalStorage s(dir);
        s.Write("a", "a1", Tag{1, 1});
        s.Write("a", "a2", Tag{2, 1});
        s.Write("b", std::string(1 << 20, 'b'), Tag{1, 2});
    }
    LocalStorage s(dir);
    s.Restore();
    REQUIRE(s.Find("a").has_value());
    CHECK_EQ(value_of(s, "a"), std::string("a2"));
    CHECK_EQ(s.Find("a")->first, (Tag{2, 1}));
    CHECK_EQ(value_of(s, "b"), std::string(1 << 20, 'b'));
    CHECK_EQ(s.ListKeys().size(), size_t(2));
}

TEST(store_restore_keeps_highest_tag_not_last_written) {
    std::string dir = tu::tmp_dir("store_restore_keeps_highest_tag_not_last_written");
    {
        LocalStorage s(dir);
        s.Write("k", "newest", Tag{10, 1});
    }
    {
        // A fresh instance that hasn't restored yet appends an older version.
        LocalStorage s(dir);
        s.Write("k", "stale", Tag{3, 1});
    }
    LocalStorage s(dir);
    s.Restore();
    CHECK_EQ(value_of(s, "k"), std::string("newest"));
}

TEST(store_restore_drops_half_written_tail) {
    std::string dir = tu::tmp_dir("store_restore_drops_half_written_tail");
    std::string log = dir + "/kv.log";
    uintmax_t good_size = 0;
    {
        LocalStorage s(dir);
        s.Write("a", "1", Tag{1, 1});
        s.Write("b", "2", Tag{1, 1});
        good_size = fs::file_size(log);
    }
    {
        // Simulate a crash in the middle of appending a record:
        // a header that promises a 100-byte key, followed by only 5 bytes.
        std::ofstream out(log, std::ios::binary | std::ios::app);
        uint32_t klen = 100;
        out.write(reinterpret_cast<const char *>(&klen), 4);
        out.write("abcde", 5);
    }
    {
        LocalStorage s(dir);
        s.Restore();
        CHECK_EQ(value_of(s, "a"), std::string("1"));
        CHECK_EQ(value_of(s, "b"), std::string("2"));
        CHECK_EQ(fs::file_size(log), good_size);
        s.Write("c", "3", Tag{1, 1});
    }
    LocalStorage s(dir);
    s.Restore();
    CHECK_EQ(value_of(s, "c"), std::string("3"));
    CHECK_EQ(s.ListKeys().size(), size_t(3));
}

TEST(store_concurrent_writes) {
    std::string dir = tu::tmp_dir("store_concurrent_writes");
    {
        LocalStorage s(dir);
        std::vector<std::thread> threads;
        for (int t = 0; t < 8; ++t)
            threads.emplace_back([&s, t] {
                for (int i = 0; i < 50; ++i)
                    s.Write("t" + std::to_string(t) + "_" + std::to_string(i), "v", Tag{1, t});
            });
        for (auto &th : threads) th.join();
        CHECK_EQ(s.ListKeys().size(), size_t(400));
    }
    LocalStorage s(dir);
    s.Restore();
    CHECK_EQ(s.ListKeys().size(), size_t(400));
}

// ---------------- Handler ----------------

TEST(handler_read_missing_key) {
    LocalStorage s(tu::tmp_dir("handler_read_missing_key"));
    Handler h(&s, nullptr, 4);
    Response r = h.handleRequest(Request{11, 2, Op::READ, Mode::STRONG, "nope", Tag{}, ""});
    CHECK_EQ(r.id, 11);
    CHECK_EQ(r.from, 4);
    CHECK_EQ(r.status, Status::NOT_FOUND);
    CHECK_EQ(r.tag, (Tag{0, 0}));
}

TEST(handler_write_then_read) {
    LocalStorage s(tu::tmp_dir("handler_write_then_read"));
    Handler h(&s, nullptr, 4);
    Response w = h.handleRequest(Request{1, 2, Op::WRITE, Mode::STRONG, "k", Tag{9, 2}, "v"});
    CHECK_EQ(w.status, Status::OK);
    CHECK_EQ(w.tag, (Tag{9, 2}));

    Response r = h.handleRequest(Request{2, 2, Op::READ, Mode::STRONG, "k", Tag{}, ""});
    CHECK_EQ(r.status, Status::OK);
    CHECK_EQ(r.value, std::string("v"));
    CHECK_EQ(r.tag, (Tag{9, 2}));
}

TEST(handler_stale_write_keeps_newer_value) {
    LocalStorage s(tu::tmp_dir("handler_stale_write_keeps_newer_value"));
    Handler h(&s, nullptr, 4);
    h.handleRequest(Request{1, 2, Op::WRITE, Mode::STRONG, "k", Tag{9, 2}, "new"});
    h.handleRequest(Request{2, 3, Op::WRITE, Mode::STRONG, "k", Tag{8, 3}, "old"});
    Response r = h.handleRequest(Request{3, 2, Op::READ, Mode::STRONG, "k", Tag{}, ""});
    CHECK_EQ(r.value, std::string("new"));
    CHECK_EQ(r.tag, (Tag{9, 2}));
}

TEST(handler_answers_every_op_without_crashing) {
    LocalStorage s(tu::tmp_dir("handler_answers_every_op_without_crashing"));
    Handler h(&s, nullptr, 4);
    for (Op op : {Op::READ, Op::WRITE, Op::GET_LOCAL, Op::SET_MODE, Op::LISTSTORE}) {
        Response r = h.handleRequest(Request{55, 1, op, Mode::STRONG, "k", Tag{1, 1}, "v"});
        CHECK_EQ(r.id, 55);
        CHECK_EQ(r.from, 4);
    }
}

int main(int argc, char **argv) {
    tu::require_repo_root();
    return tu::run_all("test_store", argc, argv);
}

#pragma once

#include <cstddef>
#include <fstream>
#include <iterator>
#include <optional>
#include <random>
#include <string>
#include <connection.hpp>   // Tag, Status, Mode

inline std::optional<std::string> readFile(const std::string& p) {
    std::ifstream in(p, std::ios::binary);
    if (!in) return std::nullopt;
    return std::string(std::istreambuf_iterator<char>(in), {});
}

inline bool writeFile(const std::string& p, const std::string& d) {
    std::ofstream out(p, std::ios::binary);
    return out && out.write(d.data(), d.size());
}

inline std::string tagStr(const Tag& t) {
    return "<" + std::to_string(t.ts) + ", " + std::to_string(t.node_id) + ">";
}

inline const char* statusStr(Status s) {
    switch (s) {
        case Status::OK:        return "OK";
        case Status::NOT_FOUND: return "NOT_FOUND";
        case Status::TIMEOUT:   return "TIMEOUT";
        default:                return "ERROR";
    }
}

inline std::optional<Mode> parseMode(const std::string& s) {
    if (s == "strong")        return Mode::STRONG;
    if (s == "eventual-noRR") return Mode::EVENTUAL_NORR;
    if (s == "eventual-RR")   return Mode::EVENTUAL_RR;
    return std::nullopt;
}

inline std::string randomBytes(std::size_t n) {
    static thread_local std::mt19937 rng{std::random_device{}()};
    std::string s(n, '\0');
    for (auto& c : s) c = static_cast<char>(rng() & 0xFF);
    return s;
}

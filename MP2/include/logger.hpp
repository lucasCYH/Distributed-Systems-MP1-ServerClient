#pragma once
#include <fstream>
#include <mutex>
#include <string>
#include <chrono>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <sys/stat.h>

enum class Level { DEBUG, INFO, WARN, ERROR };

class Logger {
public:
    explicit Logger(const std::string& path) {
        make_parent_dirs(path);
        out_.open(path, std::ios::trunc);
        if (!out_.is_open()) throw std::runtime_error("cannot open log file: " + path);
    }

    void log(Level lv, const std::string& msg) {
        std::string msg_r = msg;
        std::replace(msg_r.begin(), msg_r.end(), '\n', '|');
        std::lock_guard<std::mutex> lock(mu_);
        out_ << now() << " [" << name(lv) << "] " << msg << '\n';
        out_.flush();
    }
    void info (const std::string& m) { log(Level::INFO,  m); }
    void warn (const std::string& m) { log(Level::WARN,  m); }
    void error(const std::string& m) { log(Level::ERROR, m); }

private:
    std::ofstream out_;
    std::mutex mu_;

    static void make_parent_dirs(const std::string& path) {
        for (std::size_t i = path.find('/'); i != std::string::npos; i = path.find('/', i + 1)) {
            if (i == 0) continue;  // leading '/' of an absolute path
            ::mkdir(path.substr(0, i).c_str(), 0755);  // EEXIST is fine; open() reports real failures
        }
    }

    static const char* name(Level l) {
        static const char* n[] = {"DEBUG","INFO","WARN","ERROR"};
        return n[static_cast<int>(l)];
    }
    static std::string now() {
        auto t = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        std::ostringstream s;
        s << std::put_time(std::localtime(&t), "%F %T");
        return s.str();
    }
};
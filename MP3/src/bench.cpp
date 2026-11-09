#include <bench.hpp>
#include <kvstore.hpp>
#include <utils.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

constexpr int HOT_KEYS = 10;
constexpr double HOT_SHARE = 0.99;
constexpr double GET_SHARE = 0.5;
constexpr size_t VALUE_SIZE = 1024;

std::string benchKey(int i) { return "bench_" + std::to_string(i); }

double msSince(Clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

struct Stats {
    long gets = 0, puts = 0, fails = 0, not_found = 0;
    double get_ms = 0, put_ms = 0, sq_ms = 0;   // sums, for the means and SD
    std::vector<double> lat_ms;                 // every successful op, for percentiles

    void add(const Stats& o) {
        gets += o.gets; puts += o.puts; fails += o.fails; not_found += o.not_found;
        get_ms += o.get_ms; put_ms += o.put_ms; sq_ms += o.sq_ms;
        lat_ms.insert(lat_ms.end(), o.lat_ms.begin(), o.lat_ms.end());
    }
};

void preload(MembershipList* ml, int nkeys, int part, int nparts, int threads, const std::string& id) {
    KVStore kv(ml);
    int n = static_cast<int>(ml->get_replicas(benchKey(0)).size());
    kv.SetMode(Mode::EVENTUAL_NORR, /*initialize=*/true, 1, n);   // wait for every replica

    auto t0 = Clock::now();
    std::atomic<long> next{0}, done{0}, fails{0};
    std::vector<std::thread> ts;
    for (int t = 0; t < threads; ++t)
        ts.emplace_back([&] {
            for (long j; (j = next++) * nparts + part < nkeys;) {
                int i = static_cast<int>(j * nparts + part);
                if (kv.Put(benchKey(i), randomBytes(VALUE_SIZE)).status != Status::OK) ++fails;
                ++done;
            }
        });
    for (auto& t : ts) t.join();

    std::cout << std::fixed << std::setprecision(1) << "[bench] preload id=" << id
              << " keys=" << done << " fails=" << fails << " secs=" << msSince(t0) / 1000 << std::endl;
}

void run(MembershipList* ml, const std::string& mode_name, Mode mode, int secs, int nkeys,
         int clients, const std::string& id) {
    KVStore kv(ml);
    kv.SetMode(mode, /*initialize=*/true, 1, 1);   // R = W = 1, for this bench only

    std::vector<Stats> per_client(clients);
    auto start = Clock::now();
    auto end = start + std::chrono::seconds(secs);
    std::vector<std::thread> ts;
    for (int c = 0; c < clients; ++c)
        ts.emplace_back([&, c] {
            Stats& s = per_client[c];
            std::mt19937 rng{std::random_device{}()};
            std::uniform_int_distribution<int> hot(0, HOT_KEYS - 1), rest(HOT_KEYS, nkeys - 1);
            std::bernoulli_distribution pick_hot(HOT_SHARE), pick_get(GET_SHARE);
            while (Clock::now() < end) {
                std::string key = benchKey(pick_hot(rng) ? hot(rng) : rest(rng));
                bool is_get = pick_get(rng);
                std::string value = is_get ? "" : randomBytes(VALUE_SIZE);   // made before the clock starts

                auto t0 = Clock::now();
                Status st = is_get ? kv.Get(key).status : kv.Put(key, value).status;
                double ms = msSince(t0);

                if (st == Status::NOT_FOUND) ++s.not_found;   // only if the preload missed a key
                if (st != Status::OK && st != Status::NOT_FOUND) { ++s.fails; continue; }
                (is_get ? s.gets : s.puts) += 1;
                (is_get ? s.get_ms : s.put_ms) += ms;
                s.sq_ms += ms * ms;
                s.lat_ms.push_back(ms);
            }
        });
    for (auto& t : ts) t.join();
    double elapsed = msSince(start) / 1000;

    Stats all;
    for (const Stats& s : per_client) all.add(s);
    std::sort(all.lat_ms.begin(), all.lat_ms.end());
    long ops = all.gets + all.puts;
    auto pct = [&](double p) {
        return all.lat_ms.empty() ? 0.0 : all.lat_ms[std::min(all.lat_ms.size() - 1, size_t(p * all.lat_ms.size()))];
    };
    double mean = ops ? (all.get_ms + all.put_ms) / ops : 0;
    double sd = ops ? std::sqrt(std::max(0.0, all.sq_ms / ops - mean * mean)) : 0;

    std::cout << std::fixed << std::setprecision(3) << "[bench] result id=" << id << " mode=" << mode_name
              << " clients=" << clients << " secs=" << elapsed << " ops=" << ops
              << " gets=" << all.gets << " puts=" << all.puts
              << " fails=" << all.fails << " notfound=" << all.not_found
              << " tput=" << ops / elapsed << " mean_ms=" << mean << " sd_ms=" << sd
              << " get_ms=" << (all.gets ? all.get_ms / all.gets : 0)
              << " put_ms=" << (all.puts ? all.put_ms / all.puts : 0)
              << " p50_ms=" << pct(0.50) << " p99_ms=" << pct(0.99) << std::endl;
}

} // namespace

void benchCommand(std::istream& args, MembershipList* ml, int self_id, int nvms) {
    std::string sub;
    args >> sub;
    if (sub == "preload") {
        int nkeys = 0, threads = 8;
        std::string id = "-";
        args >> nkeys >> threads >> id;
        if (nkeys <= 0 || threads <= 0) { std::cout << "Usage: bench preload <nkeys> [threads] [id]\n"; return; }
        preload(ml, nkeys, self_id - 1, nvms, threads, id + " vm=" + std::to_string(self_id));
    } else if (sub == "run") {
        std::string m, id = "-";
        int secs = 0, nkeys = 0, clients = 1;
        args >> m >> secs >> nkeys >> clients >> id;
        std::optional<Mode> mode = m == "RR"   ? std::optional<Mode>(Mode::EVENTUAL_RR)
                                 : m == "noRR" ? std::optional<Mode>(Mode::EVENTUAL_NORR)
                                               : std::nullopt;
        if (!mode || secs <= 0 || nkeys <= HOT_KEYS || clients <= 0) {
            std::cout << "Usage: bench run <noRR|RR> <secs> <nkeys > 10> [clients] [id]\n";
            return;
        }
        run(ml, m, *mode, secs, nkeys, clients, id + " vm=" + std::to_string(self_id));
    } else {
        std::cout << "Usage: bench {preload|run} ...\n";
    }
}

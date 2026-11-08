#include <kvstore.hpp>
#include <machine.hpp>
#include <handler.hpp>
#include <orchestrator.hpp>
#include <algorithm>
#include <cctype>
#include <fstream>
#include <iterator>
#include <mutex>
#include <optional>
#include <random>
#include <thread>
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {

const std::string MACHINES_PATH = "MP3/config/machines-remote.txt";

std::optional<std::string> readFile(const std::string& p) {
    std::ifstream in(p, std::ios::binary);
    if (!in) return std::nullopt;
    return std::string(std::istreambuf_iterator<char>(in), {});
}

bool writeFile(const std::string& p, const std::string& d) {
    std::ofstream out(p, std::ios::binary);
    return out && out.write(d.data(), d.size());
}

std::string tagStr(const Tag& t) {
    return "<" + std::to_string(t.ts) + ", " + std::to_string(t.node_id) + ">";
}

const char* statusStr(Status s) {
    switch (s) {
        case Status::OK:        return "OK";
        case Status::NOT_FOUND: return "NOT_FOUND";
        case Status::TIMEOUT:   return "TIMEOUT";
        default:                return "ERROR";
    }
}

std::optional<Mode> parseMode(const std::string& s) {
    if (s == "strong")        return Mode::STRONG;
    if (s == "eventual-noRR") return Mode::EVENTUAL_NORR;
    if (s == "eventual-RR")   return Mode::EVENTUAL_RR;
    return std::nullopt;
}

std::string randomBytes(size_t n) {
    static thread_local std::mt19937 rng{std::random_device{}()};
    std::string s(n, '\0');
    for (auto& c : s) c = static_cast<char>(rng() & 0xFF);
    return s;
}

} // namespace


Orchestrator::Orchestrator(int machine_id): _self_id(machine_id)
{
    _cfg = read_machine_config(machine_id, MACHINES_PATH);
    gossip = new GossipEngine(_cfg.ip, stoi(_cfg.port), machine_id);
    local_storage = new LocalStorage(LOCAL_FILE_PATH);
    kv_store = new KVStore(&gossip->member_list, local_storage);
    handler = new Handler(local_storage, kv_store, _self_id);
    local_storage->Restore();
    if (auto saved = local_storage->LoadMode())
        kv_store->SetMode(*saved, /*initialize=*/true);
}

// Ask the other VMs in the config. SetMode clears our data if it crosses strong <-> eventual.
void Orchestrator::syncMode()
{
    Request req = {0, _self_id, Op::GET_MODE, kv_store->mode, "", Tag{}, ""};
    for (const machine_config& c : read_all_machine_config(MACHINES_PATH)) {
        if (c.id == _self_id) continue;
        Node n;
        n.ip = c.ip;
        n.port = c.port;
        auto res = rpc::Call(kvNode(n), req, TIMEOUT);
        if (!res || res->status != Status::OK || res->value.size() != 1) continue;
        kv_store->SetMode(static_cast<Mode>(res->value[0]));
        std::cout << "[mode] synced from VM" << c.id << "\n";
        return;
    }
}

void Orchestrator::serve()
{
    gossip->start();
    syncMode();   // before serving, so no one reads data we may be about to clear
    std::thread([=] {
        rpc::Serve(std::stoi(_cfg.port) + KV_PORT_OFFSET, [this](const Request& r) {
            return handler->handleRequest(r);
        });
    }).detach();
}

std::optional<Node> Orchestrator::findNode(const std::string& addr)
{
    std::string host = addr.substr(0, addr.find(':'));
    if (host.empty()) return std::nullopt;

    bool by_id = host.size() <= 3 && std::all_of(host.begin(), host.end(),
                     [](unsigned char c) { return std::isdigit(c); });
    int id = by_id ? std::stoi(host) : -1;

    std::string ip = host;
    if (!by_id) {   // resolve a hostname; an IP string passes through unchanged
        addrinfo hints{}, *res = nullptr;
        hints.ai_family = AF_INET;
        if (getaddrinfo(host.c_str(), nullptr, &hints, &res) != 0 || !res)
            return std::nullopt;
        char buf[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in*>(res->ai_addr)->sin_addr,
                  buf, sizeof buf);
        freeaddrinfo(res);
        ip = buf;
    }

    for (const Node& n : gossip->member_list.copy_memlist()) {
        if (n.state == MachineState::Dead || n.state == MachineState::Left) continue;
        if (by_id ? n.node_id == id : n.ip == ip) {
            return kvNode(n);   // member entries carry the gossip port
        }
    }
    return std::nullopt;
}

void Orchestrator::cli() {
    const bool interactive = isatty(STDIN_FILENO);   // no prompt when fed from a file/pipe
    std::string line;
    for (;;) {
        if (interactive) std::cout << "> " << std::flush;
        if (!std::getline(std::cin, line)) break;
        std::stringstream ss(line);
        std::string cmd;
        if (!(ss >> cmd)) continue;

        if (cmd == "put") {
            std::string key, file;
            if (!(ss >> key >> file)) { std::cout << "Usage: put <key> <localfile>\n"; continue; }
            auto data = readFile(file);
            if (!data) { std::cout << "Cannot read " << file << "\n"; continue; }

            PutResult r = kv_store->Put(key, *data);
            std::cout << "[put] status=" << statusStr(r.status)
                      << " keyID=" << MembershipList::hash(key)
                      << " tag=" << tagStr(r.tag) << "\n  acked by:";
            for (const Node& n : r.acked)
                std::cout << " " << n.ip << "(" << n.ring_id << ")";
            std::cout << "\n[put] done\n";

        } else if (cmd == "get") {
            std::string key, file;
            if (!(ss >> key >> file)) { std::cout << "Usage: get <key> <localfile>\n"; continue; }

            GetResult r = kv_store->Get(key);
            if (r.status == Status::OK && !writeFile(file, r.value)) {
                std::cout << "Cannot write " << file << "\n"; continue;
            }
            std::cout << "[get] status=" << statusStr(r.status);
            if (r.status == Status::OK) std::cout << " version=" << tagStr(r.tag) << " bytes=" << r.value.size();
            std::cout << "\n[get] done\n";

        } else if (cmd == "ls") {
            std::string key;
            if (!(ss >> key)) { std::cout << "Usage: ls <key>\n"; continue; }
            
            std::cout << "keyID=" << MembershipList::hash(key) << "\n";
            for (const Node& n : gossip->member_list.get_replicas(key))
                std::cout << "  " << n.ip << ":" << n.port << " ringID=" << n.ring_id << "\n";
            std::cout << "[ls] done\n";

        } else if (cmd == "liststore") {
            std::cout << "self ringID=" << gossip->member_list.get_self().ring_id << "\n";
            for (const std::string& k : local_storage->ListKeys())
                std::cout << "  " << k << " keyID=" << MembershipList::hash(k) << "\n";
            std::cout << "[liststore] done\n";

        } else if (cmd == "getfromreplica") {
            std::string addr, key, file;
            if (!(ss >> addr >> key >> file)) {
                std::cout << "Usage: getfromreplica <VMaddress> <key> <localfile>\n"; continue;
            }
            auto node = findNode(addr);
            if (!node) { std::cout << "Unknown VM " << addr << "\n"; continue; }

            Request req = {0, _self_id, Op::GET_LOCAL, kv_store->mode, key, Tag{}, ""};
            auto res = rpc::Call(*node, req, TIMEOUT);
            Status st = res ? res->status : Status::TIMEOUT;
            if (st == Status::OK && !writeFile(file, res->value)) {
                std::cout << "Cannot write " << file << "\n"; continue;
            }
            std::cout << "[getfromreplica] status=" << statusStr(st);
            if (st == Status::OK) std::cout << " version=" << tagStr(res->tag);
            std::cout << "\n[getfromreplica] done\n";

        } else if (cmd == "list_mem_ids") {
            gossip->list_mem_ids();
            std::cout << "[list_mem_ids] done\n";

        } else if (cmd == "multiput") {
            std::string key, addr;
            std::vector<std::string> vms;
            ss >> key;
            while (ss >> addr) vms.push_back(addr);
            if (vms.empty()) { std::cout << "Usage: multiput <key> <VM1> ... <VMn>\n"; continue; }

            std::vector<std::thread> ts;
            std::mutex out_mu;
            for (const std::string& a : vms) {
                ts.emplace_back([&, a] {
                    auto node = findNode(a);
                    std::optional<Response> res;
                    if (node) {
                        Request req = {0, _self_id, Op::MULTIPUT, kv_store->mode, key, Tag{}, randomBytes(1024)};
                        res = rpc::Call(*node, req, std::chrono::milliseconds(5000));
                    }
                    std::lock_guard<std::mutex> g(out_mu);
                    std::cout << "  " << a << ": " << (!node ? "unknown VM" : res ? statusStr(res->status) : "TIMEOUT");
                    if (res) std::cout << " tag=" << tagStr(res->tag);
                    std::cout << "\n";
                });
            }
            for (auto& t : ts) t.join();
            std::cout << "[multiput] done\n";

        } else if (cmd == "consistency_mode") {
            std::string m;
            auto mode = (ss >> m) ? parseMode(m) : std::nullopt;
            if (!mode) { std::cout << "Usage: consistency_mode {strong, eventual-noRR, eventual-RR}\n"; continue; }
            
            Request req = {0, _self_id, Op::SET_MODE, kv_store->mode, "", Tag{}, ""};
            req.mode = *mode;
            int ok = 0, total = 0;
            for (const Node& n : gossip->member_list.copy_memlist()) {   // 包含自己
                ++total;
                auto res = rpc::Call(kvNode(n), req, TIMEOUT);
                if (res && res->status == Status::OK) ++ok;
                else std::cout << "  WARNING: " << n.ip << " did not switch\n";
            }
            std::cout << "[consistency_mode] " << ok << "/" << total << " switched to " << m << "\n";

        } else if (cmd == "list_mem") {
            gossip->list_mem();
        } else if (cmd == "leave") {
            gossip->leave();
        } else if (cmd == "exit" || cmd == "quit") {
            break;
        } else {
            std::cout << "Unknown command: " << cmd << "\n";
        }
    }
}
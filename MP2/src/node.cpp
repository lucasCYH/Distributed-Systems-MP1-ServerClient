#include <string>
#include <vector>
#include <iostream>
#include <unordered_map>
#include <sstream>
#include <node.hpp>
#include <cstdint>
#include <algorithm>
#include <numeric>
#include <ctime>
#include <random>
#include <mutex>

using namespace std;

MembershipList::MembershipList(string ip, string port) {
    this->initiate(ip, port);
}

void MembershipList::initiate(string ip, string port) {
    std::lock_guard<std::mutex> lk(mu_);
    this_node.ip = ip;
    this_node.port = port;
    this_node.timestamp = static_cast<long>(std::time(nullptr));
    this_node.state = MachineState::Alive;
    nodes.push_back(this_node);
}

void MembershipList::list_mem() {
    std::lock_guard<std::mutex> lk(mu_);
    for (Node& node: nodes) {
        std::cout << node.ip << " " << node.port << " " << node.timestamp << std::endl;
    }
}
void MembershipList::list_self() {
    std::lock_guard<std::mutex> lk(mu_);
    std::cout << this_node.ip << " " << this_node.port << " " << this_node.timestamp << std::endl;
}

Node MembershipList::get_self() {
    std::lock_guard<std::mutex> lk(mu_);
    return this_node;
}

void join() {
    // send to node
}

vector<Node> MembershipList::get_random_k_members(int k) {
    std::lock_guard<std::mutex> lk(mu_);
    int n = static_cast<int>(nodes.size());
    if (n <= 0 || k <= 0)
        return {};
    k = min(k, n);          // 原本是 max()：n>k 時會對全體廣播，n==0 時 nodes[0] 越界
    std::vector<int> idx(n);
    std::iota(idx.begin(), idx.end(), 0);
    static std::mt19937 rng(std::random_device{}());
    std::shuffle(idx.begin(), idx.end(), rng);
    idx.resize(k);
    
    vector<Node> out;
    for (int i: idx) {
        out.push_back(nodes[i]);
    }
    return out;
}

    

void MembershipList::update(const vector<Node> &arrive) {
    std::lock_guard<std::mutex> lk(mu_);
    for (const Node& arr_node: arrive) {
        bool found = false;
        for (Node& curr_node: nodes) {
            if (arr_node.ip == curr_node.ip && arr_node.port == curr_node.port) {
                found = true;
                if (arr_node.timestamp > curr_node.timestamp) {
                    curr_node.timestamp = arr_node.timestamp;
                    curr_node.last_update = chrono::steady_clock::now();
                }
                break;
            }
        }
        if (!found) {
            Node fresh = arr_node;
            fresh.last_update = chrono::steady_clock::now();
            nodes.push_back(fresh);
        }
    }

    for (const Node& arr_node: arrive) {
        for (Node& curr_node: nodes) {
            bool same_node = (arr_node.ip == curr_node.ip && arr_node.port == curr_node.port);
            if (same_node && arr_node.timestamp > curr_node.timestamp) {
                curr_node.timestamp = arr_node.timestamp;
                curr_node.state = arr_node.state;
                curr_node.last_update = chrono::steady_clock::now();
            }
        }
    }
}

void MembershipList::increment_self_heartbeat() {
    std::lock_guard<std::mutex> lk(mu_);
    this_node.timestamp = static_cast<long>(std::time(nullptr));
    for (Node& node: nodes) {
        if (node.ip == this_node.ip && node.port == this_node.port) {
            node.timestamp = this_node.timestamp;
            node.last_update = chrono::steady_clock::now();
            break;
        }
    }
}

void MembershipList::check_timeouts(std::chrono::milliseconds live_timeout, std::chrono::milliseconds sus_timeout) {
    std::lock_guard<std::mutex> lk(mu_);
    for (Node& node: nodes) {
        std::chrono::milliseconds dur = chrono::duration_cast<std::chrono::milliseconds>(chrono::steady_clock::now() - node.last_update);
        if (dur > live_timeout && node.state == MachineState::Alive)
            node.state = MachineState::Suspicious;
        else if (dur > sus_timeout && node.state == MachineState::Suspicious)
            node.state = MachineState::Dead;
    }
}

void MembershipList::display_suspects() {
    std::lock_guard<std::mutex> lk(mu_);
    for (Node& node: nodes) {
        if (node.state == MachineState::Suspicious) {
            std::cout << this_node.ip << " " << this_node.port << " " << this_node.timestamp << std::endl;
        }
    }
}

MachineState MembershipList::deserialize(string& s) {
    switch (s[0])
    {
    case '0':
        return MachineState::Dead;
    case '1':
        return MachineState::Alive;
    case '2':
        return MachineState::Suspicious;
    default:
        break;
    }
    return MachineState::Unknown;
}

void MembershipList::join() {
    std::lock_guard<std::mutex> lk(mu_);
    for (Node& node: nodes) {
        if (node.ip == this_node.ip && node.port == this_node.port)
            return;
    }
    nodes.push_back(this_node);
}

void MembershipList::leave() {
    std::lock_guard<std::mutex> lk(mu_);
    // erase() 會讓 it 失效，原本的 ++it 是 UB。erase 回傳下一個有效的 iterator。
    for (auto it = nodes.begin(); it != nodes.end();) {
        if (it->ip == this_node.ip && it->port == this_node.port)
            it = nodes.erase(it);
        else
            ++it;
    }
}

string Node::encode() {
    return this->ip + " " + this->port + " " + to_string(this->timestamp) + " " + to_string(this->state);
}

bool MembershipList::parse_entry(const string& ip, const string& port,
                                const string& timestamp, const string& state,
                                Node& out) {
    long ts = 0;
    if (!wire::valid_ipv4(ip) || !wire::parse_port(port) ||
        !wire::parse_timestamp(timestamp, ts) || !wire::valid_state(state))
        return false;
    string state_copy = state;
    out = Node {ip, port, ts, deserialize(state_copy), chrono::steady_clock::now()};
    return true;
}

Node Node::decode(string node_str) {
    stringstream ss(node_str);
    string ip, port, timestamp, state;
    Node out;
    if (ss >> ip >> port >> timestamp >> state &&
        MembershipList::parse_entry(ip, port, timestamp, state, out))
        return out;
    return {};
}

string MembershipList::encode() {
    std::lock_guard<std::mutex> lk(mu_);
    string mess;
    for (Node& node: nodes) {
        mess += node.encode();
        mess += " ";
    }
    return mess;
}



vector<Node> MembershipList::decode(string& s) {
    // 訊息前面可能帶 header（"MODE:m:v\n"、"TYPE:JOIN\n"），後面才是 4 個 token
    // 一組的 node entry。以前這裡從第一個 token 就固定 4 個一數，header 會被當成
    // ip，整串 entry 因此錯位一格，把假 node 灌進 membership list。
    // 現在改成：一組 token 驗證不過就只前進一格重新對齊。
    vector<string> tokens;
    stringstream ss(s);
    string tok;
    while (ss >> tok)
        tokens.push_back(tok);

    vector<Node> out;
    for (size_t i = 0; i + 4 <= tokens.size();) {
        Node node;
        if (parse_entry(tokens[i], tokens[i + 1], tokens[i + 2], tokens[i + 3], node)) {
            out.push_back(node);
            i += 4;
        } else {
            ++i;
        }
    }
    return out;
}



#include <kv_server.hpp>
#include <kv_protocol.hpp>
#include <sys/socket.h>    
#include <netinet/in.h>    
#include <arpa/inet.h>      
#include <unistd.h>         
#include <chrono>         
#include <iomanip>       
#include <iostream>   
#include <sstream>        
#include <cstring>

KVServer::KVServer(int port, Storage &storage, Logger *logger)
    : port(port), storage(storage), logger(logger) {}

KVServer::~KVServer() {
    stop();
}

void KVServer::listen_loop() {
    while (is_running) {
        int client_fd = accept(server_fd, nullptr, nullptr);
        if (client_fd < 0) {
            if (!is_running) break;
            continue;
        }
        
        std::thread([this, client_fd]() {
            handle_client(client_fd);
        }).detach();
    }
}

std::string KVServer::get_timestamp_str() {
    auto now = std::chrono::system_clock::now();
    auto t = std::chrono::system_clock::to_time_t(now);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  now.time_since_epoch()) % 1000;

    std::ostringstream ss;
    ss << std::put_time(std::localtime(&t), "%T") << "."
       << std::setfill('0') << std::setw(3) << ms.count();
    
    return ss.str();
}

void KVServer::handle_client(int client_fd) {
    KVMessage req;
    while(is_running && recv_message(client_fd, req)) {
        KVMessage response;
        std::string ts = get_timestamp_str();

        
        if (req.type == MessageType::PUT_REQ) {
            // put key into local storage
            std::cout << ts << ": received put " << req.key << std :: endl;
            if (logger) logger->info("received put " + req.key);

            bool isSusccess = storage.put(req.key, req.value, req.tag);

            std::cout << get_timestamp_str() << ": responded put " << req.key << std::endl;
            if (logger) logger->info("responded put " + req.key + (isSusccess ? " status=OK" : " status=ERROR"));

            response.type = MessageType::PUT_RESPONSE;
            response.status = isSusccess ? ResponseStatus::OK : ResponseStatus::ERROR;
            response.key = req.key;
            if (!send_message(client_fd, response)) break;
        }
        else if (req.type == MessageType::GET_REQ) {
            // get value from local storage
            std::cout << ts << ": received get " << req.key << std::endl;
            if (logger) logger->info("received get " + req.key);

            GetResult res = storage.get(req.key);

            std::cout << get_timestamp_str() << ": responded get " << req.key << std::endl;
            if (logger) logger->info("responded get " + req.key + (res.status == GetStatus::FOUND ? " status=OK" : " status=NOT_FOUND"));

            response.type = MessageType::GET_RESPONSE;
            response.key = req.key;
            if (res.status == GetStatus::FOUND) {
                response.status = ResponseStatus::OK;
                response.value = res.value;
                response.tag = res.tag;
            }
            else {
                response.status = ResponseStatus::NOT_FOUND;
            }

            if (! send_message(client_fd, response)) break;
        }
        else if (req.type == MessageType::GET_TAG_REQ) {
            // get tag from storage (timestamp)
            if (logger) logger->info("received get_tag " + req.key);
            GetResult res = storage.get(req.key);
            response.type = MessageType::GET_TAG_RESPONSE;
            response.key = req.key;
            response.status = (res.status == GetStatus::FOUND) ? ResponseStatus::OK : ResponseStatus::NOT_FOUND;
            response.tag = res.tag;
            if (logger) logger->info("responded get_tag " + req.key);
            if (! send_message(client_fd, response)) break;
        }
        else if (req.type == MessageType::CLEAR_REQ) {
            if (logger) logger->info("received clear_all");
            storage.clear_all();
            response.type = MessageType::CLEAR_RESPONSE;
            response.status = ResponseStatus::OK;
            if (logger) logger->info("responded clear_all status=OK");
            if (! send_message(client_fd, response)) break;
        }
        else if (req.type == MessageType::SET_MODE_REQ) {
            if (logger) logger->info("received set_mode " + req.key + " " + req.value);
            bool need_clear = (req.value == "clear");
            if (need_clear) {
                storage.clear_all();
            }
            if (on_set_mode) {
                on_set_mode(req.key, need_clear);
            }

            response.type = MessageType::SET_MODE_RESPONSE;
            response.status = ResponseStatus::OK;
            if (logger) logger->info("responded set_mode " + req.key + " status=OK");
            if (!send_message(client_fd, response)) break;
        }
        else if (req.type == MessageType::MULTIPUT_TRIGGER_REQ) {
            if (logger) logger->info("received multiput_trigger for key " + req.key);

            bool ok = false;
            if (on_multiput) {
                ok = on_multiput(req.key, req.value);
            }

            response.type = MessageType::MULTIPUT_TRIGGER_RESPONSE;
            response.status = ok ? ResponseStatus::OK : ResponseStatus::ERROR;
            response.key = req.key;
            if (logger) logger->info("responded multiput_trigger for key " + req.key + (ok ? "status=OK" : "status=ERROR"));
            if (!send_message(client_fd, response)) break;
        }
    }

    close(client_fd);
}

void KVServer::start() {
    is_running = true;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create KVServer socket" << std::endl;
        return;
    }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        std::cerr << "Failed to bind KVServer on port " << port << std::endl;
        close(server_fd);
        server_fd = -1;
        return;
    }

    if (listen(server_fd, 128) < 0) {
        std::cerr << "Failed to listen to KVServer socket" << std::endl;
        close(server_fd);
        server_fd = -1;
        return;
    }

    listen_thread = std::thread(&KVServer::listen_loop, this);
}

void KVServer::stop() {
    if (is_running.exchange(false)) {
        if (server_fd >= 0) {
            shutdown(server_fd, SHUT_RDWR);
            close(server_fd);
            server_fd = -1;
        }
        if (listen_thread.joinable()) {
            listen_thread.join();
        }
    }
}
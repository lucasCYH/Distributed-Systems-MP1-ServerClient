#pragma once
#include <kvstore.hpp>
#include <connection.hpp>
#include <store.hpp>
#include <logger.hpp>

class Handler
{
public:
    constexpr Handler(LocalStorage *local, KVStore *kv, Logger *log, int id) : storage(local), kv_store(kv), logger(log), self_id(id) {}
    Response handleRequest(const Request &req);
    LocalStorage *storage;
    KVStore *kv_store;
    Logger *logger;
    int self_id;
};
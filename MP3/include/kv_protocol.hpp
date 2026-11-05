/*
┌───────────┬─────────────┬───────────┬───────────┬─────────────┬───────────┬─────────────┬───────────┐
│ type (1B) │ status (1B) │ ts (8B)   │ pid (4B)  │ key_len(4B) │ key       │ val_len(4B) │    val    │
└───────────┴─────────────┴───────────┴───────────┴─────────────┴───────────┴─────────────┴───────────┘
*/


#pragma once
#include <cstdint>
#include <string>
#include <storage.hpp>

enum class MessageType : uint8_t {
    PUT_REQ = 1,
    PUT_RESPONSE = 2,
    GET_REQ = 3,
    GET_RESPONSE = 4,
    GET_TAG_REQ = 5,   
    GET_TAG_RESPONSE = 6,
    CLEAR_REQ = 7,    
    CLEAR_RESPONSE = 8,
    SET_MODE_REQ = 9,
    SET_MODE_RESPONSE = 10,
    MULTIPUT_TRIGGER_REQ = 11,
    MULTIPUT_TRIGGER_RESPONSE = 12
};

enum class ResponseStatus : uint8_t {
    OK = 0,
    NOT_FOUND = 1,
    ERROR = 2
};

struct KVMessage {
    MessageType type{MessageType::GET_REQ};
    ResponseStatus status{ResponseStatus::OK};
    VersionTag tag;
    std::string key;
    std::string value;    
};

bool write_all(int fd, const void* buf, size_t len);

bool read_all(int fd, void* buf, size_t len);

bool send_message(int fd, const KVMessage& msg);

bool recv_message(int fd, KVMessage& msg);
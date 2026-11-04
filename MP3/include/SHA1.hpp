#pragma once
#include <string>
#include <vector>
#include <cstdint>

class SHA1 {
public:
    // Hashes an arbitrary string and returns the first 64 bits as the Ring ID
    static uint64_t hash64(const std::string& input) {
        // 1. Initialize H0 ~ H4
        uint32_t h[5] = {
            0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0
        };

        // 2. Message Padding
        std::vector<uint8_t> msg(input.begin(), input.end());
        uint64_t orig_bits = (uint64_t)msg.size() * 8;
        msg.push_back(0x80);
        while ((msg.size() % 64) != 56) {
            msg.push_back(0x00);
        }
        for (int i = 7; i >= 0; --i) {
            msg.push_back((orig_bits >> (i * 8)) & 0xFF);
        }

        // Circular left-shift helper
        auto rol = [](uint32_t val, int bits) -> uint32_t {
            return (val << bits) | (val >> (32 - bits));
        };

        // 3. Process each 64-byte block
        for (size_t chunk = 0; chunk < msg.size(); chunk += 64) {
            uint32_t w[80];
            for (int i = 0; i < 16; ++i) {
                w[i] = ((uint32_t)msg[chunk + i * 4] << 24) |
                       ((uint32_t)msg[chunk + i * 4 + 1] << 16) |
                       ((uint32_t)msg[chunk + i * 4 + 2] << 8) |
                       ((uint32_t)msg[chunk + i * 4 + 3]);
            }
            for (int i = 16; i < 80; ++i) {
                w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
            }

            uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4];

            for (int i = 0; i < 80; ++i) {
                uint32_t f, k;
                if (i < 20) {
                    f = (b & c) | ((~b) & d);
                    k = 0x5A827999;
                } else if (i < 40) {
                    f = b ^ c ^ d;
                    k = 0x6ED9EBA1;
                } else if (i < 60) {
                    f = (b & c) | (b & d) | (c & d);
                    k = 0x8F1BBCDC;
                } else {
                    f = b ^ c ^ d;
                    k = 0xCA62C1D6;
                }
                uint32_t temp = rol(a, 5) + f + e + k + w[i];
                e = d;
                d = c;
                c = rol(b, 30);
                b = a;
                a = temp;
            }

            h[0] += a; h[1] += b; h[2] += c; h[3] += d; h[4] += e;
        }

        // 4. Extract first 64 bits (h[0] and h[1])
        return ((uint64_t)h[0] << 32) | (uint64_t)h[1];
    }
};
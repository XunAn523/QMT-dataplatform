#pragma once
#include <array>
#include <stdexcept>
#include <string>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#include <bcrypt.h>
#else
#include <openssl/sha.h>
#endif
namespace qmt::l1::wire {
inline std::string sha256(const std::string &bytes) {
    std::array<unsigned char, 32> digest{};
#ifdef _WIN32
    if (bytes.size() > ULONG_MAX)
        throw std::invalid_argument("hash input bound");
    if (BCryptHash(BCRYPT_SHA256_ALG_HANDLE, nullptr, 0,
                   reinterpret_cast<PUCHAR>(const_cast<char *>(bytes.data())),
                   static_cast<ULONG>(bytes.size()), digest.data(), 32) < 0)
        throw std::runtime_error("SHA256 failed");
#else
    if (!SHA256(reinterpret_cast<const unsigned char *>(bytes.data()), bytes.size(), digest.data()))
        throw std::runtime_error("SHA256 failed");
#endif
    constexpr char hex[] = "0123456789abcdef";
    std::string result;
    result.reserve(64);
    for (auto c : digest) {
        result += hex[c >> 4];
        result += hex[c & 15];
    }
    return result;
}
} // namespace qmt::l1::wire

#pragma once
#include <cstdint>
#include <chrono>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <intrin.h>
#ifdef small
#undef small
#endif
#else
#include <thread>
#endif
namespace qmt::delivery {
inline std::uint64_t ticks() noexcept {
#ifdef _WIN32
    LARGE_INTEGER n;QueryPerformanceCounter(&n);return static_cast<std::uint64_t>(n.QuadPart);
#else
    return std::chrono::steady_clock::now().time_since_epoch().count();
#endif
}
inline std::uint64_t frequency() noexcept {
#ifdef _WIN32
    LARGE_INTEGER n;QueryPerformanceFrequency(&n);return static_cast<std::uint64_t>(n.QuadPart);
#else
    return std::chrono::steady_clock::period::den/std::chrono::steady_clock::period::num;
#endif
}
inline void pause() noexcept {
#ifdef _WIN32
    YieldProcessor();
#else
    std::this_thread::yield();
#endif
}
} // namespace qmt::delivery

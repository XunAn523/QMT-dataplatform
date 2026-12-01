#pragma once
#include "l1/model.hpp"
#include <functional>
namespace qmt::l1 {
struct PublicationResult {
    std::vector<std::string> sent, suppressed, errors;
    bool queued{};
};
struct PublicationPorts {
    // Return only after the whole reservation transaction is durable.
    std::function<std::vector<bool>(const Bar &, const std::vector<std::string> &)> reserve;
    std::function<std::vector<Bar>(const Bar &, int)> history;
    std::function<bool(const std::string &, const Bar &, const std::optional<Rollup> &)> send;
    std::function<bool(const Bar &)> persist;
};
inline PublicationResult emit(const Bar &current, PublicationPorts &ports) {
    auto periods = due_periods(current.label);
    std::vector<std::string> names{"1m"};
    for (auto p : periods)
        names.push_back(std::to_string(p) + "m");
    PublicationResult result;
    std::vector<bool> reserved(names.size(), false);
    try {
        auto values = ports.reserve(current, names);
        if (values.size() != names.size())
            throw std::runtime_error("reservation shape");
        reserved = std::move(values);
    } catch (...) {
        for (auto &n : names)
            result.errors.push_back(n + ":GATE_FAILED");
    }
    auto publish = [&](std::size_t i, const std::optional<Rollup> &rollup) {
        try {
            if (ports.send(names[i], current, rollup))
                result.sent.push_back(names[i]);
            else
                result.errors.push_back(names[i] + ":SEND_REJECTED");
        } catch (...) {
            result.errors.push_back(names[i] + ":SEND_FAILED");
        }
    };
    if (reserved[0])
        publish(0, {});
    for (std::size_t i = 1; i < names.size(); ++i) {
        if (!reserved[i])
            continue;
        std::optional<Rollup> rollup;
        std::string error;
        try {
            if (current.units == "UNVERIFIED")
                error = "CURRENT_UNIT_UNVERIFIED";
            else if (current.quality != "COMPLETE")
                error = "CURRENT_PARTIAL";
            else {
                auto prior = ports.history(current, periods[i - 1]);
                auto start = current.label - periods[i - 1] * MINUTE;
                rollup = build_rollup(start, periods[i - 1], prior, current, local_minute(start) == 570);
            }
        } catch (const std::exception &e) {
            error = e.what();
            if (!error.starts_with("HISTORY_"))
                error = "HISTORY_OR_ROLLUP_FAILED";
        }
        if (!error.empty()) {
            result.suppressed.push_back(names[i]);
            result.errors.push_back(names[i] + ":" + error);
        } else
            publish(i, rollup);
    }
    try {
        result.queued = ports.persist(current);
        if (!result.queued)
            result.errors.push_back("1m:PERSISTENCE_NOT_QUEUED");
    } catch (...) {
        result.errors.push_back("1m:PERSISTENCE_FAILED");
    }
    return result;
}
// Domain barrier: completion tokens are explicit and cannot be advanced by a
// wall-clock tick. An I/O worker owns the corresponding durable operations.
enum class PendingPhase { ready, wal_pending, reserve_pending, delivery_ready, finished };
class CommitBarrier {
    PendingPhase phase_ = PendingPhase::ready;
    std::uint64_t token_{};

  public:
    PendingPhase phase() const { return phase_; }
    void begin(std::uint64_t token) {
        if (phase_ != PendingPhase::ready && phase_ != PendingPhase::finished)
            throw std::logic_error("commit already pending");
        if (!token)
            throw std::invalid_argument("zero completion token");
        token_ = token;
        phase_ = PendingPhase::wal_pending;
    }
    void wal_ack(std::uint64_t token) {
        if (token != token_ || phase_ != PendingPhase::wal_pending)
            throw std::logic_error("unexpected WAL completion");
        phase_ = PendingPhase::reserve_pending;
    }
    void reserve_ack(std::uint64_t token) {
        if (token != token_ || phase_ != PendingPhase::reserve_pending)
            throw std::logic_error("unexpected reserve completion");
        phase_ = PendingPhase::delivery_ready;
    }
    void finish() {
        if (phase_ != PendingPhase::delivery_ready)
            throw std::logic_error("delivery before durable reserve");
        phase_ = PendingPhase::finished;
    }
};
} // namespace qmt::l1

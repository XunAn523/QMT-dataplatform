#pragma once
#include "l1/model.hpp"
namespace qmt::l1 {
class SourceClock {
  public:
    std::string session, day;
    Time generation{}, serial{};
    std::optional<Time> maximum;
    std::map<std::string, std::optional<Time>> times;
    std::vector<std::string> symbol_order;
    SourceClock(std::string s, Time g, const std::vector<std::string> &symbols, std::string d = "")
        : session(std::move(s)), day(std::move(d)), generation(g) {
        if (session.empty() || generation <= 0)
            throw std::invalid_argument("explicit L1 source identity required");
        if (symbols.empty() || symbols.size() > 4096)
            throw std::invalid_argument("bounded explicit L1 symbol set required");
        for (auto &symbol : symbols)
            if (symbol.empty() || text_length(symbol) > 32 || !times.emplace(symbol, std::nullopt).second)
                throw std::invalid_argument("bounded explicit L1 symbol set required");
        symbol_order = symbols;
        if (!day.empty())
            parse_day(day);
    }
    bool closed() const { return maximum && *maximum >= parse_day(day) + 900 * MINUTE + 3 * NS; }
    std::string phase() const {
        if (!maximum)
            return "WAITING_SOURCE_TIME";
        if (closed())
            return "CLOSED";
        auto at = *maximum - parse_day(day);
        if (at < 555 * MINUTE)
            return "PREOPEN";
        if (at < 570 * MINUTE)
            return "AUCTION";
        if (at < 690 * MINUTE + 3 * NS + 1)
            return "AM";
        if (at < 780 * MINUTE)
            return "LUNCH";
        if (at < 900 * MINUTE + 1)
            return "PM";
        return "CLOSING";
    }
    bool observe(Time time, const std::string &symbol, std::optional<Time> input_serial = {}) {
        if (time <= 0 || !times.contains(symbol))
            return false;
        auto incoming = day_of(time);
        if (!day.empty() && incoming < day)
            return false;
        auto next = input_serial.value_or(serial + 1);
        if (next <= serial)
            throw std::invalid_argument("source processing serial must advance");
        if (incoming != day) {
            day = incoming;
            maximum.reset();
            for (auto &[name, t] : times) {
                (void)name;
                t.reset();
            }
        }
        maximum = std::max(maximum.value_or(time), time);
        times[symbol] = std::max(times[symbol].value_or(time), time);
        serial = next;
        return true;
    }
    void restore(const SourceClock &candidate) {
        if (session != candidate.session || generation != candidate.generation ||
            times.size() != candidate.times.size())
            throw std::invalid_argument("invalid L1 source timeline identity");
        std::optional<Time> high;
        for (auto &[s, t] : candidate.times) {
            if (!times.contains(s) || t && (*t <= 0 || day_of(*t) != candidate.day))
                throw std::invalid_argument("invalid source timestamp");
            if (t)
                high = std::max(high.value_or(*t), *t);
        }
        if (high != candidate.maximum || bool(high) != (candidate.serial > 0))
            throw std::invalid_argument("source timeline contradicts its progress");
        if ((!day.empty() && !candidate.day.empty() && candidate.day < day) || candidate.serial < serial ||
            (maximum && (!candidate.maximum || *candidate.maximum < *maximum)))
            throw std::invalid_argument("source timeline cannot regress");
        if (day == candidate.day)
            for (auto &[s, t] : times)
                if (t && (!candidate.times.at(s) || *candidate.times.at(s) < *t))
                    throw std::invalid_argument("symbol source progress cannot regress");
        auto order = symbol_order;
        *this = candidate;
        symbol_order = std::move(order);
    }
};
} // namespace qmt::l1

#pragma once
#include "numeric/decimal_compat.hpp"
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace qmt::l1 {
using numeric::Decimal;
using Time = std::int64_t;
inline constexpr Time NS = 1000000000, MINUTE = 60 * NS, DAY = 1440 * MINUTE;
inline const std::string native_units = "qmt-l1-native-lots-cny.v1",
                         precise_units = "qmt-l1-pvolume-lots-cny.v2";
inline const std::string observed_scope = "OBSERVED_L1_SNAPSHOTS_ONLY",
                         carry_scope = "L1_SNAPSHOTS_WITH_CARRY_FORWARD";
inline std::size_t text_length(const std::string &text) {
    return std::count_if(text.begin(), text.end(), [](unsigned char c) { return (c & 0xc0) != 0x80; });
}
inline bool whitespace(std::uint32_t cp) {
    return (cp >= 9 && cp <= 13) || (cp >= 28 && cp <= 32) || cp == 0x85 || cp == 0xa0 || cp == 0x1680 ||
           (cp >= 0x2000 && cp <= 0x200a) || cp == 0x2028 || cp == 0x2029 || cp == 0x202f || cp == 0x205f ||
           cp == 0x3000;
}
inline std::string trim_text(const std::string &text) {
    std::size_t first = text.size(), last = 0;
    for (std::size_t i = 0; i < text.size();) {
        auto start = i;
        auto c = static_cast<unsigned char>(text[i++]);
        std::uint32_t cp = c;
        int rest = 0;
        if (c >= 0xf0) {
            cp = c & 7;
            rest = 3;
        } else if (c >= 0xe0) {
            cp = c & 15;
            rest = 2;
        } else if (c >= 0xc0) {
            cp = c & 31;
            rest = 1;
        }
        while (rest-- && i < text.size())
            cp = (cp << 6) | (static_cast<unsigned char>(text[i++]) & 63);
        if (!whitespace(cp)) {
            first = std::min(first, start);
            last = i;
        }
    }
    return last ? text.substr(first, last - first) : "";
}
inline bool unverified_units(const std::string &units) {
    auto text = trim_text(units);
    for (auto &c : text)
        if (c >= 'a' && c <= 'z')
            c = static_cast<char>(c - 'a' + 'A');
    return text == "UNVERIFIED";
}
inline Time day_index(Time t) {
    auto q = t / DAY, r = t % DAY;
    if (r < 0) {
        --q;
        r += DAY;
    }
    return q + (r >= DAY - 8 * 60 * MINUTE ? 1 : 0);
}
inline Time day_start(Time t) {
    auto q = t / DAY, r = t % DAY;
    if (r < 0) {
        --q;
        r += DAY;
    }
    auto base = q * DAY;
    return r >= DAY - 8 * 60 * MINUTE ? base + 16 * 60 * MINUTE : base - 8 * 60 * MINUTE;
}
inline int local_minute(Time t) {
    return static_cast<int>((t - day_start(t)) / MINUTE);
}
inline Time fact_minute(Time t) {
    auto m = t / MINUTE;
    return t % MINUTE == 0 && local_minute(t) == 900 ? m - 1 : m;
}
inline std::string day_of(Time t) {
    using namespace std::chrono;
    auto d = year_month_day{sys_days{days{day_index(t)}}};
    char s[16];
    std::snprintf(s, sizeof(s), "%04d-%02u-%02u", int(d.year()), unsigned(d.month()), unsigned(d.day()));
    return s;
}
inline Time parse_day(const std::string &text) {
    using namespace std::chrono;
    if (text.size() != 10 || text[4] != '-' || text[7] != '-')
        throw std::invalid_argument("invalid source day");
    int y{}, m{}, d{};
    auto parse = [&](int first, int finish, int &out) {
        auto r = std::from_chars(text.data() + first, text.data() + finish, out);
        if (r.ec != std::errc{} || r.ptr != text.data() + finish)
            throw std::invalid_argument("invalid source day");
    };
    parse(0, 4, y);
    parse(5, 7, m);
    parse(8, 10, d);
    year_month_day date{year{y}, month{unsigned(m)}, day{unsigned(d)}};
    auto count = sys_days{date}.time_since_epoch().count();
    if (!date.ok() || count < -106750 || count > 106750)
        throw std::invalid_argument("invalid source day");
    auto t = count * DAY - 8 * 60 * MINUTE;
    if (day_of(t) != text)
        throw std::invalid_argument("invalid source day");
    return t;
}
inline std::vector<Time> labels(Time start) {
    std::vector<Time> out{start + 570 * MINUTE};
    for (int m = 571; m <= 690; ++m)
        out.push_back(start + m * MINUTE);
    for (int m = 781; m <= 900; ++m)
        out.push_back(start + m * MINUTE);
    return out;
}
inline std::vector<int> due_periods(Time label) {
    int m = local_minute(label), start = m > 570 && m <= 690 ? 570 : m > 780 && m <= 900 ? 780 : 0;
    std::vector<int> result;
    if (start)
        for (int p : {5, 15, 30, 60})
            if ((m - start) % p == 0)
                result.push_back(p);
    return result;
}
struct Fact {
    std::string symbol, event_id;
    Time time{}, sequence{}, generation{};
    Decimal price, volume, amount;
    friend bool operator==(const Fact &, const Fact &) = default;
};
struct Bar {
    std::string symbol, day, units = "UNVERIFIED", source = "L1_SNAPSHOT", scope = observed_scope,
                             quality = "COMPLETE";
    Time label{}, generation{}, revision = 1;
    Decimal open, high, low, close;
    std::optional<Decimal> volume, amount;
    bool committed{};
};
struct Rollup {
    Bar bar;
    Time start{};
    int period{};
    std::vector<Time> child_labels, child_revisions;
};
struct MinuteResult {
    std::optional<Bar> bar;
    std::vector<std::string> reasons;
};
struct Window {
    std::string symbol, day, units = "UNVERIFIED";
    Time start{}, end{};
    std::vector<Fact> facts;
    std::optional<Fact> baseline;
    bool coverage{}, closing{}, auction_confirmed{}, cross_session{}, midday_tail{};
    std::size_t max_facts = 100000;
};
inline void validate_decimal(const Decimal &d, bool positive) {
    if (!d.finite())
        throw std::invalid_argument("minute value must be a finite Decimal");
    if (d.exponent() < -18 || d.adjusted() > 30)
        throw std::invalid_argument("minute value exceeds exact arithmetic bounds");
    if (positive ? d <= Decimal("0") : d < Decimal("0"))
        throw std::invalid_argument("minute value is outside its permitted range");
}
inline void validate_fact(const Fact &f, const std::string &symbol) {
    if (f.symbol != symbol)
        throw std::invalid_argument("fact symbol does not match");
    if (f.event_id.empty() || text_length(f.event_id) > 256)
        throw std::invalid_argument("invalid event identity");
    if (f.time <= 0 || f.sequence <= 0 || f.generation <= 0)
        throw std::invalid_argument("invalid fact identity or time");
    try {
        validate_decimal(f.price, true);
        validate_decimal(f.volume, false);
        validate_decimal(f.amount, false);
    } catch (const std::invalid_argument &) {
        throw std::invalid_argument("invalid fact value");
    }
}
MinuteResult build_minute(const Window &);
Rollup build_rollup(Time start, int period, const std::vector<Bar> &history, const Bar &current,
                    bool auction);
std::vector<std::string> no_update_checks(const std::string &, const std::optional<Fact> &,
                                          const std::optional<Fact> &, Time, Time, Time);
std::optional<Bar> carry_forward(const std::optional<Fact> &, const std::string &, Time, Time, Time,
                                 const std::string &, Time);
} // namespace qmt::l1

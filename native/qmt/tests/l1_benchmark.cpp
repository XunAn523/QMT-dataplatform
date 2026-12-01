#include "build_identity.hpp"
#include "l1/model.hpp"
#include <chrono>
#include <iostream>
#include <nlohmann/json.hpp>
using namespace qmt::l1;
int main(int argc, char **argv) {
    try {
        auto count = argc == 2 ? std::stoull(argv[1]) : 100000ULL;
        if (!count || count > 10000000)
            throw std::invalid_argument("benchmark bound");
        auto day = parse_day("2026-11-30");
        Window w;
        w.symbol = "000001.SZ";
        w.day = "2026-11-30";
        w.units = precise_units;
        w.start = day + 570 * MINUTE;
        w.end = w.start + MINUTE;
        w.coverage = true;
        w.baseline = Fact{w.symbol,
                          "b",
                          w.start - NS,
                          1,
                          1,
                          Decimal("10.12"),
                          Decimal("100.01"),
                          Decimal("12345678901234567890.123456789012345678")};
        for (int i = 0; i < 10; ++i)
            w.facts.push_back(Fact{w.symbol, std::to_string(i), w.start + (i + 1) * NS, i + 2, 1,
                                   Decimal("10.13"), Decimal("101.02"),
                                   Decimal("12345678901234567891.123456789012345679")});
        Decimal sum;
        auto start = std::chrono::steady_clock::now();
        for (std::uint64_t i = 0; i < count; ++i) {
            auto result = build_minute(w);
            if (!result.bar || !result.reasons.empty())
                throw std::runtime_error("benchmark invalid");
            sum = sum.add(*result.bar->amount, 128);
        }
        auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        std::cout << nlohmann::json{{"iterations", count},   {"facts_per_minute", 10},
                                    {"seconds", seconds},    {"minutes_per_second", count / seconds},
                                    {"checksum", sum.str()}, {"source_hash", QMT_SOURCE_HASH}}
                         .dump()
                  << '\n';
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}

#pragma once
#include "adapters/qmt/l1_json.hpp"
#include <bit>
#include <charconv>
namespace qmt::l1::wire {
inline json public_number(const std::optional<Decimal> &v) {
    if (!v)
        return nullptr;
    if (v->integer()) {
        auto text = v->fixed();
        auto dot = text.find('.');
        if (dot != std::string::npos)
            text.resize(dot);
        if (v->zero())
            text = "0";
        Time value{};
        auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
        if (parsed.ec == std::errc{})
            return value;
        return {{"$integer", text}};
    }
    auto value = std::stod(v->str());
    auto bits = std::bit_cast<std::uint64_t>(value);
    constexpr char digits[] = "0123456789abcdef";
    std::string hex(16, '0');
    for (int i = 15; i >= 0; --i) {
        hex[i] = digits[bits & 15];
        bits >>= 4;
    }
    return {{"$float64", hex}};
}
// Canonical offline observation of the public contract. $float64/$integer
// preserve exact wire values for verification; these tags are not an SDK API.
inline json public_document(const Bar &b, const std::string &period, const std::optional<Rollup> &r = {}) {
    bool native = b.units == native_units || b.units == precise_units;
    auto date = day_of(b.label);
    date.erase(std::remove(date.begin(), date.end(), '-'), date.end());
    auto minute = local_minute(b.label);
    auto label = std::stoll(date) * 10000 + (minute / 60) * 100 + minute % 60;
    json v = {{"market", b.symbol.substr(b.symbol.size() > 2 ? b.symbol.size() - 2 : 0)},
              {"code", b.symbol.substr(0, 6)},
              {"symbol", b.symbol},
              {"date", label},
              {"label_ns", b.label},
              {"bar_label_ns", b.label},
              {"bar_end_ns", b.label},
              {"period", period},
              {"source_id", "qmt"},
              {"status", "FINAL"},
              {"open", public_number(b.open)},
              {"high", public_number(b.high)},
              {"low", public_number(b.low)},
              {"close", public_number(b.close)},
              {"amount", public_number(b.amount)},
              {"volume", public_number(b.volume)},
              {"source", b.source},
              {"source_generation", b.generation},
              {"quality", r ? "COMPLETE" : b.quality},
              {"quality_scope", b.scope},
              {"contains_carry_forward", b.scope == carry_scope},
              {"fill_policy",
               b.scope == carry_scope ? json("last_l1_price_zero_quantity.v1") : json(nullptr)},
              {"revision", r ? 1 : b.revision},
              {"final", true},
              {"unit_contract", b.units},
              {"volume_unit", native ? json("lot") : json(nullptr)},
              {"amount_unit", native ? json("CNY") : json(nullptr)},
              {"child_labels", r ? json(r->child_labels) : json::array()},
              {"child_revisions", r ? json(r->child_revisions) : json::array()}};
    if (b.units == precise_units)
        v["volume_basis"] = "pvolume/100";
    v["exact_decimal"] = {{"open", b.open.fixed()},
                          {"high", b.high.fixed()},
                          {"low", b.low.fixed()},
                          {"close", b.close.fixed()},
                          {"amount", b.amount ? json(b.amount->fixed()) : json(nullptr)},
                          {"volume", b.volume ? json(b.volume->fixed()) : json(nullptr)}};
    return v;
}
} // namespace qmt::l1::wire

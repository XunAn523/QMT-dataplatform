#pragma once
#include "l1/auction.hpp"
#include "l1/source_clock.hpp"
#include <limits>
#include <nlohmann/json.hpp>
namespace qmt::l1::wire {
using json = nlohmann::json;
inline Time integer(const json &v) {
    if (!v.is_number_integer() || (v.is_number_unsigned() && v.get<std::uint64_t>() > INT64_MAX))
        throw std::invalid_argument("signed int64 required");
    return v.get<Time>();
}
inline Decimal decimal(const json &v) {
    if (v.is_string())
        return Decimal(v.get<std::string>());
    if (v.is_object() && v.size() == 1 && v.contains("$decimal"))
        return Decimal(v.at("$decimal").get<std::string>());
    throw std::invalid_argument("Decimal text required");
}
inline json decimal(const Decimal &v) {
    return {{"$decimal", v.str()}};
}
inline std::optional<Decimal> maybe_decimal(const json &v) {
    return v.is_null() ? std::optional<Decimal>{} : decimal(v);
}
inline json maybe_decimal(const std::optional<Decimal> &v, bool plain = false) {
    return v ? (plain ? json(v->str()) : decimal(*v)) : json(nullptr);
}
inline Fact fact(const json &v) {
    return {v.at("symbol"),
            v.at("event_id"),
            integer(v.at("event_time_ns")),
            integer(v.at("sequence")),
            integer(v.at("generation")),
            decimal(v.at("price")),
            decimal(v.at("cumulative_volume")),
            decimal(v.at("cumulative_amount"))};
}
inline json fact(const Fact &f, bool plain = false) {
    auto d = [&](const Decimal &v) { return plain ? json(v.str()) : decimal(v); };
    return {{"symbol", f.symbol},
            {"event_id", f.event_id},
            {"event_time_ns", f.time},
            {"sequence", f.sequence},
            {"generation", f.generation},
            {"price", d(f.price)},
            {"cumulative_volume", d(f.volume)},
            {"cumulative_amount", d(f.amount)}};
}
inline std::optional<Fact> maybe_fact(const json &v) {
    return v.is_null() ? std::optional<Fact>{} : fact(v);
}
inline json maybe_fact(const std::optional<Fact> &f, bool plain = false) {
    return f ? fact(*f, plain) : json(nullptr);
}
inline Bar bar(const json &v) {
    Bar b;
    b.symbol = v.at("symbol");
    b.day = v.at("trading_date");
    b.label = integer(v.at("label_ns"));
    b.generation = integer(v.at("generation"));
    b.open = decimal(v.at("open"));
    b.high = decimal(v.at("high"));
    b.low = decimal(v.at("low"));
    b.close = decimal(v.at("close"));
    b.volume = maybe_decimal(v.at("volume"));
    b.amount = maybe_decimal(v.at("amount"));
    b.quality = v.at("quality");
    b.committed = v.at("committed").get<bool>();
    b.revision = integer(v.at("revision"));
    b.units = v.value("unit_contract", "UNVERIFIED");
    b.source = v.value("source", "L1_SNAPSHOT");
    b.scope = v.value("quality_scope", observed_scope);
    return b;
}
inline json bar(const Bar &b) {
    return {{"symbol", b.symbol},
            {"trading_date", b.day},
            {"label_ns", b.label},
            {"generation", b.generation},
            {"open", decimal(b.open)},
            {"high", decimal(b.high)},
            {"low", decimal(b.low)},
            {"close", decimal(b.close)},
            {"volume", maybe_decimal(b.volume)},
            {"amount", maybe_decimal(b.amount)},
            {"quality", b.quality},
            {"committed", b.committed},
            {"revision", b.revision},
            {"unit_contract", b.units},
            {"source", b.source},
            {"quality_scope", b.scope}};
}
inline json rollup(const Rollup &r) {
    auto v = bar(r.bar);
    for (auto key : {"label_ns", "quality", "committed", "revision"})
        v.erase(key);
    v.update({{"start_ns", r.start},
              {"end_ns", r.bar.label},
              {"period_minutes", r.period},
              {"child_labels", r.child_labels},
              {"child_revisions", r.child_revisions}});
    return v;
}
inline Window window(const json &v) {
    Window w;
    w.symbol = v.at("symbol");
    w.day = v.at("trading_date");
    w.units = v.at("unit_contract");
    w.start = integer(v.at("start_ns"));
    w.end = integer(v.at("end_ns"));
    w.baseline = maybe_fact(v.at("baseline"));
    for (auto &x : v.at("facts"))
        w.facts.push_back(fact(x));
    w.coverage = v.at("coverage_complete").get<bool>();
    w.closing = v.at("include_closing_instant").get<bool>();
    w.auction_confirmed = v.value("auction_price_confirmed", false);
    w.cross_session = v.value("cross_session_baseline_verified", false);
    w.midday_tail = v.value("include_midday_tail", false);
    w.max_facts = v.value("max_facts", std::size_t(100000));
    return w;
}
inline json minute(const MinuteResult &r) {
    return {{"bar", r.bar ? bar(*r.bar) : json(nullptr)}, {"reasons", r.reasons}};
}
inline SourceClock clock(const json &v) {
    return SourceClock(v.at("source_identity")[0], integer(v.at("source_identity")[1]),
                       v.at("symbols").get<std::vector<std::string>>(),
                       v.value("day", json(nullptr)).is_null() ? "" : v.at("day").get<std::string>());
}
inline json clock(const SourceClock &c) {
    json times = json::object();
    for (auto &[s, t] : c.times)
        times[s] = t ? json(*t) : json(nullptr);
    return {{"schema", "l1-source-timeline.v1"},
            {"policy_revision", "l1-source-time-only.v1"},
            {"source_identity", json::array({c.session, c.generation})},
            {"day", c.day.empty() ? json(nullptr) : json(c.day)},
            {"max_source_time_ns", c.maximum ? json(*c.maximum) : json(nullptr)},
            {"symbol_source_time_ns", times},
            {"processed_serial", c.serial},
            {"closed", c.closed()},
            {"phase", c.phase()}};
}
inline void restore_clock(SourceClock &c, const json &v) {
    auto expected = clock(c);
    if (!v.is_object() || v.size() != expected.size() || v.at("schema") != "l1-source-timeline.v1" ||
        v.at("policy_revision") != "l1-source-time-only.v1" ||
        v.at("source_identity") != expected["source_identity"] || !v.at("symbol_source_time_ns").is_object())
        throw std::invalid_argument("invalid L1 source timeline identity");
    std::vector<std::string> symbols;
    for (auto &[s, t] : c.times) {
        (void)t;
        symbols.push_back(s);
    }
    SourceClock next(c.session, c.generation, symbols,
                     v.at("day").is_null() ? "" : v.at("day").get<std::string>());
    next.serial = integer(v.at("processed_serial"));
    if (next.serial < 0)
        throw std::invalid_argument("invalid L1 source timeline identity");
    for (auto &[s, t] : v.at("symbol_source_time_ns").items())
        next.times[s] = t.is_null() ? std::optional<Time>{} : integer(t);
    if (!v.at("max_source_time_ns").is_null())
        next.maximum = integer(v.at("max_source_time_ns"));
    if (clock(next) != v)
        throw std::invalid_argument("source timeline contradicts its progress");
    c.restore(next);
}
inline ZeroProof zero(const json &v) {
    return {v.at("symbol"),
            v.at("source_session_id"),
            v.at("event_id"),
            v.at("raw_sha256"),
            v.at("cumulative_volume"),
            v.at("cumulative_amount"),
            integer(v.at("generation")),
            integer(v.at("sequence")),
            integer(v.at("event_time_ns")),
            integer(v.at("received_at_utc_ns"))};
}
inline json zero(const ZeroProof &p) {
    return {{"symbol", p.symbol},
            {"source_session_id", p.session},
            {"event_id", p.event_id},
            {"raw_sha256", p.raw_hash},
            {"cumulative_volume", p.volume},
            {"cumulative_amount", p.amount},
            {"generation", p.generation},
            {"sequence", p.sequence},
            {"event_time_ns", p.time},
            {"received_at_utc_ns", p.received}};
}
inline Auction auction(const json &v) {
    return Auction(v.at("symbol"), integer(v.at("generation")), v.at("trading_date"),
                   integer(v.at("start_ns")), integer(v.at("end_ns")), v.at("unit_contract"),
                   maybe_decimal(v.at("baseline_volume")), maybe_decimal(v.at("baseline_amount")),
                   v.at("coverage_complete").get<bool>(), v.value("observed", false));
}
inline json auction(const Auction &a) {
    json v = {{"schema", a.observed ? "l1-auction-observed-state.v3" : "l1-auction-state.v1"},
              {"symbol", a.symbol},
              {"generation", a.generation},
              {"trading_date", a.day},
              {"start_ns", a.start},
              {"end_ns", a.end},
              {"unit_contract", a.units},
              {"baseline_volume", maybe_decimal(a.baseline_volume, true)},
              {"baseline_amount", maybe_decimal(a.baseline_amount, true)},
              {"reasons", a.reasons},
              {"event_count", a.count},
              {"first", maybe_fact(a.first, true)},
              {"last", maybe_fact(a.last, true)},
              {"source_open", maybe_fact(a.source_open, true)},
              {"source_close", maybe_fact(a.source_close, true)},
              {"high", maybe_decimal(a.high, true)},
              {"low", maybe_decimal(a.low, true)}};
    if (a.observed)
        v.update({{"observed_zero", maybe_fact(a.observed_zero, true)},
                  {"trade_count", a.trade_count},
                  {"traded_open", maybe_fact(a.traded_open, true)},
                  {"traded_close", maybe_fact(a.traded_close, true)},
                  {"traded_high", maybe_decimal(a.traded_high, true)},
                  {"traded_low", maybe_decimal(a.traded_low, true)},
                  {"explicit_gap", a.explicit_gap},
                  {"sequence_gap", a.sequence_gap},
                  {"counter_inconsistent", a.counter_inconsistent},
                  {"zero_counter_anchor", a.zero_anchor ? zero(*a.zero_anchor) : json(nullptr)},
                  {"latest_zero_counter", a.latest_zero ? zero(*a.latest_zero) : json(nullptr)},
                  {"price_reference", maybe_fact(a.price_reference, true)}});
    return v;
}
inline Auction restore_auction(json v) {
    if (!v.is_object())
        throw std::invalid_argument("invalid auction checkpoint schema");
    auto schema = v.value("schema", json(nullptr));
    bool observed = schema == "l1-auction-observed-state.v1" || schema == "l1-auction-observed-state.v2" ||
                    schema == "l1-auction-observed-state.v3";
    static const std::set<std::string> base_keys = {
        "schema",        "symbol",          "generation",      "trading_date", "start_ns",    "end_ns",
        "unit_contract", "baseline_volume", "baseline_amount", "reasons",      "event_count", "first",
        "last",          "source_open",     "source_close",    "high",         "low"};
    static const std::set<std::string> allowed = {"INPUT_GAP", "UNIT_UNVERIFIED", "MISSING_BASELINE",
                                                  "SOURCE_TIME_REORDERED", "CUMULATIVE_REGRESSION"};
    if (!observed) {
        std::set<std::string> keys;
        for (auto &[key, value] : v.items()) {
            (void)value;
            keys.insert(key);
        }
        if (schema != "l1-auction-state.v1" || keys != base_keys)
            throw std::invalid_argument("invalid auction checkpoint schema");
        bool quality_ok =
            v["reasons"].is_array() && v["event_count"].is_number_integer() && v["event_count"] >= 0;
        std::set<std::string> reasons;
        if (quality_ok)
            for (auto &r : v["reasons"]) {
                if (!r.is_string() || !allowed.contains(r.get<std::string>()) ||
                    !reasons.insert(r.get<std::string>()).second) {
                    quality_ok = false;
                    break;
                }
            }
        if (!quality_ok)
            throw std::invalid_argument("invalid auction checkpoint quality");
    }
    try {
        if (observed && (v["schema"] == "l1-auction-observed-state.v1" ||
                         v["schema"] == "l1-auction-observed-state.v2")) {
            v["schema"] = "l1-auction-observed-state.v3";
            v["zero_counter_anchor"] = v.value("zero_counter_anchor", json(nullptr));
            v["latest_zero_counter"] = v["zero_counter_anchor"];
            v["price_reference"] = nullptr;
        }
        if (v.at("schema") != (observed ? "l1-auction-observed-state.v3" : "l1-auction-state.v1"))
            throw std::invalid_argument("schema");
        auto config = v;
        config["observed"] = observed;
        auto reasons = v.at("reasons").get<std::set<std::string>>();
        config["coverage_complete"] = !reasons.contains("INPUT_GAP");
        auto a = auction(config);
        auto shape = auction(a);
        if (shape.size() != v.size())
            throw std::invalid_argument("shape");
        for (auto &[key, item] : shape.items()) {
            (void)item;
            if (!v.contains(key))
                throw std::invalid_argument("shape");
        }
        auto text_decimal = [](const json &value) {
            if (!value.is_string() || value.get<std::string>().empty() ||
                text_length(value.get<std::string>()) > 128)
                throw std::invalid_argument("checkpoint decimal");
        };
        auto exact_fact = [](const json &value) {
            if (value.is_null())
                return;
            if (!value.is_object() || value.size() != 8)
                throw std::invalid_argument("checkpoint fact fields");
            for (auto k : {"symbol", "event_id", "event_time_ns", "sequence", "generation", "price",
                           "cumulative_volume", "cumulative_amount"})
                if (!value.contains(k))
                    throw std::invalid_argument("checkpoint fact fields");
        };
        for (auto key : {"baseline_volume", "baseline_amount", "high", "low"})
            if (!v.at(key).is_null())
                text_decimal(v.at(key));
        for (auto key : {"first", "last", "source_open", "source_close"}) {
            exact_fact(v.at(key));
            if (!v.at(key).is_null())
                for (auto field : {"price", "cumulative_volume", "cumulative_amount"})
                    text_decimal(v.at(key).at(field));
        }
        if (observed) {
            for (auto key : {"observed_zero", "traded_open", "traded_close", "price_reference"})
                exact_fact(v.at(key));
            for (auto key : {"zero_counter_anchor", "latest_zero_counter"})
                if (!v.at(key).is_null() && v.at(key).size() != 10)
                    throw std::invalid_argument("zero proof fields");
        }
        if (reasons.size() != v["reasons"].size())
            throw std::invalid_argument("duplicate reasons");
        for (auto &r : reasons)
            if (!allowed.contains(r))
                throw std::invalid_argument("quality");
        for (auto &r : a.reasons)
            if (!reasons.contains(r))
                throw std::invalid_argument("quality");
        a.reasons = reasons;
        auto count = integer(v.at("event_count"));
        if (count < 0)
            throw std::invalid_argument("count");
        a.count = static_cast<std::size_t>(count);
        a.first = maybe_fact(v.at("first"));
        a.last = maybe_fact(v.at("last"));
        a.source_open = maybe_fact(v.at("source_open"));
        a.source_close = maybe_fact(v.at("source_close"));
        a.high = maybe_decimal(v.at("high"));
        a.low = maybe_decimal(v.at("low"));
        if (observed) {
            a.explicit_gap = v.at("explicit_gap").get<bool>();
            a.sequence_gap = v.at("sequence_gap").get<bool>();
            a.counter_inconsistent = v.at("counter_inconsistent").get<bool>();
            a.observed_zero = maybe_fact(v.at("observed_zero"));
            a.trade_count = integer(v.at("trade_count"));
            a.traded_open = maybe_fact(v.at("traded_open"));
            a.traded_close = maybe_fact(v.at("traded_close"));
            a.traded_high = maybe_decimal(v.at("traded_high"));
            a.traded_low = maybe_decimal(v.at("traded_low"));
            if (!v.at("zero_counter_anchor").is_null())
                a.zero_anchor = zero(v.at("zero_counter_anchor"));
            if (!v.at("latest_zero_counter").is_null())
                a.latest_zero = zero(v.at("latest_zero_counter"));
            if (!v.at("price_reference").is_null())
                a.reference(fact(v.at("price_reference")));
        }
        a.validate_summary();
        return a;
    } catch (...) {
        throw std::invalid_argument(observed ? "invalid observed auction checkpoint"
                                             : "invalid auction checkpoint");
    }
}
} // namespace qmt::l1::wire

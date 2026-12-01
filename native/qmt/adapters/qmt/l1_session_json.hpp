#pragma once
#include "adapters/qmt/l1_json.hpp"
#include "adapters/qmt/sha256.hpp"
#include "l1/session_boundaries.hpp"
namespace qmt::l1::wire {
inline std::string digest(const json &value) {
    return sha256(value.dump());
}
inline NoonAnchor noon(const json &v) {
    return {fact(v.at("fact")),
            v.at("source_identity")[0],
            v.at("unit_contract"),
            v.at("quality"),
            v.value("quality_scope", observed_scope),
            integer(v.at("source_identity")[1])};
}
inline SourceGap gap(const json &v) {
    return {v.at("source_identity")[0], integer(v.at("source_identity")[1]),
            v.at("at_ns").is_null() ? std::optional<Time>{} : integer(v.at("at_ns"))};
}
inline json pm(const json &v) {
    std::vector<Fact> facts;
    for (auto &f : v.at("facts"))
        facts.push_back(fact(f));
    auto r = afternoon(v.at("symbol"), v.at("day"), v.at("identity")[0], integer(v.at("identity")[1]),
                       v.at("unit_contract"), maybe_fact(v.at("baseline")), integer(v.at("minute")),
                       v.value("cross_session_verified", false), v.value("carry", false), facts,
                       v.at("proof").is_null() ? std::optional<NoonAnchor>{} : noon(v.at("proof")),
                       v.at("gap").is_null() ? std::optional<SourceGap>{} : gap(v.at("gap")),
                       v.value("zero_bridge", false));
    return {{"baseline", maybe_fact(r.baseline)},
            {"verified", r.verified},
            {"reason", r.reason},
            {"rule", r.rule}};
}
inline json bridge_observe(json saved, const json &p, const json &anchor, const json &identity,
                           const std::string &units, Time pm_start) {
    if (anchor.is_null() || anchor.value("quality", "") != "COMPLETE" ||
        anchor.at("source_identity") != identity || anchor.at("unit_contract") != units)
        return saved;
    auto f = fact(anchor.at("fact"));
    if (f.symbol != p.at("symbol").get<std::string>() || f.generation != integer(p.at("generation")) ||
        p.at("source_session_id") != identity[0] || f.time >= pm_start || !f.volume.zero() ||
        !f.amount.zero())
        return saved;
    auto hash = digest(anchor);
    if (integer(p.at("sequence")) == f.sequence + 1 &&
        (!saved.is_object() || saved.value("anchor_sha256", "") != hash))
        saved = {{"schema", "l1-pm-zero-bridge.v1"},
                 {"source_identity", identity},
                 {"anchor_sha256", hash},
                 {"first_sequence", p.at("sequence")},
                 {"last_sequence", f.sequence},
                 {"last_source_time_ns", pm_start},
                 {"zero_count", 0},
                 {"chain_sha256", hash},
                 {"first_pm_sequence", nullptr},
                 {"first_pm_event_id", nullptr}};
    if (!saved.is_object() || saved.value("schema", "") != "l1-pm-zero-bridge.v1" ||
        saved.at("source_identity") != identity || saved.at("anchor_sha256") != hash ||
        !saved.at("first_pm_sequence").is_null() ||
        integer(p.at("sequence")) != integer(saved.at("last_sequence")) + 1 ||
        integer(p.at("event_time_ns")) < integer(saved.at("last_source_time_ns")))
        return saved;
    auto unhex = [](const std::string &s) {
        if (s.size() != 64 || s.find_first_not_of("0123456789abcdef") != std::string::npos)
            throw std::invalid_argument("invalid digest");
        std::string bytes;
        for (std::size_t i = 0; i < s.size(); i += 2)
            bytes += static_cast<char>(std::stoi(s.substr(i, 2), nullptr, 16));
        return bytes;
    };
    saved["last_sequence"] = p.at("sequence");
    saved["last_source_time_ns"] = p.at("event_time_ns");
    saved["zero_count"] = integer(saved.at("zero_count")) + 1;
    saved["chain_sha256"] = sha256(unhex(saved.at("chain_sha256")) + unhex(p.at("raw_sha256")));
    return saved;
}
inline json bridge_freeze(json saved, const Fact &f) {
    if (saved.is_object() && saved.value("schema", "") == "l1-pm-zero-bridge.v1" &&
        saved.at("first_pm_sequence").is_null() && f.sequence == integer(saved.at("last_sequence")) + 1 &&
        f.time >= integer(saved.at("last_source_time_ns"))) {
        saved["first_pm_sequence"] = f.sequence;
        saved["first_pm_event_id"] = f.event_id;
    }
    return saved;
}
inline bool bridge_covers(const json &saved, const json &anchor, const Fact &f, const json &identity) {
    if (!saved.is_object())
        return false;
    auto a = fact(anchor.at("fact"));
    return saved.value("schema", "") == "l1-pm-zero-bridge.v1" && saved.at("source_identity") == identity &&
           saved.at("anchor_sha256") == digest(anchor) &&
           integer(saved.at("first_sequence")) == a.sequence + 1 &&
           integer(saved.at("last_sequence")) == f.sequence - 1 &&
           saved.at("zero_count").is_number_integer() && integer(saved.at("zero_count")) > 0 &&
           integer(saved.at("zero_count")) == f.sequence - a.sequence - 1 &&
           saved.at("first_pm_sequence") == f.sequence && saved.at("first_pm_event_id") == f.event_id &&
           f.time >= integer(saved.at("last_source_time_ns"));
}
inline json lunch_checkpoint(const json &v) {
    try {
        if (v.at("drained") != true || !v.at("source_timeline").is_object())
            return nullptr;
        auto timeline = v.at("source_timeline");
        std::vector<std::string> symbols;
        for (auto &[s, t] : timeline.at("symbol_source_time_ns").items()) {
            (void)t;
            symbols.push_back(s);
        }
        auto identity = v.at("source_identity");
        SourceClock c(identity[0], integer(identity[1]), symbols);
        restore_clock(c, timeline);
        auto day = parse_day(v.at("day"));
        if (c.day != v.at("day").get<std::string>() || !c.maximum ||
            *c.maximum < day + 690 * MINUTE + 3 * NS || *c.maximum >= day + 780 * MINUTE)
            return nullptr;
        auto p = v.at("proof");
        auto f = fact(p.at("fact"));
        auto units = v.at("unit_contract").get<std::string>();
        if (p.at("quality") != "COMPLETE" || p.at("unit_contract") != units ||
            (units != native_units && units != precise_units) || p.at("source_identity") != identity ||
            f.generation != integer(identity[1]) || f.symbol != v.at("symbol").get<std::string>() ||
            f.time < day + 555 * MINUTE || f.time > day + 690 * MINUTE + 3 * NS || f.sequence < 0 ||
            v.at("last_sequence") != f.sequence || v.at("next_cursor") != v.at("expected_cursor"))
            return nullptr;
        auto last_gap = v.at("last_gap");
        if (!last_gap.is_null() && (!last_gap.is_object() || last_gap.at("source_identity") == identity &&
                                                                 (last_gap.at("at_ns").is_null() ||
                                                                  integer(last_gap.at("at_ns")) >= f.time)))
            return nullptr;
        json result = {{"schema", "l1-lunch-resume.v2"},
                       {"day", v.at("day")},
                       {"symbol", v.at("symbol")},
                       {"source_identity", identity},
                       {"unit_contract", units},
                       {"stopped_at_ns", v.at("stopped_at_ns")},
                       {"next_cursor", v.at("next_cursor")},
                       {"expected_first_sequence", f.sequence + 1},
                       {"noon_sha256", digest(p)},
                       {"source_timeline", timeline},
                       {"prior_gap_sha256", digest(last_gap)},
                       {"boot_id", v.at("environment").at("boot_id")},
                       {"owner_pid", v.at("environment").at("pid")},
                       {"owner_release", v.at("environment").at("release")},
                       {"consumed_at_ns", nullptr}};
        return result.dump().size() <= 8192 ? result : json(nullptr);
    } catch (const std::exception &) {
        return nullptr;
    }
}
inline json lunch_recover(const json &v) {
    auto value = v.at("value");
    if (!value.is_object())
        return json::array({nullptr, "NO_CHECKPOINT"});
    try {
        if (value.at("schema") != "l1-lunch-resume.v2" || !value.at("consumed_at_ns").is_null())
            return json::array({nullptr, "UNKNOWN_OR_CONSUMED_CHECKPOINT"});
        auto args = v;
        args["stopped_at_ns"] = value.at("stopped_at_ns");
        args["drained"] = true;
        args["last_sequence"] = v.at("proof").at("fact").at("sequence");
        args["source_timeline"] = value.at("source_timeline");
        auto rebuilt = lunch_checkpoint(args);
        if (rebuilt.is_null() || value.at("boot_id") != v.at("environment").at("boot_id"))
            return json::array({nullptr, "RESUME_PROOF_MISMATCH"});
        for (auto key : {"day", "symbol", "source_identity", "unit_contract", "next_cursor",
                         "expected_first_sequence", "noon_sha256", "prior_gap_sha256", "source_timeline"})
            if (value.at(key) != rebuilt.at(key))
                return json::array({nullptr, "RESUME_PROOF_MISMATCH"});
        return json::array({value, "VERIFIED_CLEAN_LUNCH_CHECKPOINT"});
    } catch (...) {
        return json::array({nullptr, "INVALID_CHECKPOINT"});
    }
}
} // namespace qmt::l1::wire

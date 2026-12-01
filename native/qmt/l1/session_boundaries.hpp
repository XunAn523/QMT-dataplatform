#pragma once
#include "l1/source_clock.hpp"
namespace qmt::l1 {
struct NoonAnchor {
    Fact fact;
    std::string session, units, quality, scope;
    Time identity_generation{};
};
struct SourceGap {
    std::string session;
    Time generation{};
    std::optional<Time> at;
};
struct AfternoonResult {
    std::optional<Fact> baseline;
    bool verified{};
    std::string reason, rule;
};
inline AfternoonResult afternoon(const std::string &symbol, const std::string &day,
                                 const std::string &session, Time generation, const std::string &units,
                                 const std::optional<Fact> &baseline, Time minute, bool explicit_cross,
                                 bool carry, const std::vector<Fact> &facts,
                                 const std::optional<NoonAnchor> &proof, const std::optional<SourceGap> &gap,
                                 bool zero_bridge) {
    auto pm = parse_day(day) + 780 * MINUTE;
    bool deferred = carry && baseline && baseline->time < pm && minute >= pm / MINUTE &&
                    minute < (pm + 120 * MINUTE) / MINUTE;
    AfternoonResult result{baseline, explicit_cross, {}, {}};
    if (explicit_cross || (minute != pm / MINUTE && !deferred))
        return result;
    if (carry && facts.empty())
        return result;
    auto fail = [&](const std::string &reason) {
        result.reason = reason;
        return result;
    };
    if (!proof || proof->session != session || proof->identity_generation != generation ||
        proof->quality != "COMPLETE" || proof->units != units)
        return fail("NO_MATCHING_COMPLETE_NOON_ANCHOR");
    const auto &anchor = proof->fact;
    if (anchor.symbol != symbol)
        return fail("ANCHOR_SYMBOL_MISMATCH");
    if (gap && gap->session == session && gap->generation == generation &&
        (!gap->at || *gap->at >= anchor.time))
        return fail("SOURCE_GAP_AFTER_ANCHOR");
    if (facts.empty())
        return fail("NO_FIRST_PM_FACT");
    const auto &first = *std::min_element(facts.begin(), facts.end(),
                                          [](auto &a, auto &b) { return a.sequence < b.sequence; });
    if (first.generation != anchor.generation || (first.sequence != anchor.sequence + 1 && !zero_bridge) ||
        first.volume < anchor.volume || first.amount < anchor.amount)
        return fail("NONADJACENT_OR_ROLLED_BACK_COUNTERS");
    auto noon = parse_day(day) + 690 * MINUTE;
    bool at_boundary = anchor.time >= noon && anchor.time <= noon + 3 * NS;
    bool unchanged =
        first.price == anchor.price && first.volume == anchor.volume && first.amount == anchor.amount;
    bool carried = carry && proof->scope == carry_scope && anchor.time >= parse_day(day) + 555 * MINUTE &&
                   anchor.time < noon;
    bool native = (units == native_units || units == precise_units) &&
                  ((anchor.time >= noon - MINUTE && anchor.time < noon) || carried);
    if (!at_boundary && !unchanged && !native)
        return fail("NO_PROVEN_DAILY_COUNTER_BOUNDARY");
    result.baseline = anchor;
    result.verified = true;
    result.rule = at_boundary ? "noon-tail"
                  : unchanged ? "unchanged-adjacent-snapshots"
                  : carried   ? "adjacent-carried-noon-native-daily-counters"
                              : "adjacent-final-am-native-daily-counters";
    return result;
}
// The SDK dispatcher supplies an admitted-prefix token. Wall time is not an
// eligibility input. Before finalization all accepted records must be drained.
class SessionSchedule {
  public:
    SourceClock clock;
    std::map<std::string, std::size_t> next;
    std::vector<Time> ends;
    Time accepted{}, processed{};
    bool closing{}, final_decided{}, cleaned{}, initialized{};
    std::size_t round_robin{};
    SessionSchedule(SourceClock source) : clock(std::move(source)), ends(labels(parse_day(clock.day))) {
        for (auto &[s, t] : clock.times) {
            (void)t;
            next[s] = 0;
        }
    }
    void admit(Time serial) {
        if (cleaned || final_decided || serial <= accepted)
            throw std::invalid_argument("admission closed or serial regressed");
        accepted = serial;
    }
    bool observe(const std::string &symbol, Time source, Time serial) {
        if (cleaned || final_decided)
            return false;
        if (serial <= processed || serial > accepted)
            throw std::invalid_argument("unadmitted source serial");
        // Consuming an admitted record drains the prefix even when its source
        // timestamp is unusable. Such records must not advance the source clock.
        processed = serial;
        if (!clock.times.contains(symbol) || source <= 0 || day_of(source) != clock.day)
            return false;
        if (!initialized) {
            auto position = static_cast<std::size_t>(
                std::find_if(ends.begin(), ends.end(), [&](Time end) { return end + 3 * NS >= source; }) -
                ends.begin());
            for (auto &[s, i] : next) {
                (void)s;
                i = std::max(i, position);
            }
            initialized = true;
        }
        auto changed = clock.observe(source, symbol, serial);
        closing = clock.closed();
        return changed;
    }
    std::vector<std::pair<std::string, Time>> due(std::size_t budget = 64, bool midday_ready = true,
                                                  bool close_ready = true) {
        std::vector<std::pair<std::string, Time>> result;
        if (cleaned || !clock.maximum || closing && processed < accepted)
            return result;
        const auto &symbols = clock.symbol_order;
        for (std::size_t n = 0; n < symbols.size() && result.size() < budget; ++n) {
            const auto &s = symbols[(round_robin + n) % symbols.size()];
            auto &i = next.at(s);
            while (i < ends.size() && result.size() < budget) {
                auto end = ends[i];
                auto own = clock.times.at(s);
                auto minute = local_minute(end);
                bool tail = minute == 690 || minute == 900;
                bool ready = (*clock.maximum >= end + 3 * NS) || (own && *own >= end && !tail);
                if (!ready || minute == 690 && !midday_ready || minute == 900 && !close_ready)
                    break;
                result.emplace_back(s, end);
                ++i;
            }
        }
        round_robin = (round_robin + 1) % symbols.size();
        final_decided =
            closing && close_ready && processed == accepted &&
            std::all_of(next.begin(), next.end(), [&](auto &item) { return item.second == ends.size(); });
        return result;
    }
};
} // namespace qmt::l1

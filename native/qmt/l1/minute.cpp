#include "l1/model.hpp"
#include <algorithm>

namespace qmt::l1 {
MinuteResult build_minute(const Window &w) {
    if (w.symbol.empty() || text_length(w.symbol) > 32 || trim_text(w.symbol) != w.symbol)
        throw std::invalid_argument("invalid symbol");
    if (!w.max_facts || w.facts.size() > w.max_facts)
        throw std::invalid_argument("fact capacity or shape is invalid");
    if (trim_text(w.units).empty())
        throw std::invalid_argument("unit contract is invalid");
    if (w.start <= 0 || w.end <= w.start || w.start % MINUTE || w.end % MINUTE)
        throw std::invalid_argument("invalid minute window");
    if (day_of(w.start) != w.day || day_of(w.end) != w.day)
        throw std::invalid_argument("window trading date differs");
    auto start = local_minute(w.start), end = local_minute(w.end);
    bool auction = end == 570 && start >= 555 && start < 570;
    bool regular =
        w.end - w.start == MINUTE && ((start >= 570 && end <= 690) || (start >= 780 && end <= 900));
    if (!auction && !regular)
        throw std::invalid_argument("window is outside supported sessions");
    if (w.midday_tail && (!regular || end != 690))
        throw std::invalid_argument("midday tail requires the final morning minute");
    if (w.closing != (end == 900))
        throw std::invalid_argument("15:00 requires the inclusive closing instant, other windows forbid it");
    if (w.facts.empty())
        return {{}, {"NO_L1_FACTS"}};
    if (auction && !w.auction_confirmed)
        return {{}, {"AUCTION_UNVERIFIED"}};
    std::map<std::string, Fact> unique;
    std::set<Time> sequences;
    for (const auto &f : w.facts) {
        validate_fact(f, w.symbol);
        if (!(f.time >= w.start && f.time < w.end) && !(w.closing && f.time == w.end) &&
            !(w.midday_tail && f.time >= w.end && f.time <= w.end + 3 * NS))
            throw std::invalid_argument("fact is outside minute window");
        if (auto prior = unique.find(f.event_id); prior != unique.end()) {
            if (prior->second != f)
                throw std::invalid_argument("conflicting event identity");
            continue;
        }
        if (!sequences.insert(f.sequence).second)
            throw std::invalid_argument("conflicting fact sequence");
        unique.emplace(f.event_id, f);
    }
    std::vector<Fact> ordered;
    for (auto &[id, f] : unique) {
        (void)id;
        ordered.push_back(f);
    }
    std::sort(ordered.begin(), ordered.end(), [](auto &a, auto &b) { return a.sequence < b.sequence; });
    auto generation = ordered.front().generation;
    for (auto &f : ordered)
        if (f.generation != generation)
            throw std::invalid_argument("fact generation differs");
    MinuteResult result;
    auto &r = result.reasons;
    if (!w.coverage)
        r.push_back("INPUT_GAP");
    for (std::size_t i = 1; i < ordered.size(); ++i)
        if (ordered[i - 1].time > ordered[i].time) {
            r.push_back("SOURCE_TIME_REORDERED");
            break;
        }
    if (unverified_units(w.units))
        r.push_back("UNIT_UNVERIFIED");
    if (!w.baseline)
        r.push_back("MISSING_BASELINE");
    else {
        const auto &b = *w.baseline;
        validate_fact(b, w.symbol);
        if (b.generation != generation)
            throw std::invalid_argument("baseline generation differs");
        if (b.time >= w.start || b.sequence >= ordered.front().sequence || day_of(b.time) != w.day)
            throw std::invalid_argument("baseline is not before the window in the same session");
        if (start >= 780 && local_minute(b.time) < 780 && !w.cross_session)
            r.push_back("CROSS_SESSION_BASELINE_UNVERIFIED");
        bool rollback = false, inconsistent = false;
        const Fact *previous = &b;
        for (const auto &f : ordered) {
            rollback |= previous->volume > f.volume || previous->amount > f.amount;
            inconsistent |= (previous->volume == f.volume) != (previous->amount == f.amount);
            previous = &f;
        }
        if (rollback)
            r.push_back("CUMULATIVE_ROLLBACK");
        if (w.units == precise_units)
            inconsistent = (b.volume == ordered.back().volume) != (b.amount == ordered.back().amount);
        if (inconsistent)
            r.push_back("CUMULATIVE_INCONSISTENT");
    }
    std::sort(ordered.begin(), ordered.end(),
              [](auto &a, auto &b) { return std::tie(a.time, a.sequence) < std::tie(b.time, b.sequence); });
    Bar b;
    b.symbol = w.symbol;
    b.day = w.day;
    b.label = w.end;
    b.generation = generation;
    b.units = w.units;
    if (r.empty() && w.baseline) {
        b.volume = ordered.back().volume.sub(w.baseline->volume, 128);
        b.amount = ordered.back().amount.sub(w.baseline->amount, 128);
    }
    bool flat = b.volume && b.amount && b.volume->zero() && b.amount->zero();
    b.open = flat ? ordered.back().price : ordered.front().price;
    b.high = b.low = b.open;
    b.close = ordered.back().price;
    if (!flat)
        for (auto &f : ordered) {
            if (f.price > b.high)
                b.high = f.price;
            if (f.price < b.low)
                b.low = f.price;
        }
    b.quality = r.empty() ? "COMPLETE" : "PARTIAL";
    result.bar = std::move(b);
    return result;
}
static void validate_bar(const Bar &b) {
    if (b.symbol.empty() || trim_text(b.symbol) != b.symbol)
        throw std::invalid_argument("symbol is invalid");
    try {
        parse_day(b.day);
    } catch (...) {
        throw std::invalid_argument("trading date is invalid");
    }
    if (b.label < 0 || b.label % MINUTE)
        throw std::invalid_argument("minute label is invalid");
    if (b.generation <= 0 || b.revision <= 0)
        throw std::invalid_argument("generation and revision must be positive integers");
    if (b.quality != "COMPLETE")
        throw std::invalid_argument("minute is not complete");
    if (b.source != "L1_SNAPSHOT" || (b.scope != observed_scope && b.scope != carry_scope))
        throw std::invalid_argument("unsupported minute lineage");
    if (b.scope == carry_scope && (!(b.open == b.high && b.high == b.low && b.low == b.close) || !b.volume ||
                                   !b.amount || !b.volume->zero() || !b.amount->zero()))
        throw std::invalid_argument("filled minute must have flat OHLC and zero quantities");
    if (trim_text(b.units).empty() || unverified_units(b.units))
        throw std::invalid_argument("unit contract is invalid");
    for (const auto *v : {&b.open, &b.high, &b.low, &b.close})
        validate_decimal(*v, true);
    if (b.high < std::max({b.open, b.low, b.close}) || b.low > std::min({b.open, b.high, b.close}))
        throw std::invalid_argument("OHLC is inconsistent");
    if (!b.volume || !b.amount)
        throw std::invalid_argument("minute value must be a finite Decimal");
    validate_decimal(*b.volume, false);
    validate_decimal(*b.amount, false);
}
Rollup build_rollup(Time start, int period, const std::vector<Bar> &history, const Bar &current,
                    bool auction) {
    if (start < 0 || start % MINUTE)
        throw std::invalid_argument("window start is invalid");
    if (period != 5 && period != 15 && period != 30 && period != 60)
        throw std::invalid_argument("period is unsupported");
    if (history.size() > static_cast<std::size_t>(period))
        throw std::invalid_argument("window input contract is invalid");
    validate_bar(current);
    if (day_of(start) != current.day)
        throw std::invalid_argument("window and trading date differ");
    int minute = local_minute(start), session = minute >= 570 && minute < 690   ? 570
                                                : minute >= 780 && minute < 900 ? 780
                                                                                : 0;
    if (!session || minute + period > (session == 570 ? 690 : 900) || (minute - session) % period)
        throw std::invalid_argument("window is not aligned within a continuous session");
    if (auction && minute != 570)
        throw std::invalid_argument("auction may only join the first morning window");
    std::vector<Time> expected;
    if (auction)
        expected.push_back(start);
    for (int i = 1; i <= period; ++i)
        expected.push_back(start + i * MINUTE);
    if (current.label != expected.back())
        throw std::invalid_argument("current minute is not at window end");
    std::map<Time, Bar> by_label;
    for (auto &b : history) {
        validate_bar(b);
        if (!b.committed)
            throw std::invalid_argument("historical minute is not committed");
        if (!by_label.emplace(b.label, b).second)
            throw std::invalid_argument("duplicate historical minute");
    }
    if (by_label.size() != expected.size() - 1)
        throw std::invalid_argument("historical minutes do not match the approved window");
    std::vector<Bar> ordered;
    for (std::size_t i = 0; i + 1 < expected.size(); ++i) {
        auto it = by_label.find(expected[i]);
        if (it == by_label.end())
            throw std::invalid_argument("historical minutes do not match the approved window");
        ordered.push_back(it->second);
    }
    ordered.push_back(current);
    Rollup out;
    out.start = start;
    out.period = period;
    out.child_labels = expected;
    out.bar = current;
    out.bar.open = ordered.front().open;
    out.bar.high = ordered.front().high;
    out.bar.low = ordered.front().low;
    out.bar.volume = Decimal("0");
    out.bar.amount = Decimal("0");
    out.bar.scope = observed_scope;
    for (auto &b : ordered) {
        if (std::tie(b.symbol, b.day, b.generation, b.units) !=
            std::tie(current.symbol, current.day, current.generation, current.units))
            throw std::invalid_argument("minute lineage or unit contract does not match");
        out.child_revisions.push_back(b.revision);
        out.bar.high = std::max(out.bar.high, b.high);
        out.bar.low = std::min(out.bar.low, b.low);
        out.bar.volume = out.bar.volume->add(*b.volume, 128);
        out.bar.amount = out.bar.amount->add(*b.amount, 128);
        if (b.scope == carry_scope)
            out.bar.scope = carry_scope;
    }
    return out;
}
std::vector<std::string> no_update_checks(const std::string &symbol, const std::optional<Fact> &baseline,
                                          const std::optional<Fact> &following, Time start, Time end,
                                          Time generation) {
    if (!baseline)
        return {"NO_BASELINE"};
    validate_fact(*baseline, symbol);
    if (!following)
        return {"NO_FOLLOWING_FACT"};
    validate_fact(*following, symbol);
    const auto &b = *baseline;
    const auto &f = *following;
    auto day = day_start(start);
    bool am = local_minute(start) < 720;
    Time opened = day + (am ? 570 : 780) * MINUTE, closed = day + (am ? 690 : 900) * MINUTE;
    std::vector<std::string> out;
    auto check = [&](bool ok, const char *reason) {
        if (!ok)
            out.emplace_back(reason);
    };
    check(b.generation == generation && f.generation == generation, "GENERATION_MISMATCH");
    check(f.sequence == b.sequence + 1, "FEED_SEQUENCE_NOT_ADJACENT");
    check(opened <= b.time && b.time < start && start < end && end <= closed, "BASELINE_OUTSIDE_SESSION");
    check(end <= f.time && f.time <= closed && f.time < end + MINUTE, "FOLLOWING_OUTSIDE_NEXT_MINUTE");
    check(b.price == f.price, "PRICE_CHANGED");
    check(b.volume == f.volume, "CUMULATIVE_VOLUME_CHANGED");
    check(b.amount == f.amount, "CUMULATIVE_AMOUNT_CHANGED");
    return out;
}
std::optional<Bar> carry_forward(const std::optional<Fact> &f, const std::string &symbol, Time start,
                                 Time end, Time generation, const std::string &units, Time revision) {
    if (!f || start <= 0 || start % MINUTE || end != start + MINUTE || generation <= 0)
        return {};
    try {
        validate_fact(*f, symbol);
    } catch (...) {
        return {};
    }
    int m = local_minute(start);
    if (!((570 <= m && m < 690) || (780 <= m && m < 900)) || day_of(f->time) != day_of(start) ||
        f->generation != generation || f->time >= start)
        return {};
    Bar b;
    b.symbol = symbol;
    b.day = day_of(start);
    b.generation = generation;
    b.label = end;
    b.open = b.high = b.low = b.close = f->price;
    b.volume = b.amount = Decimal("0");
    b.units = units;
    b.revision = revision;
    b.scope = carry_scope;
    return b;
}
} // namespace qmt::l1

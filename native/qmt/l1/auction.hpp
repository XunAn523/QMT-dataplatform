#pragma once
#include "l1/model.hpp"
#include <algorithm>
namespace qmt::l1 {
struct ZeroProof {
    std::string symbol, session, event_id, raw_hash, volume = "0", amount = "0";
    Time generation{}, sequence{}, time{}, received{};
    friend bool operator==(const ZeroProof &, const ZeroProof &) = default;
};
class Auction {
    void live() const {
        if (finished)
            throw std::invalid_argument("auction is already finalized");
    }
    static auto source_key(const Fact &f) { return std::pair{f.time, f.sequence}; }

  public:
    std::string symbol, day, units;
    Time generation{}, start{}, end{};
    bool observed{}, finished{}, explicit_gap{}, sequence_gap{}, counter_inconsistent{}, final_reasons_set{};
    std::optional<Decimal> baseline_volume, baseline_amount, high, low, traded_high, traded_low;
    std::optional<Fact> first, last, source_open, source_close, observed_zero, traded_open, traded_close,
        price_reference;
    std::optional<ZeroProof> zero_anchor, latest_zero;
    std::set<std::string> reasons, final_reasons;
    std::size_t count{}, trade_count{};
    Auction(std::string s, Time g, std::string d, Time from, Time to, std::string u,
            std::optional<Decimal> volume, std::optional<Decimal> amount, bool coverage, bool is_observed)
        : symbol(std::move(s)), day(std::move(d)), units(std::move(u)), generation(g), start(from), end(to),
          observed(is_observed), baseline_volume(std::move(volume)), baseline_amount(std::move(amount)) {
        try {
            auto base = parse_day(day);
            if (symbol.empty() || text_length(symbol) > 32 || trim_text(symbol) != symbol || g <= 0 ||
                from < base + 555 * MINUTE || from >= to || to != base + 570 * MINUTE ||
                trim_text(units).empty() || bool(baseline_volume) != bool(baseline_amount))
                throw std::invalid_argument("configuration");
            if (baseline_volume) {
                validate_decimal(*baseline_volume, false);
                validate_decimal(*baseline_amount, false);
            }
        } catch (...) {
            throw std::invalid_argument("invalid auction configuration");
        }
        if (!coverage)
            reasons.insert("INPUT_GAP");
        if (unverified_units(units))
            reasons.insert("UNIT_UNVERIFIED");
        if (!baseline_volume)
            reasons.insert("MISSING_BASELINE");
        if (observed && units != native_units && units != precise_units)
            throw std::invalid_argument("observed QMT auction requires native L1 units");
    }
    void gap() {
        live();
        reasons.insert("INPUT_GAP");
        if (observed)
            explicit_gap = true;
    }
    bool reference(const Fact &f) {
        live();
        validate_fact(f, symbol);
        if (f.generation != generation || day_of(f.time) != day || f.time >= start)
            throw std::invalid_argument("invalid auction price reference");
        if (price_reference) {
            if (f.sequence == price_reference->sequence && f != *price_reference)
                throw std::invalid_argument("conflicting price reference");
            if (source_key(f) <= source_key(*price_reference))
                return false;
        }
        price_reference = f;
        return true;
    }
    void validate_zero(const ZeroProof &p) const {
        if (p.symbol != symbol || p.generation != generation || p.sequence <= 0 || p.time < start ||
            p.time >= end || p.session.empty() || text_length(p.session) > 128 || p.event_id.empty() ||
            text_length(p.event_id) > 128 || p.raw_hash.size() != 64 ||
            p.raw_hash.find_first_not_of("0123456789abcdef") != std::string::npos || p.volume != "0" ||
            p.amount != "0")
            throw std::invalid_argument("invalid zero-counter proof");
    }
    bool zero(const ZeroProof &p) {
        live();
        validate_zero(p);
        if (latest_zero) {
            if (p.session != latest_zero->session)
                throw std::invalid_argument("zero-counter source session changed");
            if (p.sequence <= latest_zero->sequence) {
                if (p == *latest_zero)
                    return false;
                throw std::invalid_argument("conflicting or reordered zero-counter proof");
            }
        }
        auto price = source_close ? source_close : price_reference;
        if (!price) {
            if (latest_zero) {
                if (p.sequence != latest_zero->sequence + 1) {
                    sequence_gap = true;
                    reasons.insert("INPUT_GAP");
                }
                if (p.time < latest_zero->time)
                    reasons.insert("SOURCE_TIME_REORDERED");
            }
            if (!zero_anchor)
                zero_anchor = p;
        } else
            accept(Fact{symbol, p.event_id, p.time, p.sequence, generation, price->price, Decimal("0"),
                        Decimal("0")});
        latest_zero = p;
        return true;
    }
    bool accept(const Fact &f) {
        auto previous = last;
        if (observed && !previous && latest_zero) {
            if (f.sequence != latest_zero->sequence + 1) {
                sequence_gap = true;
                reasons.insert("INPUT_GAP");
            }
            if (f.time < latest_zero->time)
                reasons.insert("SOURCE_TIME_REORDERED");
        }
        live();
        try {
            validate_fact(f, symbol);
        } catch (...) {
            throw std::invalid_argument("invalid auction fact");
        }
        if (f.generation != generation || f.time < start || f.time >= end)
            throw std::invalid_argument("fact outside auction generation or window");
        if (last) {
            if (f.sequence == last->sequence) {
                if (f == *last)
                    return false;
                throw std::invalid_argument("conflicting auction identity");
            }
            if (f.sequence < last->sequence)
                throw std::invalid_argument("out-of-order auction sequence");
            if (f.sequence > last->sequence + 1)
                reasons.insert("INPUT_GAP");
            if (f.time < last->time)
                reasons.insert("SOURCE_TIME_REORDERED");
            if (f.volume < last->volume || f.amount < last->amount)
                reasons.insert("CUMULATIVE_REGRESSION");
        }
        if (!first)
            first = f;
        if (!source_open || source_key(f) < source_key(*source_open))
            source_open = f;
        if (!source_close || source_key(f) > source_key(*source_close))
            source_close = f;
        if (baseline_volume && (f.volume < *baseline_volume || f.amount < *baseline_amount))
            reasons.insert("CUMULATIVE_REGRESSION");
        high = high ? std::max(*high, f.price) : f.price;
        low = low ? std::min(*low, f.price) : f.price;
        last = f;
        ++count;
        if (observed) {
            if (!previous && f.volume.zero() && f.amount.zero())
                observed_zero = f;
            if (previous && f.sequence > previous->sequence + 1)
                sequence_gap = true;
            // The frozen observed-auction implementation performs these tests
            // in the default Decimal context (28), unlike final 128-digit sums.
            auto dv = f.volume.sub(previous ? previous->volume : Decimal("0"), 28),
                 da = f.amount.sub(previous ? previous->amount : Decimal("0"), 28);
            if ((dv > Decimal("0")) != (da > Decimal("0")))
                counter_inconsistent = true;
            if (dv > Decimal("0") && (units == precise_units ? da >= Decimal("0") : da > Decimal("0"))) {
                if (!traded_open || source_key(f) < source_key(*traded_open))
                    traded_open = f;
                if (!traded_close || source_key(f) > source_key(*traded_close))
                    traded_close = f;
                traded_high = traded_high ? std::max(*traded_high, f.price) : f.price;
                traded_low = traded_low ? std::min(*traded_low, f.price) : f.price;
                ++trade_count;
            }
        }
        return true;
    }
    std::optional<Bar> finish(bool confirmed) {
        if (finished)
            throw std::invalid_argument("invalid or repeated auction finalization");
        finished = true;
        if (!confirmed || !source_close)
            return {};
        auto quality = reasons;
        std::optional<Decimal> volume, amount;
        if (observed) {
            bool is_zero = last->volume.zero() && last->amount.zero();
            if (!trade_count && !is_zero)
                return {};
            if (observed_zero || zero_anchor) {
                quality.erase("MISSING_BASELINE");
                if (!explicit_gap && !sequence_gap)
                    quality.erase("INPUT_GAP");
            } else
                quality.insert("MISSING_BASELINE");
            bool inconsistent =
                units == precise_units ? (last->volume.zero() != last->amount.zero()) : counter_inconsistent;
            if (inconsistent)
                quality.insert("AUCTION_COUNTER_INCONSISTENT");
            if (quality.empty()) {
                volume = last->volume;
                amount = last->amount;
            }
            final_reasons = quality;
            final_reasons_set = true;
        } else {
            if (baseline_volume && (last->volume < *baseline_volume || last->amount < *baseline_amount))
                reasons.insert("CUMULATIVE_REGRESSION");
            quality = reasons;
            if (quality.empty()) {
                volume = last->volume.sub(*baseline_volume, 128);
                amount = last->amount.sub(*baseline_amount, 128);
            }
        }
        Bar b;
        b.symbol = symbol;
        b.day = day;
        b.label = end;
        b.generation = generation;
        b.units = units;
        b.volume = volume;
        b.amount = amount;
        b.quality = quality.empty() ? "COMPLETE" : "PARTIAL";
        if (observed) {
            b.open = trade_count ? traded_open->price : source_close->price;
            b.high = trade_count ? *traded_high : source_close->price;
            b.low = trade_count ? *traded_low : source_close->price;
            b.close = trade_count ? traded_close->price : source_close->price;
        } else {
            b.open = source_open->price;
            b.high = *high;
            b.low = *low;
            b.close = source_close->price;
        }
        return b;
    }
    void validate_summary() const {
        auto fail = []() { throw std::invalid_argument("invalid auction checkpoint"); };
        if (!count) {
            if (first || last || source_open || source_close || high || low)
                fail();
        } else {
            if (!first || !last || !source_open || !source_close || !high || !low)
                fail();
            validate_decimal(*high, true);
            validate_decimal(*low, true);
            for (auto *f : {&*first, &*last, &*source_open, &*source_close}) {
                validate_fact(*f, symbol);
                if (f->generation != generation || f->time < start || f->time >= end ||
                    f->sequence < first->sequence || f->sequence > last->sequence || f->price > *high ||
                    f->price < *low || source_key(*f) < source_key(*source_open) ||
                    source_key(*f) > source_key(*source_close))
                    fail();
            }
            if (count > static_cast<std::size_t>(last->sequence - first->sequence + 1) ||
                (count < static_cast<std::size_t>(last->sequence - first->sequence + 1) &&
                 !reasons.contains("INPUT_GAP")) ||
                *low > *high)
                fail();
            if (count == 1 &&
                (*first != *last || *first != *source_open || *first != *source_close || *high != *low))
                fail();
        }
        if (observed) {
            if ((explicit_gap || sequence_gap) && !reasons.contains("INPUT_GAP"))
                fail();
            if (observed_zero && (!first || *observed_zero != *first || !observed_zero->volume.zero() ||
                                  !observed_zero->amount.zero()))
                fail();
            for (auto *f : {traded_open ? &*traded_open : nullptr, traded_close ? &*traded_close : nullptr,
                            observed_zero ? &*observed_zero : nullptr})
                if (f) {
                    validate_fact(*f, symbol);
                    if (f->generation != generation || !first || f->time < start || f->time >= end ||
                        f->sequence < first->sequence || f->sequence > last->sequence)
                        fail();
                }
            if (trade_count > count - (observed_zero ? 1 : 0))
                fail();
            if (!trade_count) {
                if (traded_open || traded_close || traded_high || traded_low)
                    fail();
            } else {
                if (!traded_open || !traded_close || !traded_high || !traded_low)
                    fail();
                validate_decimal(*traded_high, true);
                validate_decimal(*traded_low, true);
                if (source_key(*traded_open) > source_key(*traded_close) || *traded_high > *high ||
                    *traded_low < *low || *traded_low > *traded_high ||
                    *traded_high < std::max(traded_open->price, traded_close->price) ||
                    *traded_low > std::min(traded_open->price, traded_close->price))
                    fail();
                for (auto *f : {&*traded_open, &*traded_close})
                    if (f->volume <= Decimal("0") ||
                        (units == precise_units ? f->amount < Decimal("0") : f->amount <= Decimal("0")))
                        fail();
                if (trade_count == 1 && (*traded_open != *traded_close || *traded_high != *traded_low))
                    fail();
            }
            if (zero_anchor) {
                validate_zero(*zero_anchor);
                if (first && (zero_anchor->sequence >= first->sequence || zero_anchor->time > first->time))
                    fail();
            }
            if (latest_zero) {
                validate_zero(*latest_zero);
                if (zero_anchor && (latest_zero->session != zero_anchor->session ||
                                    latest_zero->sequence < zero_anchor->sequence))
                    fail();
                if (last && (latest_zero->sequence > last->sequence ||
                             (latest_zero->sequence == last->sequence &&
                              (latest_zero->event_id != last->event_id || latest_zero->time != last->time ||
                               !last->volume.zero() || !last->amount.zero()))))
                    fail();
            } else if (zero_anchor)
                fail();
        }
    }
};
} // namespace qmt::l1

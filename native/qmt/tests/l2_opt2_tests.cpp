#include "adapters/qmt/l2_json.hpp"
#include <future>
#include <iostream>
#include <limits>

namespace {
using namespace qmt::l2;
unsigned checks{};
void check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
    ++checks;
}

struct Clock final : PublicOutputObserver {
    std::uint64_t counter{}, formed{};
    std::uint64_t now() noexcept override { return ++counter; }
    void candidate(const PublicBook& book) noexcept override { formed = book.formed_ticks; }
};

Policy policy() {
    Policy p;
    p.symbols = {"600000.SH"};
    p.v2 = p.quantity_compatible = p.units_verified = p.snapshot_verified = p.semantics_verified = true;
    p.snapshot_profile = aligned_profile;
    p.scales[Feed::Quote] = 100;
    p.grids.emplace(p.symbols.front(), PriceGrid("0.01"));
    return p;
}

Input quote(int sequence, int feed) {
    Input in;
    in.source = "qmt"; in.session = "test"; in.symbol = "600000.SH"; in.exchange = "SSE";
    in.event_id = in.payload_hash = std::to_string(sequence);
    in.generation = 1; in.sequence = sequence; in.feed_sequence = feed;
    in.feed = Feed::Quote; in.received = 1000 + sequence;
    auto& event = in.event.emplace();
    event.kind = "quote"; event.time = 100 + sequence;
    event.bids = {{10.25, 0.29}, {10.24, 0.15}};
    event.asks = {{10.26, 0.30}};
    return in;
}

void check_numeric_order() {
    constexpr auto bound = std::int64_t{1} << 53;
    const double hi = static_cast<double>(bound);
    const auto lower = std::nextafter(hi, 0.0);
    const auto upper = std::nextafter(hi, std::numeric_limits<double>::infinity());
    const auto tiny = std::numeric_limits<double>::denorm_min();
    for (std::int64_t n : {-bound, 1-bound, std::int64_t{-1}, std::int64_t{0}, std::int64_t{1}, bound-1, bound}) {
        for (double d : {-upper, -hi, -lower, -0.5, -tiny, -0.0, 0.0, tiny, 0.5, lower, hi, upper}) {
            Number x(n), y(d);
            const auto exact = static_cast<double>(n);
            check((x < y) == (exact < d) && (y < x) == (d < exact) && (x == y) == (exact == d),
                  "mixed order lost precision");
        }
    }
    check(Number(bound+1) > Number(hi) && Number(-bound-1) < Number(-hi), "outside exact interval");
    check(Number(bound+1) < Number(upper) && Number(-bound-1) > Number(-upper), "adjacent binary64");
    check(Number::integer(Big(1)<<80) > Number(hi), "wide comparison");
    Number nan(std::numeric_limits<double>::quiet_NaN());
    check(!(nan == nan) && !(nan < Number(0)) && !(Number(0) < nan), "NaN comparison");
}

void check_rejection() {
    for (bool units : {true, false}) {
        Engine engine(policy());
        auto in = quote(1, 1);
        if (units) in.event->asks.front().quantity = 0.001;
        else in.event->asks.front().price = 10.261;
        const auto original = wire::event(*in.event);
        auto out = engine.apply(in);
        check(wire::event(*in.event) == original, "failed conversion changed input");
        check(out && out->reasons.contains(units ? "quantity_contract_invalid" : "price_grid_invalid") &&
              out->reasons.contains("increment_contract_unverified"), "wrong conversion failure");
        check(engine.states().begin()->second.history_floor == in.event->time, "lost rejection floor");
        check(engine.apply(quote(2, 2))->quality == "COMPLETE", "recovery quote");
    }
}

void check_ownership() {
    Clock clock;
    clock.detailed = true;
    Lane lane(policy(), {}, 0, "epoch", true, true);
    lane.set_observer(&clock);
    const auto in = quote(1, 1);
    const auto frozen = wire::event(*in.event);
    std::vector<Snapshot> archive;
    const auto first = lane.ingest(in, in.received, "ok", &archive);
    check(first.outputs.size() == 1 && archive.size() == 1, "first projection");
    const auto& pub = first.outputs.front();
    check(clock.applied < clock.formed && clock.formed == pub.formed_ticks && clock.formed < clock.cached,
          "observer ordering");
    check(wire::event(*in.event) == frozen && pub.book.bids[0].quantity == Number(29),
          "source must be immutable");
    check(archive[0].bids.size() == 10 && archive[0].asks.size() == 10 &&
          archive[0].bids[9].price.floating() && archive[0].bids[9].price == Number(0) &&
          pub.book.bids.size() == 2 && pub.book.asks.size() == 1, "internal padding / public trim");
    const auto first_public = wire::result(first);
    const auto first_internal = wire::snapshot(archive.front());
    const auto first_stamp = pub.formed_ticks;
    // Simulate an archive reader retaining its original Work across later
    // gap diagnostics, cache replacement, eviction and lane teardown.
    std::promise<void> release;
    auto read = std::async(std::launch::async, [&, gate=release.get_future()] {
        gate.wait();
        return wire::result(first) == first_public && wire::snapshot(archive.front()) == first_internal &&
               pub.formed_ticks == first_stamp;
    });
    release.set_value();
    std::vector<Snapshot> later;
    auto next = quote(2, 3);
    auto gap = lane.ingest(next, next.received, "ok", &later);
    check(gap.outputs.size() == 2 && gap.outputs.front().diagnostics.contains("L2_FEED_SEQUENCE_GAP") &&
          gap.outputs.front().book.book_sequence == pub.book.book_sequence &&
          gap.outputs.back().book.trigger_id == next.event_id, "gap must precede replacement");
    check(lane.ingest(next, next.received, "ok", &later).outputs.empty() && later.size() == 1,
          "duplicate must not emit");
    auto new_epoch = quote(3, 1);
    new_epoch.generation = 2;
    new_epoch.session = "replacement";
    lane.ingest(new_epoch, new_epoch.received, "ok", &later);
    lane.clear();
    check(read.get() && wire::result(first) == first_public && wire::snapshot(archive[0]) == first_internal &&
          first_stamp == pub.formed_ticks, "past outputs aliased mutable state");

    Lane no_base(policy(), {}, 0, "epoch", true, true);
    auto order = quote(1, 1);
    order.feed = Feed::Order;
    auto& e = order.event.emplace();
    e.kind="order"; e.time=100; e.order_id="B"; e.direction=1; e.order_type=1; e.price=10; e.quantity=1;
    std::vector<Snapshot> internal;
    auto silent = no_base.ingest(order, order.received, "ok", &internal);
    check(silent.outputs.empty() && silent.outcome == "valid_no_output" && internal.size() == 1 &&
          internal[0].reasons.contains("baseline_quote_required"), "internal snapshot lost on suppression");
    auto recovery = quote(2, 1);
    auto out = no_base.ingest(recovery, recovery.received);
    check(out.outputs.size() == 1 && out.outputs[0].book.bids.size() == 2, "no fitted target");
}
}

int main() try {
    check_numeric_order();
    check_rejection();
    check_ownership();
    std::cout << "OPT2 ownership and numeric checks PASS " << checks << '\n';
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

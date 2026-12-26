// Offline copy/allocation accounting only. Both frozen and candidate cores
// are compiled separately with this driver. No instrumented code is linked
// into the application, its DLLs, or the independent consumer.
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <new>
#include <type_traits>

namespace qmt::l2 { struct Event; struct Snapshot; struct PublicBook; struct Delta; }
namespace opt2 {
using Count = std::uint64_t;
struct Item {
    Count copies{}, moves{}, bytes{}, peak{};
};
struct Phase {
    Count inputs{}, outputs{}, allocations{}, allocated_bytes{}, peak_bytes{};
    std::array<Item, 4> item{};
};
// This diagnostic deliberately runs the four lane owners serially on the
// invoking thread. Only the actual worker calls turn accounting on.
constinit Phase phases[2]{};
constinit Phase* active{};
constinit Count live_bytes{};
constinit std::array<Count, 4> live{};
template<class T> std::size_t payload(const T& value) noexcept;

template<class T> struct Watch {
    static constexpr std::size_t index =
        std::is_same_v<T, qmt::l2::Event> ? 0 :
        std::is_same_v<T, qmt::l2::Snapshot> ? 1 :
        std::is_same_v<T, qmt::l2::PublicBook> ? 2 : 3;
    static void created() noexcept {
        auto n = ++live[index];
        if (active) active->item[index].peak = std::max(n, active->item[index].peak);
    }
    static void copied(const Watch& source) noexcept {
        if (active) {
            ++active->item[index].copies;
            active->item[index].bytes += payload(static_cast<const T&>(source));
        }
    }
    static void moved() noexcept { if (active) ++active->item[index].moves; }
    Watch() noexcept { created(); }
    Watch(const Watch& source) noexcept { created(); copied(source); }
    Watch(Watch&&) noexcept { created(); moved(); }
    Watch& operator=(const Watch& source) noexcept {
        if (this != &source) copied(source);
        return *this;
    }
    Watch& operator=(Watch&& source) noexcept {
        if (this != &source) moved();
        return *this;
    }
    ~Watch() { --live[index]; }
};

// Requested bytes exclude the instrumentation prefix, padding and heap
// metadata. A block freed outside the measured call still reduces live bytes.
struct alignas(std::max_align_t) Header { void* raw; std::size_t measured; };
void* allocate(std::size_t n, std::size_t alignment) {
    alignment = std::max(alignment, alignof(Header));
    const auto amount = std::max(n, std::size_t{1});
    if (alignment > SIZE_MAX - sizeof(Header) || amount > SIZE_MAX - sizeof(Header) - alignment)
        throw std::bad_alloc();
    auto space = amount + alignment;
    auto* raw = std::malloc(space + sizeof(Header));
    if (!raw) throw std::bad_alloc();
    void* address = static_cast<std::byte*>(raw) + sizeof(Header);
    if (!std::align(alignment, amount, address, space)) {
        std::free(raw);
        throw std::bad_alloc();
    }
    ::new(static_cast<std::byte*>(address) - sizeof(Header)) Header{raw, active ? n : 0};
    if (active) {
        ++active->allocations;
        active->allocated_bytes += n;
        live_bytes += n;
        active->peak_bytes = std::max(active->peak_bytes, live_bytes);
    }
    return address;
}
void release(void* address) noexcept {
    if (!address) return;
    auto* header = reinterpret_cast<Header*>(static_cast<std::byte*>(address) - sizeof(Header));
    live_bytes -= header->measured;
    std::free(header->raw);
}
}

void* operator new(std::size_t n) { return opt2::allocate(n, __STDCPP_DEFAULT_NEW_ALIGNMENT__); }
void* operator new[](std::size_t n) { return ::operator new(n); }
void* operator new(std::size_t n, std::align_val_t a) { return opt2::allocate(n, static_cast<std::size_t>(a)); }
void* operator new[](std::size_t n, std::align_val_t a) { return ::operator new(n, a); }
void operator delete(void* p) noexcept { opt2::release(p); }
void operator delete[](void* p) noexcept { opt2::release(p); }
void operator delete(void* p, std::size_t) noexcept { opt2::release(p); }
void operator delete[](void* p, std::size_t) noexcept { opt2::release(p); }
void operator delete(void* p, std::align_val_t) noexcept { opt2::release(p); }
void operator delete[](void* p, std::align_val_t) noexcept { opt2::release(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { opt2::release(p); }
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept { opt2::release(p); }

// Generated include roots contain the full L2 implementation and two
// private headers with empty Watch bases. Do not link the normal qmt_l2.
#include "platform/pace.hpp"
#include "l2/engine.cpp"
#include <iostream>

namespace opt2 {
using namespace qmt::l2;
using qmt::platform::J;
using qmt::platform::require;
static_assert(std::is_base_of_v<Watch<Event>, Event> && std::is_base_of_v<Watch<Snapshot>, Snapshot> &&
              std::is_base_of_v<Watch<PublicBook>, PublicBook> && std::is_base_of_v<Watch<Delta>, Delta>);

// Logical payload v1: UTF-8 bytes without terminators, used Level slots,
// and map key/value contents, excluding capacity and node overhead. Number
// copies its handle, never the immutable wide integer's pointed-to digits.
// A PublicBook's Snapshot and a Delta's Event have their own hooks.
template<class T> std::size_t payload(const T& v) noexcept {
    auto maybe = [](const std::optional<std::string>& s) { return s ? s->size() : 0; };
    auto strings = [](const std::set<std::string>& set) {
        std::size_t n = 0;
        for (const auto& s : set) n += s.size();
        return n;
    };
    if constexpr (std::is_same_v<T, Event>) {
        return v.kind.size() + maybe(v.order_id) + maybe(v.buy_id) + maybe(v.sell_id) +
               (v.bids.size() + v.asks.size()) * sizeof(Level);
    } else if constexpr (std::is_same_v<T, Snapshot>) {
        return v.source.size() + v.session.size() + v.symbol.size() + v.exchange.size() +
               v.revision.size() + v.quality_state.size() + v.quality.size() + v.phase.size() +
               v.trigger_feed.size() + v.trigger_id.size() + maybe(v.reason) + strings(v.reasons) +
               v.feed_sequences.size() * (sizeof(Feed) + sizeof(Sequence)) +
               (v.bids.size() + v.asks.size()) * sizeof(Level);
    } else if constexpr (std::is_same_v<T, PublicBook>) {
        return v.quality.size() + v.epoch.size() + v.policy_hash.size() + strings(v.reasons) +
               strings(v.diagnostics);
    } else {
        static_assert(std::is_same_v<T, Delta>);
        std::size_t n = 0;
        for (const auto& [id, order] : v.before)
            n += id.size() + (order ? order->side.size() + 2 * sizeof(Number) : 0);
        return n;
    }
}

struct Scope {
    explicit Scope(Phase& phase) {
        active = &phase;
        active->peak_bytes = std::max(active->peak_bytes, live_bytes);
        for (std::size_t i = 0; i < live.size(); ++i)
            active->item[i].peak = std::max(active->item[i].peak, live[i]);
    }
    ~Scope() { active = nullptr; }
};
struct Result {
    LaneResult result;
    std::vector<Snapshot> internal;
};
J report(const Phase& phase) {
    constexpr const char* names[]{"Event", "Snapshot", "PublicBook", "Delta"};
    J objects;
    Count bytes = 0;
    for (std::size_t i = 0; i < phase.item.size(); ++i) {
        const auto& v = phase.item[i];
        bytes += v.bytes;
        objects[names[i]] = {{"copies", v.copies}, {"moves", v.moves},
                             {"logical_bytes", v.bytes}, {"live_objects_peak", v.peak}};
    }
    require(phase.inputs && phase.outputs && phase.allocations && bytes, "empty diagnostic counters");
    return {{"inputs", phase.inputs}, {"outputs", phase.outputs}, {"objects", objects},
            {"logical_bytes", bytes}, {"bytes_per_input", double(bytes) / phase.inputs},
            {"bytes_per_1000_inputs", 1000.0 * bytes / phase.inputs},
            {"bytes_per_output", double(bytes) / phase.outputs},
            {"new_calls", phase.allocations}, {"new_bytes", phase.allocated_bytes},
            {"worker_live_bytes_peak", phase.peak_bytes}};
}

J inspect(const qmt::platform::Tape& tape) {
    require(tape.l2_count == 4550 && tape.l1_count == 400 && tape.barriers == 3 &&
            tape.digest == "3a7eb07192009efc3ff06440102e8c287b3f442aca43925dc7bed2737dddecc8",
            "wrong expanded fixture");
    const auto& config = tape.configuration;
    const auto policy = wire::policy(config.at("policy"));
    const auto limits = wire::limits(config.at("limits"));
    const auto epoch = config.at("book_epoch").get<std::string>();
    Lane planner(policy, limits, tape.start, epoch);
    std::array<std::unique_ptr<Lane>, 4> lanes;
    for (auto& lane : lanes) lane = std::make_unique<Lane>(policy, limits, tape.start, epoch);
    std::map<std::string, std::size_t> route;
    for (std::size_t i = 0; i < policy.symbols.size(); ++i)
        route.emplace(policy.symbols[i], i % lanes.size());
    std::vector<Result> results(tape.l2_count);
    std::size_t index = 0;
    for (const auto& entry : tape.events) {
        auto* in = std::get_if<Input>(&entry);
        if (!in) continue;
        auto& w = results.at(index);
        AdmissionPlan plan;
        w.result = planner.ingest(*in, in->received, "ok", nullptr, &plan);
        auto& lane = *lanes[route.at(in->symbol)];
        auto& phase = phases[index < 1050 ? 0 : 1];
        {
            Scope capture(phase);
            for (const auto& g : plan.gaps) {
                auto extra = lane.gap(g.symbol, g.reason, g.now, g.publish);
                w.result.outputs.insert(w.result.outputs.end(), extra.outputs.begin(), extra.outputs.end());
            }
            if (plan.excluded) lane.engine().observe_excluded(*in);
            if (plan.fit) lane.finish_fit(*in, w.result, &w.internal);
        }
        require(w.result.outputs.size() == 1 && w.internal.size() == 1, "missing diagnostic output");
        ++phase.inputs;
        phase.outputs += w.result.outputs.size();
        ++index;
    }
    require(index == 4550 && phases[1].inputs == 3500, "incomplete diagnostic replay");
    // Deferred readback also detects mutation of earlier Work storage.
    std::string fingerprints;
    for (const auto& w : results) {
        const J row = J::array({wire::snapshot(w.internal.front()), wire::result(w.result)});
        fingerprints += qmt::platform::sha256(row.dump());
    }
    for (const auto& lane : lanes)
        fingerprints += qmt::platform::sha256(wire::state(*lane).dump());
    return {{"status", "PASS"}, {"schema", "qmt.opt2.copy.v1"}, {"l2_source_sha256", QMT_OPT2_L2_SHA},
            {"tape_sha256", tape.digest}, {"result_sha256", qmt::platform::sha256(fingerprints)},
            {"scope", "four serial shard owners, worker calls only, no latency measurement"},
            {"sizeof_level", sizeof(Level)}, {"sizeof_sequence", sizeof(Sequence)},
            {"warmup", report(phases[0])}, {"measured", report(phases[1])}};
}
}

int main(int argc, char** argv) try {
    using namespace qmt::platform;
    require(argc == 3, "usage: qmt-l2-copy-{reference,candidate} replay.jsonl mock-config.json");
    auto tape = load_tape(argv[1], read_json(argv[2]));
    extend_quotes(tape, 350);
    std::cout << opt2::inspect(tape).dump(2) << '\n';
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

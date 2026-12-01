#include "l1/publication.hpp"
#include "l1/session_boundaries.hpp"
#include <iostream>
using namespace qmt::l1;
static void require(bool ok, const char *message) {
    if (!ok)
        throw std::runtime_error(message);
}
template <class F> static void rejects(F f) {
    bool rejected = false;
    try {
        f();
    } catch (const std::exception &) {
        rejected = true;
    }
    require(rejected, "expected rejection");
}
int main() {
    try {
        CommitBarrier barrier;
        barrier.begin(1);
        rejects([&] { barrier.finish(); });
        rejects([&] { barrier.reserve_ack(1); });
        rejects([&] { barrier.wal_ack(2); });
        require(barrier.phase() == PendingPhase::wal_pending, "bad ACK must not advance");
        barrier.wal_ack(1);
        rejects([&] { barrier.finish(); });
        barrier.reserve_ack(1);
        barrier.finish();
        auto day = parse_day("2026-11-30");
        SourceClock clock("sdk", 1, {"A", "B"}, "2026-11-30");
        SessionSchedule schedule(clock);
        schedule.admit(1);
        schedule.observe("A", day + 570 * MINUTE + 2 * NS, 1);
        auto before = schedule.due();
        require(before.size() == 1 && before[0].first == "A", "own source instant only");
        schedule.admit(2);
        schedule.observe("B", day + 570 * MINUTE + 3 * NS, 2);
        auto after = schedule.due();
        require(after.size() == 1 && after[0].first == "B", "cross-stock source seals stopped stock");
        schedule.admit(4);
        schedule.observe("A", day + 900 * MINUTE + 3 * NS, 3);
        require(schedule.due(1000).empty(), "close must drain accepted prefix");
        schedule.observe("B", day + 900 * MINUTE, 4);
        auto remaining = schedule.due(1000);
        require(remaining.size() == 480 && schedule.final_decided, "all minute cursors close after prefix");
        require(!schedule.observe("A", day + 900 * MINUTE, 5), "late post-final input frozen");
        require(schedule.due().empty(), "no repeat finalization");
        for (auto invalid_source : {Time{0}, day - MINUTE}) {
            SessionSchedule invalid_tail(clock);
            invalid_tail.admit(2);
            invalid_tail.observe("A", day + 900 * MINUTE + 3 * NS, 1);
            require(invalid_tail.due(1000).empty(), "close waits for invalid tail to be consumed");
            auto maximum = invalid_tail.clock.maximum;
            rejects([&] { invalid_tail.observe("B", invalid_source, 3); });
            require(invalid_tail.processed == 1, "unadmitted record cannot drain prefix");
            require(!invalid_tail.observe("B", invalid_source, 2), "invalid source must be ignored");
            require(invalid_tail.processed == 2 && invalid_tail.clock.maximum == maximum,
                    "invalid source drains prefix without moving source clock");
            require(invalid_tail.due(1000).size() == 2 && invalid_tail.final_decided,
                    "invalid final record cannot block close");
        }
        auto d = Decimal("12345678901234567890.123456789012345678");
        require(d.add(Decimal("0.000000000000000001"), 128).str() ==
                    "12345678901234567890.123456789012345679",
                "128 digit amount");
        std::cout << "L1 pending ACK, source sealing, closing prefix and Decimal contracts PASS\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}

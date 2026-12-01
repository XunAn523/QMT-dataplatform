#pragma once
#include "l2/number.hpp"
#include <deque>
#include <list>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace qmt::l2 {
using Time = std::int64_t;
// Source envelopes use uint64 identities. A wider accumulator preserves the
// Python sum of several feed cursors without wrapping the published sequence.
using Sequence = boost::multiprecision::int128_t;
enum class Feed { Quote, Order, Transaction, L1 };
inline std::string feed_name(Feed f) { return f == Feed::Quote ? "l2_quote" : f == Feed::Order ? "l2_order" : f == Feed::Transaction ? "l2_transaction" : "l1_tick"; }
struct Level { Number price, quantity; };
struct Event {
    Time time{};
    std::string kind;
    std::vector<Level> bids, asks;
    std::optional<std::string> order_id, buy_id, sell_id;
    std::optional<int> direction, order_type, trade_flag, trade_type;
    std::optional<Number> price, quantity;
};
struct Input {
    std::string source, session, symbol, exchange, revision, event_id, payload_hash;
    Sequence generation{}, sequence{}, feed_sequence{};
    Time received{};
    Feed feed{};
    std::optional<Event> event;
    std::optional<Time> legacy_update_time;
};
struct Order { std::string side; Number price, remaining; };
// Stable insertion order matters to Python float accumulation during snapshot
// reconciliation. An unordered index makes lookups O(1); no per-step order scan.
class Orders {
    using Entries = std::list<std::pair<std::string, Order>>;
    Entries entries_;
    std::unordered_map<std::string, Entries::iterator> index_;
public:
    Orders() = default;
    Orders(const Orders& other) { for (const auto& [key, value] : other.entries_) set(key, value); }
    Orders& operator=(const Orders& other) { if (this != &other) { clear(); for (const auto& [k,v] : other.entries_) set(k,v); } return *this; }
    Orders(Orders&&) = default;
    Orders& operator=(Orders&&) = default;
    Order* get(const std::string& key) { auto i=index_.find(key); return i==index_.end()?nullptr:&i->second->second; }
    const Order* get(const std::string& key) const { auto i=index_.find(key); return i==index_.end()?nullptr:&i->second->second; }
    void set(const std::string& key, const Order& value) { if(auto* p=get(key)) *p=value; else { entries_.emplace_back(key,value); index_[key]=std::prev(entries_.end()); } }
    void erase(const std::string& key) { auto i=index_.find(key); if(i!=index_.end()) { entries_.erase(i->second); index_.erase(i); } }
    void clear() { index_.clear(); entries_.clear(); }
    std::size_t size() const { return entries_.size(); }
    const Entries& entries() const { return entries_; }
};
using Book = std::map<Number, Number>;
struct Delta {
    Event event;
    Sequence sequence{};
    std::map<std::string, std::optional<Order>> before;
    Time received{};
    std::size_t logical_bytes{};
};
struct State {
    std::string source, session, symbol, exchange, revision;
    Sequence generation{};
    Book bids, asks;
    Orders orders;
    Sequence last_sequence{}, lineage_start{}, lineage_end{}, book_sequence{};
    std::map<Feed,Sequence> feed_sequences;
    std::map<Feed,Time> feed_times;
    bool baseline{}, calibrated{};
    std::string quality_state="WARMING", trigger_feed, trigger_id;
    std::optional<std::string> reason;
    std::set<std::string> reasons;
    Time last_time{}, received{}, snapshot_time{}, history_floor{}, applied_time{}, applied_received{};
    std::deque<Delta> recent;
    std::size_t recent_bytes{};
};
struct Policy {
    std::vector<std::string> symbols;
    std::unordered_set<std::string> scope;
    bool v2{}, units_verified{}, quantity_compatible{}, semantics_verified{}, snapshot_verified{}, working{};
    std::optional<std::string> snapshot_profile;
    std::string origin="UNVERIFIED", sha256, execution_sha256;
    std::map<std::string, PriceGrid> grids;
    std::map<Feed,int> scales;
    bool can_increment(const std::string& symbol) const;
    std::set<std::string> reasons(const std::string& symbol) const;
};
struct Limits {
    std::size_t depth=10, symbols=100000, generations=1, levels=4096, orders=100000, recent_events=1024, recent_bytes=262144;
    Time recent_window=2000000000;
};
struct Snapshot {
    std::string source, session, symbol, exchange, revision, quality_state, quality, phase, trigger_feed, trigger_id;
    std::optional<std::string> reason;
    std::set<std::string> reasons;
    Sequence generation{}, sequence{}, book_sequence{}, lineage_start{}, lineage_end{};
    std::size_t depth{};
    Time trigger_time{}, trigger_received{}, applied_time{}, applied_received{};
    bool calibrated{};
    std::map<Feed,Sequence> feed_sequences;
    std::vector<Level> bids, asks;
};
inline constexpr const char* aligned_profile="event-time-inclusive/same-quantity-unit-v1";
inline constexpr const char* working_profile="event-time-quote-priority/v1";
} // namespace qmt::l2

#pragma once
#include "l2/model.hpp"

namespace qmt::l2 {
std::string market_phase(Time time);
std::string event_repr(const Event& event);
std::string order_repr(const Order& order);
std::size_t logical_delta_bytes(const Event& event, const std::map<std::string,std::optional<Order>>& before);
class Engine {
public:
    using Key = std::tuple<std::string,std::string,Sequence>;
    Engine(Policy policy, Limits limits={});
    std::optional<Snapshot> apply(const Input& input);
    void invalidate(const std::vector<std::string>& symbols,const std::string& reason);
    void observe_excluded(const Input& input);
    std::vector<Snapshot> gap(const Input& input,Sequence end,const std::string& reason,bool all_symbols=false);
    bool seed_sequence(const std::string& symbol,const std::string& session,Sequence generation,Sequence sequence);
    bool live_baseline(const Input& input) const;
    Snapshot snapshot(const State& state) const;
    const std::map<Key,State>& states() const { return states_; }
    const Policy& policy() const { return policy_; }
    const Limits& limits() const { return limits_; }
    const auto& sequence_floors() const { return floors_; }
    std::size_t evictions() const { return evictions_; }
    void reset();
private:
    Policy policy_;
    Limits limits_;
    std::map<Key,State> states_;
    std::map<std::pair<std::string,std::string>,std::set<Sequence>> generations_;
    std::map<std::string,std::tuple<std::string,Sequence,Sequence>> floors_;
    std::unordered_map<std::string,std::set<std::string>> policy_reasons_;
    std::size_t evictions_{};
    static void degrade(State& state,const std::string& reason,const std::string& quality="PARTIAL");
    static void applied(State& state,Time time,Time received,bool quote);
    // Mutate only apply()'s scratch copy. The admitted event is also read
    // by the archive and must retain its original units and prices.
    void normalize(Event& event) const;
    void encode(Event& event,const std::string& symbol) const;
    Book levels(const std::vector<Level>& levels) const;
    void append(State& state,const Event& event,Sequence sequence,Time received);
    void calibrate(State& state,const Event& event,const Input& input);
    bool delta(State& state,const Event& event);
    bool can_consume(State& state,const std::vector<std::string>& ids,const Number& quantity);
    static void consume(State& state,const std::string& id,const Number& quantity);
    State& create(const Input& input);
};
} // namespace qmt::l2

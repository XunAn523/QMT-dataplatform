#include "l2/engine.hpp"
#include "l2/unicode_nonprintable.hpp"
#include <algorithm>
#include <cstdio>

namespace qmt::l2 {
bool Policy::can_increment(const std::string& symbol) const {
    if(!scope.contains(symbol)) return false;
    return working || (quantity_compatible && semantics_verified && snapshot_verified &&
        snapshot_profile && (*snapshot_profile==aligned_profile || *snapshot_profile==working_profile) && grids.contains(symbol));
}
std::set<std::string> Policy::reasons(const std::string& symbol) const {
    std::set<std::string> result;
    if(!units_verified) result.insert("NATIVE_UNITS_UNVERIFIED");
    else if(!quantity_compatible) result.insert("NATIVE_UNITS_MISMATCH");
    if(origin=="USER_APPROVED_INFERENCE") result.insert("UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED");
    if(snapshot_profile && !snapshot_verified) result.insert("snapshot_cut_unproven");
    if(!grids.contains(symbol)) result.insert("PRICE_GRID_UNVERIFIED");
    if(!can_increment(symbol)) result.insert("increment_contract_unverified");
    return result;
}
static std::string quoted(const std::string& value) {
    const char quote=value.find('\'')!=std::string::npos && value.find('"')==std::string::npos?'"':'\'';
    std::string result(1,quote);
    for(std::size_t i=0;i<value.size();) {
        const auto start=i; auto c=static_cast<unsigned char>(value[i++]); std::uint32_t cp=c;
        int extra=c<128?0:(c&0xe0)==0xc0?1:(c&0xf0)==0xe0?2:3;
        if(extra) { cp=c&((1<<(6-extra))-1); for(int k=0;k<extra;++k) cp=(cp<<6)|(static_cast<unsigned char>(value.at(i++))&63); }
        if(cp==static_cast<unsigned>(quote)||cp=='\\') { result+='\\'; result+=static_cast<char>(cp); }
        else if(cp=='\t') result+="\\t";
        else if(cp=='\r') result+="\\r";
        else if(cp=='\n') result+="\\n";
        else if(nonprintable(cp)) { char escaped[16]; std::snprintf(escaped,sizeof(escaped),cp<256?"\\x%02x":cp<65536?"\\u%04x":"\\U%08x",cp); result+=escaped; }
        else result.append(value,start,i-start);
    }
    return result+quote;
}
template<class T> static std::string optional_repr(const std::optional<T>& value) {
    if(!value) return "None";
    if constexpr(std::is_same_v<T,std::string>) return quoted(*value);
    else if constexpr(std::is_same_v<T,Number>) return value->repr();
    else return std::to_string(*value);
}
static std::string levels_repr(const std::vector<Level>& values) {
    std::string result="(";
    for(std::size_t i=0;i<values.size();++i) { if(i) result+=", "; result+="PriceLevel(price="+values[i].price.repr()+", quantity="+values[i].quantity.repr()+")"; }
    if(values.size()==1) result+=",";
    return result+")";
}
std::string event_repr(const Event& e) {
    return "L2BookEvent(event_time_ns="+std::to_string(e.time)+", kind="+quoted(e.kind)+", bids="+levels_repr(e.bids)+", asks="+levels_repr(e.asks)+
        ", order_id="+optional_repr(e.order_id)+", direction="+optional_repr(e.direction)+", order_type="+optional_repr(e.order_type)+
        ", price="+optional_repr(e.price)+", quantity="+optional_repr(e.quantity)+", buy_order_id="+optional_repr(e.buy_id)+
        ", sell_order_id="+optional_repr(e.sell_id)+", trade_flag="+optional_repr(e.trade_flag)+", trade_type="+optional_repr(e.trade_type)+")";
}
std::string order_repr(const Order& o) { return "_OrderState(side="+quoted(o.side)+", price="+o.price.repr()+", remaining="+o.remaining.repr()+")"; }
std::size_t logical_delta_bytes(const Event& event,const std::map<std::string,std::optional<Order>>& before) {
    std::size_t size=event_repr(event).size()+4+2+64;
    bool first=true;
    for(const auto& [key,value]:before) { size+=(first?0:2)+quoted(key).size()+2+(value?order_repr(*value).size():4); first=false; }
    return size;
}
std::string market_phase(Time time) {
    constexpr Time second=1000000000, day=86400*second;
    const auto local=(time%day+28800*second)%day;
    if(local>=33300*second && local<34200*second) return "opening_auction";
    if(local>=53820*second && local<=54000*second) return "closing_auction";
    if((local>=34200*second && local<=41400*second)||(local>=46800*second && local<53820*second)) return "continuous";
    return "outside_session";
}
Engine::Engine(Policy policy,Limits limits):policy_(std::move(policy)),limits_(limits) {
    if(!limits.depth||!limits.symbols||!limits.generations||limits.levels<limits.depth||!limits.orders||!limits.recent_events||!limits.recent_bytes||limits.recent_window<=0)
        throw std::invalid_argument("positive L2 bounds required");
    policy_.scope.insert(policy_.symbols.begin(),policy_.symbols.end());
    for(const auto& symbol:policy_.symbols)policy_reasons_[symbol]=policy_.reasons(symbol);
}
void Engine::reset() { states_.clear();generations_.clear();floors_.clear();evictions_=0; }
void Engine::degrade(State& s,const std::string& reason,const std::string& quality) {
    if(s.quality_state!="QUARANTINED") s.quality_state=quality;
    s.reason=reason;s.reasons.insert(reason);
}
void Engine::applied(State& s,Time time,Time received,bool quote) {
    if(time>=s.applied_time) { s.applied_time=time;s.applied_received=received; }
    s.calibrated=quote;
}
State& Engine::create(const Input& in) {
    const auto series=std::pair{in.source,in.symbol};
    auto previous=generations_.find(series);
    if(previous!=generations_.end() && in.generation<*previous->second.rbegin()) throw std::invalid_argument("L2 generation regression");
    if(previous==generations_.end() && generations_.size()>=limits_.symbols) throw std::invalid_argument("L2 symbol capacity is exhausted");
    State state;state.source=in.source;state.session=in.session;state.symbol=in.symbol;state.exchange=in.exchange;state.generation=in.generation;state.revision=in.revision;
    if(auto floor=floors_.find(in.symbol);floor!=floors_.end() && std::get<0>(floor->second)==in.session && std::get<1>(floor->second)==in.generation)
        state.book_sequence=std::get<2>(floor->second);
    auto key=Key{in.source,in.symbol,in.generation};
    auto [entry,inserted]=states_.emplace(key,std::move(state));
    if(!inserted) throw std::invalid_argument("duplicate state");
    auto& retained=generations_[series];retained.insert(in.generation);
    while(retained.size()>limits_.generations) { auto old=*retained.begin();states_.erase(Key{in.source,in.symbol,old});retained.erase(old);++evictions_; }
    return entry->second;
}
Event Engine::normalize(const Event& input) const {
    Event event=input;if(!policy_.v2) return event;
    auto feed=event.kind=="quote"?Feed::Quote:event.kind=="order"?Feed::Order:Feed::Transaction;
    const auto scale=policy_.scales.contains(feed)?policy_.scales.at(feed):1;
    if(event.kind!="quote") event.quantity=shares(*event.quantity,scale);
    else for(auto* rows:{&event.bids,&event.asks}) for(auto& row:*rows) row.quantity=shares(row.quantity,scale);
    return event;
}
Event Engine::encode(const Event& input,const std::string& symbol) const {
    Event event=input;auto grid=policy_.grids.find(symbol);
    for(auto* rows:{&event.bids,&event.asks}) {
        std::set<Number> seen;
        for(auto& row:*rows) {
            if(grid!=policy_.grids.end()) row.price=grid->second.key(row.price);
            else if(row.price.boolean()||!row.price.finite()||row.price<=Number(0)) throw std::invalid_argument("invalid price");
            if(row.quantity.boolean()||!row.quantity.finite()||row.quantity<Number(0)||!seen.insert(row.price).second) throw std::invalid_argument("invalid quote");
        }
    }
    if(event.kind!="quote") {
        if(grid!=policy_.grids.end()) event.price=grid->second.key(*event.price,*event.price==Number(0));
        else if(!event.price->finite()||!event.quantity->finite()) throw std::invalid_argument("invalid delta");
    }
    return event;
}
Book Engine::levels(const std::vector<Level>& values) const {
    if(values.size()>limits_.levels) throw std::invalid_argument("book level capacity");
    Book result;
    for(const auto& row:values) if(row.quantity!=Number(0) && !result.emplace(row.price,row.quantity).second) throw std::invalid_argument("duplicate level");
    return result;
}
void Engine::append(State& s,const Event& e,Sequence sequence,Time received) {
    Delta d;d.event=e;d.sequence=sequence;d.received=received;
    for(const auto* id:{&e.order_id,&e.buy_id,&e.sell_id}) if(*id) { auto* order=s.orders.get(**id);d.before[**id]=order?std::optional<Order>(*order):std::nullopt; }
    d.logical_bytes=logical_delta_bytes(e,d.before);s.recent_bytes+=d.logical_bytes;s.recent.push_back(std::move(d));
    auto high=e.time;for(auto [feed,time]:s.feed_times) { (void)feed;high=std::max(high,time); }
    while(!s.recent.empty() && (s.recent.size()>limits_.recent_events || s.recent_bytes>limits_.recent_bytes || high-s.recent.front().event.time>limits_.recent_window)) {
        const auto& old=s.recent.front();s.recent_bytes-=old.logical_bytes;s.history_floor=std::max(s.history_floor,old.event.time);s.recent.pop_front();
    }
}
void Engine::calibrate(State& s,const Event& event,const Input& input) {
    const auto cut=event.time;const bool proven=policy_.can_increment(s.symbol);
    if(cut<s.snapshot_time || (proven && cut<s.history_floor)) { degrade(s,"snapshot_history_unavailable");return; }
    bool equal=false;std::vector<Delta> after;
    for(const auto& d:s.recent) {
        if(policy_.snapshot_profile==working_profile && d.event.time==cut) equal=true;
        if(proven && d.event.time>cut) after.push_back(d);
    }
    for(std::size_t i=1;i<after.size();++i) if(policy_.working?after[i-1].sequence>=after[i].sequence:after[i-1].event.time>=after[i].event.time) {
        degrade(s,"snapshot_increment_order_ambiguous");return;
    }
    if(proven && s.applied_time>cut && after.empty()) { degrade(s,"snapshot_history_unavailable");return; }
    Book bids,asks;try { bids=levels(event.bids);asks=levels(event.asks); }
    catch(const std::invalid_argument&) { degrade(s,"price_grid_invalid");return; }
    Orders orders;if(proven) orders=std::move(s.orders);
    s.bids=std::move(bids);s.asks=std::move(asks);s.orders=Orders{};
    for(auto d=after.rbegin();d!=after.rend();++d) for(const auto& [id,order]:d->before) {
        if(order) orders.set(id,*order);else orders.erase(id);
    }
    s.baseline=true;s.quality_state="READY";s.reason.reset();s.reasons.clear();s.lineage_start=input.sequence;s.snapshot_time=cut;
    s.history_floor=std::max(s.history_floor,cut);s.recent.clear();s.recent_bytes=0;s.applied_time=0;applied(s,cut,input.received,true);
    std::map<std::pair<std::string,Number>,Number> totals;
    for(const auto& [id,o]:orders.entries()) { (void)id;auto [it,added]=totals.try_emplace({o.side,o.price},Number(0.0));(void)added;it->second=it->second+o.remaining; }
    for(const auto& [id,o]:orders.entries()) {
        auto& book=o.side=="bid"?s.bids:s.asks;auto level=book.find(o.price);
        if(level!=book.end() && totals.at({o.side,o.price})<=level->second) s.orders.set(id,o);
        else degrade(s,"snapshot_order_reference_unproven");
    }
    for(const auto& d:after) { append(s,d.event,d.sequence,d.received);if(delta(s,d.event)) applied(s,d.event.time,d.received,false); }
    if(equal) degrade(s,"snapshot_boundary_ambiguous");
}
bool Engine::can_consume(State& s,const std::vector<std::string>& ids,const Number& quantity) {
    for(const auto& id:ids) {
        auto& o=*s.orders.get(id);
        if(quantity>o.remaining) { degrade(s,"order_remaining_underflow");return false; }
        auto& book=o.side=="bid"?s.bids:s.asks;auto level=book.find(o.price);
        if(quantity>(level==book.end()?Number(0):level->second)) { degrade(s,"book_level_underflow");return false; }
    }
    return true;
}
void Engine::consume(State& s,const std::string& id,const Number& quantity) {
    auto& o=*s.orders.get(id);auto& book=o.side=="bid"?s.bids:s.asks;
    auto level=book.find(o.price);auto remaining=level->second-quantity;
    if(remaining!=Number(0)) level->second=remaining;else book.erase(level);
    o.remaining=o.remaining-quantity;if(o.remaining==Number(0)) s.orders.erase(id);
}
bool Engine::delta(State& s,const Event& e) {
    if(e.kind=="order") {
        const auto& id=*e.order_id;const auto& quantity=*e.quantity;const auto& price=*e.price;
        if(e.direction==1||e.direction==2) {
            if(price==Number(0)) { degrade(s,"unpriced_market_order");return false; }
            if(s.orders.get(id)) { degrade(s,"order_identity_reused");return false; }
            std::string side=e.direction==1?"bid":"ask";auto& book=side=="bid"?s.bids:s.asks;
            auto level=book.find(price);
            if(s.orders.size()>=limits_.orders || (level==book.end() && book.size()>=limits_.levels)) { degrade(s,"order_reference_capacity");return false; }
            auto total=(level==book.end()?Number(0):level->second)+quantity;
            if(policy_.v2 && total>Number(std::int64_t(9007199254740991))) { degrade(s,"quantity_contract_invalid");return false; }
            if(!total.finite()) { degrade(s,"book_level_underflow");return false; }
            book[price]=total;s.orders.set(id,{side,price,quantity});return true;
        }
        auto* order=s.orders.get(id);
        if(!order) { degrade(s,"unmatched_cancel_reference");return false; }
        if(order->side!=(e.direction==3?"bid":"ask")) { degrade(s,"order_reference_side_mismatch");return false; }
        if(!can_consume(s,{id},quantity)) return false;
        consume(s,id,quantity);return true;
    }
    std::vector<std::pair<std::string,std::string>> references;
    if(e.buy_id) references.emplace_back(*e.buy_id,"bid");
    if(e.sell_id) references.emplace_back(*e.sell_id,"ask");
    if(e.trade_flag==3 && references.size()!=1) { degrade(s,"ambiguous_cancel_reference");return false; }
    if(references.size()==2 && references[0].first==references[1].first) { degrade(s,"trade_reference_side_mismatch");return false; }
    std::vector<std::string> found;
    for(const auto& [id,side]:references) if(auto* order=s.orders.get(id)) {
        if(order->side!=side) { degrade(s,"trade_reference_side_mismatch");return false; }
        found.push_back(id);
    }
    if(found.size()!=references.size()) degrade(s,e.trade_flag==3?"unmatched_szse_cancel_reference":"unmatched_trade_reference");
    if(found.empty()||!can_consume(s,found,*e.quantity)) return false;
    for(const auto& id:found) consume(s,id,*e.quantity);
    return true;
}
std::optional<Snapshot> Engine::apply(const Input& in) {
    if(!policy_.scope.contains(in.symbol)) throw std::invalid_argument("unapproved L2 policy symbol");
    if(!in.event && !in.legacy_update_time) return {};
    const auto moment=in.event?in.event->time:*in.legacy_update_time;
    const Key key{in.source,in.symbol,in.generation};
    auto it=states_.find(key);auto& s=it==states_.end()?create(in):it->second;
    if(s.session!=in.session||s.revision!=in.revision) {
        degrade(s,"source_identity_or_field_revision_conflict","QUARANTINED");s.baseline=false;s.orders.clear();s.recent.clear();s.recent_bytes=0;return snapshot(s);
    }
    if(in.sequence<=s.last_sequence) return {};
    auto previous=s.feed_sequences.find(in.feed);
    bool broken=previous!=s.feed_sequences.end() && in.feed_sequence!=previous->second+1;
    if(broken) { degrade(s,"input_sequence_gap","GAP");s.baseline=false;s.orders.clear();s.recent.clear();s.recent_bytes=0;s.history_floor=std::max(s.history_floor,s.last_time); }
    Time previous_time=s.feed_times.contains(in.feed)?s.feed_times.at(in.feed):0;
    s.last_sequence=in.sequence;s.feed_sequences[in.feed]=in.feed_sequence;s.last_time=moment;s.received=in.received;s.lineage_end=in.sequence;
    s.trigger_feed=feed_name(in.feed);s.trigger_id=in.event_id;
    if(s.quality_state=="QUARANTINED") return snapshot(s);
    auto event=in.event;
    if(event) {
        try { event=normalize(*event); }
        catch(const std::invalid_argument&) { degrade(s,"quantity_contract_invalid");s.history_floor=std::max(s.history_floor,moment);event.reset(); }
        if(event) try { event=encode(*event,s.symbol); }
        catch(const std::invalid_argument&) { degrade(s,"price_grid_invalid");s.history_floor=std::max(s.history_floor,moment);event.reset(); }
    }
    if(previous_time && moment<previous_time) degrade(s,"event_time_regression");
    else if(!event) degrade(s,"increment_contract_unverified");
    else if(event->kind=="quote") calibrate(s,*event,in);
    else if(policy_.snapshot_profile==working_profile && s.baseline && moment<=s.snapshot_time) { if(moment==s.snapshot_time) degrade(s,"snapshot_boundary_ambiguous"); }
    else if(!policy_.can_increment(s.symbol)) {
        if(event->kind=="order" && event->price==Number(0)) degrade(s,"unpriced_market_order");
        degrade(s,"increment_contract_unverified");
    }
    else if(!s.baseline) degrade(s,"baseline_quote_required","WARMING");
    else if(moment<=s.snapshot_time) degrade(s,"snapshot_boundary_ambiguous");
    else { append(s,*event,in.sequence,in.received);if(delta(s,*event)) applied(s,moment,in.received,false); }
    s.feed_times[in.feed]=std::max(previous_time,moment);
    if(broken) degrade(s,"input_sequence_gap","GAP");
    ++s.book_sequence;return snapshot(s);
}
void Engine::invalidate(const std::vector<std::string>& symbols,const std::string& reason) {
    if(reason.empty()) throw std::invalid_argument("invalidation reason required");
    for(auto& [key,s]:states_) if(std::find(symbols.begin(),symbols.end(),s.symbol)!=symbols.end()) {
        (void)key;degrade(s,reason,"GAP");s.baseline=false;s.orders.clear();s.recent.clear();s.recent_bytes=0;s.history_floor=std::max(s.history_floor,s.last_time);
    }
}
void Engine::observe_excluded(const Input& in) {
    auto it=states_.find(Key{in.source,in.symbol,in.generation});if(it==states_.end()) return;
    auto& s=it->second;if(s.session!=in.session) throw std::invalid_argument("excluded source session mismatch");
    s.last_sequence=std::max(s.last_sequence,in.sequence);s.feed_sequences[in.feed]=std::max(s.feed_sequences[in.feed],in.feed_sequence);
}
std::vector<Snapshot> Engine::gap(const Input& in,Sequence end,const std::string& reason,bool all_symbols) {
    if(in.feed==Feed::L1 && (reason=="provider_callback_queue_overflow"||reason=="provider_feed_sequence_gap"||reason=="callback_decode_failure"||reason=="live_transport_gap"||reason=="ingress_full")) return {};
    std::vector<Snapshot> output;
    for(auto& [key,s]:states_) if(s.source==in.source && s.generation==in.generation && s.session==in.session && (all_symbols || s.symbol==in.symbol) && end>s.lineage_end) {
        (void)key;s.quality_state="GAP";s.reason=reason;s.reasons.insert(reason);s.baseline=false;s.orders.clear();s.recent.clear();s.recent_bytes=0;
        s.history_floor=std::max(s.history_floor,s.last_time);s.lineage_end=std::max(s.lineage_end,end);s.received=in.received;output.push_back(snapshot(s));
    }
    return output;
}
bool Engine::seed_sequence(const std::string& symbol,const std::string& session,Sequence generation,Sequence sequence) {
    const auto characters=std::count_if(session.begin(),session.end(),[](unsigned char c){return (c&0xc0)!=0x80;});
    if(!policy_.scope.contains(symbol) || session.empty()||characters>256||generation<=0||sequence<=0||sequence>=INT64_MAX) return false;
    auto old=floors_.find(symbol);
    if(old!=floors_.end() && (generation<std::get<1>(old->second) || (generation==std::get<1>(old->second) && (session!=std::get<0>(old->second)||sequence<std::get<2>(old->second))))) return false;
    floors_[symbol]={session,generation,sequence};return true;
}
bool Engine::live_baseline(const Input& in) const {
    auto found=states_.find(Key{in.source,in.symbol,in.generation});return found!=states_.end()&&found->second.baseline&&found->second.session==in.session;
}
Snapshot Engine::snapshot(const State& s) const {
    Snapshot out;out.source=s.source;out.session=s.session;out.symbol=s.symbol;out.exchange=s.exchange;out.generation=s.generation;out.revision=s.revision;
    out.depth=limits_.depth;out.quality_state=s.quality_state;out.reasons=s.reasons;
    Time high=s.last_time;for(auto [feed,time]:s.feed_times) { (void)feed;high=std::max(high,time); }out.phase=market_phase(high);
    if(!s.bids.empty()&&!s.asks.empty() && s.bids.rbegin()->first>=s.asks.begin()->first) {
        out.reasons.insert(std::string(s.calibrated?"vendor_":"fitted_")+(s.bids.rbegin()->first>s.asks.begin()->first?"crossed_":"locked_")+out.phase);
        if(out.quality_state=="READY") out.quality_state="PARTIAL";
    }
    out.quality=out.quality_state=="READY"&&s.baseline?"COMPLETE":"PARTIAL";
    out.reason=s.reason?s.reason:out.reasons.empty()?std::nullopt:std::optional<std::string>(*out.reasons.begin());
    out.trigger_time=s.last_time;out.trigger_received=s.received;out.sequence=std::max<Sequence>(1,s.last_sequence);
    out.book_sequence=policy_.v2?s.book_sequence:0;
    if(!policy_.v2) for(auto [feed,sequence]:s.feed_sequences) { (void)feed;out.book_sequence+=sequence; }
    out.trigger_feed=s.trigger_feed;out.trigger_id=s.trigger_id;out.calibrated=s.calibrated;out.feed_sequences=s.feed_sequences;
    out.lineage_start=s.lineage_start?s.lineage_start:out.sequence;out.lineage_end=s.lineage_end?s.lineage_end:out.sequence;
    auto grid=policy_.grids.find(s.symbol);
    for(auto i=s.bids.rbegin();i!=s.bids.rend() && out.bids.size()<limits_.depth;++i) out.bids.push_back({grid==policy_.grids.end()?i->first:grid->second.price(i->first),i->second});
    for(auto i=s.asks.begin();i!=s.asks.end() && out.asks.size()<limits_.depth;++i) out.asks.push_back({grid==policy_.grids.end()?i->first:grid->second.price(i->first),i->second});
    while(out.bids.size()<limits_.depth) out.bids.push_back({Number(0.0),Number(0.0)});
    while(out.asks.size()<limits_.depth) out.asks.push_back({Number(0.0),Number(0.0)});
    const auto& reasons=policy_reasons_.at(s.symbol);out.reasons.insert(reasons.begin(),reasons.end());
    out.applied_time=s.applied_time;out.applied_received=s.applied_received;
    if(!s.applied_time) out.reasons.insert("book_state_time_unverified");
    if(!out.reasons.empty()) { out.quality="PARTIAL";if(out.quality_state=="READY") out.quality_state="PARTIAL"; }
    return out;
}
} // namespace qmt::l2

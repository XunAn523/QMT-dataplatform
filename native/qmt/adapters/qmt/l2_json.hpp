#pragma once
// JSON is an offline adapter. The L2 library itself has no JSON/Python/I/O dependency.
#include "l2/lane.hpp"
#include <nlohmann/json.hpp>
#include <iomanip>
#include <sstream>

namespace nlohmann {
template<> struct adl_serializer<qmt::l2::Sequence> {
    static void to_json(json& j,const qmt::l2::Sequence& n) {
        if(n>=INT64_MIN&&n<=INT64_MAX)j=n.convert_to<std::int64_t>();
        else j={{"$integer",n.convert_to<std::string>()}};
    }
    static void from_json(const json& j,qmt::l2::Sequence& n) {
        std::string text;
        if(j.is_number_integer())text=j.dump();
        else if(j.is_object()&&j.size()==1&&j.contains("$integer"))text=j.at("$integer").get<std::string>();
        else throw std::invalid_argument("integer identity required");
        qmt::l2::Big value(text);
        if(value<0 || value>qmt::l2::Big(UINT64_MAX))throw std::invalid_argument("uint64 source identity required");
        n=value.convert_to<qmt::l2::Sequence>();
    }
};
}

namespace qmt::l2::wire {
using json=nlohmann::json;
inline Time time(const json& v) {
    if(!v.is_number_integer()) throw std::invalid_argument("int64 timestamp required");
    const Big n(v.dump());
    if(n<0||n>INT64_MAX) throw std::invalid_argument("timestamp outside int64 envelope");
    return n.convert_to<Time>();
}
inline Number number(const json& value) {
    if(value.is_boolean()) return Number(value.get<bool>());
    if(value.is_number_float()) return Number(value.get<double>());
    if(value.is_number_integer()) return Number::integer(Big(value.dump()));
    if(value.is_object()&&value.size()==1&&value.contains("$float64")) {
        auto bits=value.at("$float64").get<std::string>();
        if(bits.size()!=16||bits.find_first_not_of("0123456789abcdef")!=std::string::npos) throw std::invalid_argument("float64 encoding");
        return std::bit_cast<double>(static_cast<std::uint64_t>(std::stoull(bits,nullptr,16)));
    }
    if(value.is_object()&&value.size()==1&&value.contains("$integer")) return Number::integer(Big(value.at("$integer").get<std::string>()));
    throw std::invalid_argument("typed number required");
}
inline json number(const Number& n) {
    if(n.boolean()) return n.real()!=0;
    if(n.floating()) { std::ostringstream text;text<<std::hex<<std::setfill('0')<<std::setw(16)<<std::bit_cast<std::uint64_t>(n.real());return json{{"$float64",text.str()}}; }
    auto integer=n.integer();if(integer>=INT64_MIN&&integer<=INT64_MAX) return integer.convert_to<std::int64_t>();
    return json{{"$integer",integer.convert_to<std::string>()}};
}
inline Feed feed(const std::string& s) {
    if(s=="l2_quote") return Feed::Quote;if(s=="l2_order") return Feed::Order;if(s=="l2_transaction") return Feed::Transaction;if(s=="l1_tick") return Feed::L1;
    throw std::invalid_argument("unknown feed");
}
template<class T> inline std::optional<T> optional(const json& value,const char* name) {
    if(!value.contains(name)||value.at(name).is_null()) return {};
    if constexpr(std::is_same_v<T,Number>) return number(value.at(name));
    else return value.at(name).get<T>();
}
template<class T> inline json optional(const std::optional<T>& value) { return value?json(*value):json(nullptr); }
template<> inline json optional(const std::optional<Number>& value) { return value?number(*value):json(nullptr); }
inline std::vector<Level> levels(const json& value) {
    std::vector<Level> rows;for(const auto& row:value) rows.push_back({number(row.at("price")),number(row.at("quantity"))});return rows;
}
inline json levels(const std::vector<Level>& rows,bool ranked=false) {
    json result=json::array();int rank=0;
    for(const auto& row:rows) { json item={{"price",number(row.price)},{"quantity",number(row.quantity)}};if(ranked)item["level"]=++rank;result.push_back(std::move(item)); }
    return result;
}
inline Event event(const json& v) {
    Event e;e.time=time(v.at("event_time_ns"));e.kind=v.at("kind");
    if(e.kind!="quote"&&e.kind!="order"&&e.kind!="transaction") throw std::invalid_argument("unknown L2 kind");
    e.bids=levels(v.at("bids"));e.asks=levels(v.at("asks"));
    e.order_id=optional<std::string>(v,"order_id");e.buy_id=optional<std::string>(v,"buy_order_id");e.sell_id=optional<std::string>(v,"sell_order_id");
    e.direction=optional<int>(v,"direction");e.order_type=optional<int>(v,"order_type");e.trade_flag=optional<int>(v,"trade_flag");e.trade_type=optional<int>(v,"trade_type");
    e.price=optional<Number>(v,"price");e.quantity=optional<Number>(v,"quantity");
    if(e.kind!="quote"&&(!e.price||!e.quantity)) throw std::invalid_argument("delta price/quantity required");
    if(e.kind=="order"&&(!e.order_id||!e.direction||!e.order_type)) throw std::invalid_argument("order fields required");
    if(e.kind=="quote") {
        if(e.order_id||e.direction||e.order_type||e.price||e.quantity||e.buy_id||e.sell_id||e.trade_flag||e.trade_type)
            throw std::invalid_argument("L2 quote cannot contain order fields");
    } else {
        if(!e.bids.empty()||!e.asks.empty())throw std::invalid_argument("L2 order/transaction cannot contain quote levels");
        const bool zero_cancel=e.kind=="transaction"&&e.trade_flag==3&&*e.price==Number(0);
        const bool zero_order=e.kind=="order"&&(e.order_type==4||e.order_type==6)&&(e.direction==1||e.direction==2)&&*e.price==Number(0);
        if(*e.price<=Number(0)&&!zero_cancel&&!zero_order)throw std::invalid_argument("L2 order/transaction price must be positive");
        if(*e.quantity<=Number(0))throw std::invalid_argument("L2 order/transaction quantity must be positive");
        if(e.kind=="order") {
            if(e.order_id->empty())throw std::invalid_argument("L2 order requires order_id");
            if(*e.direction<1||*e.direction>4)throw std::invalid_argument("L2 order direction is unsupported");
            if(*e.order_type<0||*e.order_type>7)throw std::invalid_argument("L2 order type is unsupported");
        } else {
            if(!e.trade_flag||*e.trade_flag<0||*e.trade_flag>3)throw std::invalid_argument("L2 transaction flag is unsupported");
            if(!e.trade_type||*e.trade_type<0||*e.trade_type>7)throw std::invalid_argument("L2 transaction type is unsupported");
            if((!e.buy_id||e.buy_id->empty())&&(!e.sell_id||e.sell_id->empty()))throw std::invalid_argument("L2 transaction requires an order reference");
        }
    }
    return e;
}
inline json event(const Event& e) {
    return {{"event_time_ns",e.time},{"kind",e.kind},{"bids",levels(e.bids)},{"asks",levels(e.asks)},
        {"order_id",optional(e.order_id)},{"direction",optional(e.direction)},{"order_type",optional(e.order_type)},
        {"price",optional(e.price)},{"quantity",optional(e.quantity)},{"buy_order_id",optional(e.buy_id)},
        {"sell_order_id",optional(e.sell_id)},{"trade_flag",optional(e.trade_flag)},{"trade_type",optional(e.trade_type)}};
}
inline Input input(const json& v) {
    Input in;in.source=v.at("source_id");in.session=v.at("source_session_id");in.symbol=v.at("symbol");in.exchange=v.at("exchange");
    in.generation=v.at("source_generation").get<Sequence>();in.sequence=v.at("source_sequence").get<Sequence>();in.feed_sequence=v.at("feed_sequence").get<Sequence>();
    if(in.generation<=0||in.sequence<=0||in.feed_sequence<=0) throw std::invalid_argument("positive source identity required");
    in.received=time(v.at("received_at_utc_ns"));in.revision=v.at("source_field_schema_revision");in.feed=feed(v.at("feed_kind"));
    in.event_id=v.at("event_id");in.payload_hash=v.at("payload_hash");
    if(!v.at("event").is_null()) in.event=event(v.at("event"));
    if(v.contains("legacy_update_time")&&!v.at("legacy_update_time").is_null()) in.legacy_update_time=time(v.at("legacy_update_time"));return in;
}
inline Policy policy(const json& v) {
    Policy p;p.symbols=v.at("symbols").get<std::vector<std::string>>();
    auto schema=v.at("schema").get<std::string>();if(schema!="l2-book-policy.v1"&&schema!="l2-book-policy.v2")throw std::invalid_argument("policy schema");
    p.v2=schema=="l2-book-policy.v2";p.units_verified=v.at("units_verified");p.semantics_verified=v.at("semantics_verified");p.snapshot_verified=v.at("snapshot_verified");
    p.snapshot_profile=optional<std::string>(v,"snapshot_profile");p.origin=v.at("evidence_origin");p.sha256=v.at("sha256");
    std::set<json> units;for(const auto& value:v.at("quantity_units").items()) units.insert(value.value());
    p.quantity_compatible=p.units_verified&&(p.v2||units.size()==1);
    p.execution_sha256=v.at("execution_contract_sha256").is_null()?"":v.at("execution_contract_sha256").get<std::string>();
    p.working=v.at("execution_mode")=="USER_APPROVED_WORKING_V1"&&p.v2&&p.quantity_compatible&&p.snapshot_profile==working_profile&&p.execution_sha256.size()==64;
    for(const auto& [symbol,tick]:v.at("price_ticks").items()) p.grids.emplace(symbol,PriceGrid(tick.get<std::string>()));
    for(const auto& [name,scale]:v.at("quantity_scales").items()) p.scales[feed(name)]=scale.get<int>();
    return p;
}
inline Limits limits(const json& v) {
    Limits result;
    auto bound=[&](const char* key,std::size_t& target) { if(v.contains(key)) { auto n=v.at(key).get<std::int64_t>();if(n<=0)throw std::invalid_argument("positive L2 bounds required");target=static_cast<std::size_t>(n); } };
    bound("max_depth",result.depth);bound("max_symbols",result.symbols);bound("max_generations_per_symbol",result.generations);bound("max_book_levels_per_side",result.levels);
    bound("max_orders",result.orders);bound("max_recent_events",result.recent_events);bound("max_recent_bytes",result.recent_bytes);
    if(v.contains("recent_window_ns"))result.recent_window=v.at("recent_window_ns");return result;
}
inline json snapshot(const Snapshot& s) {
    json feeds=json::object();for(auto [f,sequence]:s.feed_sequences)feeds[feed_name(f)]=sequence;
    return {{"source_id",s.source},{"source_session_id",s.session},{"symbol",s.symbol},{"exchange",s.exchange},{"source_generation",s.generation},
        {"depth",s.depth},{"fit_revision","book-state-v4"},{"quality_policy_revision","snapshot-cut-v2"},{"field_schema_revision",s.revision},
        {"quality_state",s.quality_state},{"quality_reason",optional(s.reason)},{"quality",s.quality},{"quality_reasons",s.reasons},{"market_phase",s.phase},
        {"event_time_ns",s.trigger_time},{"received_at_utc_ns",s.trigger_received},{"input_sequence",s.sequence},{"source_sequence",s.sequence},
        {"book_sequence",s.book_sequence},{"trigger_feed",s.trigger_feed},{"trigger_event_id",s.trigger_id},{"calibrated_by_quote",s.calibrated},
        {"input_feed_sequences",feeds},{"bids",levels(s.bids,true)},{"asks",levels(s.asks,true)},{"lineage_sequence_start",s.lineage_start},{"lineage_sequence_end",s.lineage_end},
        {"book_source_time_ns",s.applied_time?json(s.applied_time):json(nullptr)},{"book_sdk_received_time_ns",s.applied_received?json(s.applied_received):json(nullptr)}};
}
inline json public_book(const PublicBook& p,bool lane=false) {
    const auto& s=p.book;
    json result={{"symbol",s.symbol},{"source_session_id",s.session},{"source_generation",s.generation},{"book_sequence",s.book_sequence},
        {"source_time_ns",s.applied_time?json(s.applied_time):json(nullptr)},{"trigger_source_time_ns",s.trigger_time},
        {"sdk_received_time_ns",s.applied_received?json(s.applied_received):json(nullptr)},{"trigger_sdk_received_time_ns",s.trigger_received},
        {"quality",p.quality},{"quality_reasons",p.reasons},{"bids",levels(s.bids,true)},{"asks",levels(s.asks,true)}};
    if(p.generation_only) { result["diagnostic_reasons"]=p.diagnostics;result["quality_scope"]="GENERATION_ONLY_V1"; }
    if(lane) { result["book_epoch"]=p.epoch;if(p.share_units){result["quantity_unit"]="SHARE";result["quantity_policy_sha256"]=p.policy_hash;} }
    return result;
}
inline json order(const Order& o) { return {{"side",o.side},{"price",number(o.price)},{"remaining",number(o.remaining)}}; }
inline json book(const Book& b) { json result=json::array();for(const auto& [p,q]:b) result.push_back(json::array({number(p),number(q)}));return result; }
inline json state(const Engine& engine) {
    json rows=json::array();
    for(const auto& [key,s]:engine.states()) {
        (void)key;json orders=json::object(),recent=json::array(),feeds=json::object(),times=json::object();
        for(const auto& [id,o]:s.orders.entries())orders[id]=order(o);
        for(auto [f,sequence]:s.feed_sequences) feeds[feed_name(f)]=sequence;
        for(auto [f,time]:s.feed_times) times[feed_name(f)]=time;
        for(const auto& d:s.recent) { json before=json::object();for(const auto& [id,o]:d.before)before[id]=o?order(*o):json(nullptr);
            recent.push_back({{"event",event(d.event)},{"sequence",d.sequence},{"before",before},{"received",d.received},{"size",d.logical_bytes}}); }
        rows.push_back({{"source_id",s.source},{"source_session_id",s.session},{"symbol",s.symbol},{"exchange",s.exchange},{"generation",s.generation},{"field_schema_revision",s.revision},
            {"bids",book(s.bids)},{"asks",book(s.asks)},{"orders",orders},{"last_source_sequence",s.last_sequence},{"last_feed_sequence",feeds},{"has_baseline",s.baseline},
            {"quality_state",s.quality_state},{"last_event_time_ns",s.last_time},{"last_received_at_utc_ns",s.received},{"lineage_sequence_start",s.lineage_start},{"lineage_sequence_end",s.lineage_end},
            {"reason",optional(s.reason)},{"quality_reasons",s.reasons},{"book_sequence",s.book_sequence},{"last_trigger_feed",s.trigger_feed},{"last_trigger_event_id",s.trigger_id},
            {"calibrated_by_quote",s.calibrated},{"feed_event_times",times},{"snapshot_time_ns",s.snapshot_time},{"history_floor_ns",s.history_floor},
            {"recent",recent},{"recent_bytes",s.recent_bytes},{"applied_event_time_ns",s.applied_time},{"applied_received_at_utc_ns",s.applied_received}});
    }
    json floors=json::array();
    for(const auto& [symbol,floor]:engine.sequence_floors())floors.push_back(json::array({symbol,std::get<0>(floor),std::get<1>(floor),std::get<2>(floor)}));
    return {{"states",rows},{"evicted_generation_total",engine.evictions()},{"publication_sequence_floors",floors}};
}
inline json state(const Lane& lane) {
    auto result=state(lane.engine());json books=json::object(),seen=json::array();
    for(const auto& [symbol,b]:lane.books())books[symbol]=public_book(b,true);
    for(const auto& [key,value]:lane.seen())seen.push_back(json::array({key.first,feed_name(key.second),value.first,value.second}));
    // Same order on both sides, independent of container implementation.
    std::sort(seen.begin(),seen.end(),[](const json& a,const json& b){return a.dump()<b.dump();});
    result["books"]=books;result["seen"]=seen;result["cleaned"]=lane.cleaned();
    result["epoch"]=lane.epoch()?json::array({lane.epoch()->first,lane.epoch()->second}):json(nullptr);
    result["source_progress"]=lane.source_progress()?json(lane.source_progress()):json(nullptr);result["closed"]=lane.unavailable();return result;
}
inline json result(const LaneResult& value) {
    json out=json::array(),incidents=json::array();for(const auto& p:value.outputs)out.push_back(public_book(p,true));
    for(const auto& i:value.incidents)incidents.push_back({{"reason",i.reason},{"symbol",i.symbol},{"processing_time_ns",i.processing}});
    return {{"outcome",value.outcome},{"admission",optional(value.admission)},{"outputs",out},{"incidents",incidents}};
}
} // namespace qmt::l2::wire

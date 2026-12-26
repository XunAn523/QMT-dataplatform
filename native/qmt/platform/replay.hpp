#pragma once
// Input adapter for the repository's lossless, single-session SH/SZ Mock contract.
// A live feed must supply a separate, approved adapter and source fence.
#include "adapters/qmt/l1_projection.hpp"
#include "adapters/qmt/l2_json.hpp"
#include "l1/auction.hpp"
#include "delivery/clock.hpp"
#include <filesystem>
#include <fstream>
#include <variant>
#include <wincrypt.h>
namespace qmt::platform {
namespace fs=std::filesystem;
using J=nlohmann::json;
using l1::wire::sha256;
using l1::Time;
using delivery::ticks;
inline void require(bool value,const std::string& message){
    if(!value)throw std::runtime_error(message);
}
inline J read_json(const fs::path& p) {
    std::ifstream file(p,std::ios::binary);
    require(bool(file),"cannot open "+p.filename().string());
    return J::parse(file);
}
inline std::string decode64(const std::string& text) {
    require(!text.empty()&&text.size()<=1400000,"invalid base64 size");
    DWORD n=DWORD(text.size());
    std::string buf(n,'\0');
    require(CryptStringToBinaryA(text.data(),n,CRYPT_STRING_BASE64|CRYPT_STRING_STRICT,
        reinterpret_cast<BYTE*>(buf.data()),&n,nullptr,nullptr)!=0,"base64 decode failed");
    buf.resize(n);
    return buf;
}
struct Barrier {};
using Item=std::variant<l1::Fact,l2::Input,Barrier>;
struct Tape {
    J configuration;
    std::vector<Item> events;
    std::vector<std::string> raw;
    std::string digest;
    std::size_t l1_count{},l2_count{},barriers{};
    std::string day,session;
    Time start{};
};
inline l2::Input normalize(const J& f,const J& body) {
    const auto& v=body.at("vendor_payload");
    l2::Input in;
    in.source=f.at("source_id");in.session=f.at("source_session_id");in.symbol=f.at("symbol");
    in.exchange=f.at("exchange");in.revision=f.at("source_field_schema_revision");
    in.generation=f.at("source_generation").get<uint64_t>();
    in.sequence=f.at("source_sequence").get<uint64_t>();
    in.feed_sequence=f.at("feed_sequence").get<uint64_t>();
    in.received=f.at("received_at_utc_ns");
    in.feed=l2::wire::feed(f.at("feed_kind"));in.payload_hash=f.at("payload_hash_sha256");
    J identity={{"event_type","raw.frame"}};
    for(auto key:{"source_id","source_session_id","source_generation","source_sequence",
                  "feed_sequence","feed_kind","symbol","exchange","payload_encoding",
                  "source_sdk_release","source_field_schema_revision","payload_hash_sha256"})
        identity[key]=f.at(key);
    in.event_id="raw-"+sha256(identity.dump());
    auto& e=in.event.emplace();
    e.time=body.at("event_time_ns");
    require(e.time>0&&e.time/1000000==v.at("time").get<Time>(),"vendor clock differs");
    if(in.feed==l2::Feed::Quote) {
        require(body.at("operation")=="snapshot","snapshot required");
        e.kind="quote";
        auto parse=[](const J& levels,std::vector<l2::Level>& out){
            require(levels.is_array()&&levels.size()<=4096,"bad depth");
            for(const auto& level:levels){
                double p=level.at("price"),q=level.at("quantity");
                require(p>0&&q>=0,"bad price or size");
                out.push_back({p,q});
            }
        };
        parse(body.at("bids"),e.bids);parse(body.at("asks"),e.asks);
    } else {
        e.price=v.at("price").get<double>();e.quantity=v.at("volume").get<double>();
        if(in.feed==l2::Feed::Order) {
            e.kind="order";e.order_id=std::to_string(v.at("entrustNo").get<uint64_t>());
            e.direction=v.at("entrustDirection").get<int>();e.order_type=v.at("entrustType").get<int>();
        } else {
            require(in.feed==l2::Feed::Transaction,"bad L2 feed");
            e.kind="transaction";e.buy_id=std::to_string(v.at("buyNo").get<uint64_t>());
            e.sell_id=std::to_string(v.at("sellNo").get<uint64_t>());
            e.trade_flag=v.at("tradeFlag").get<int>();e.trade_type=v.at("tradeType").get<int>();
        }
        // Apply the existing event contract at the adapter boundary.
        e=l2::wire::event(l2::wire::event(e));
    }
    return in;
}
inline Tape load_tape(const fs::path& path,const J& config) {
    Tape out;out.configuration=config;out.day=config.at("day");out.start=l1::parse_day(out.day);
    require(config.at("day_start_ns")==out.start&&config.at("mode")=="lane"&&
        config.at("allow_live")==false&&config.at("accept_all")==false&&
        config.at("quality_scope")=="GENERATION_ONLY_V1","unsupported profile");
    const auto policy=l2::wire::policy(config.at("policy"));
    require(policy.origin=="UNVERIFIED"&&!policy.semantics_verified&&!policy.snapshot_verified&&
        !policy.units_verified&&!policy.working,"only repository Mock policy is supported");
    const std::set<std::string> scope(policy.symbols.begin(),policy.symbols.end());
    require(!scope.empty()&&scope.size()==policy.symbols.size()&&
        scope.size()<=l2::wire::limits(config.at("limits")).symbols,"scope or global capacity differs");
    std::ifstream input(path);
    require(bool(input)&&fs::file_size(path)<=64*1024*1024,"replay size");
    std::string line,bytes,session;uint64_t seq=0,gen=0;
    std::map<std::pair<std::string,std::string>,uint64_t> feed;
    while(std::getline(input,line)){
        require(line.size()<=2*1024*1024&&out.events.size()<65536,"frame budget exceeded");
        auto row=J::parse(line);const auto& kind=row.at("kind");
        if(kind=="wait"){
            require(!seq&&row.at("milliseconds").get<int>()>=0,"unexpected wall-clock wait");
            continue; // deterministic replay excludes startup sleep
        }
        if(kind=="barrier"){out.events.emplace_back(Barrier{});++out.barriers;continue;}
        require(kind=="fact","unexpected control message");
        auto& f=row.at("fact");
        auto symbol=f.at("symbol").get<std::string>(),type=f.at("feed_kind").get<std::string>();
        if(!seq){session=f.at("source_session_id");gen=f.at("source_generation");}
        require(!session.empty()&&gen&&f.at("source_session_id").get<std::string>()==session&&
            f.at("source_generation")==gen&&scope.contains(symbol)&&f.at("source_id")=="qmt"&&
            f.at("source_sdk_release")=="fixture"&&f.at("payload_encoding")=="qmt-json-lossless"&&
            f.at("source_sequence")==++seq&&f.at("feed_sequence")==++feed[{symbol,type}],
            "source session, sequence, symbol or profile mismatch");
        auto payload=decode64(f.at("raw_payload_base64"));
        require(sha256(payload)==f.at("payload_hash_sha256").get<std::string>(),"raw payload mismatch");
        auto body=J::parse(payload);
        require(body.at("feed_kind")==f.at("feed_kind")&&l1::day_of(body.at("event_time_ns"))==out.day&&
                row.at("now_ns")==f.at("received_at_utc_ns"),"clock or feed mismatch");
        bytes+=line+"\n";out.raw.push_back(line);
        if(type=="l1_tick"){
            f["payload"]=payload;
            out.events.emplace_back(l1::wire::fact(l1::wire::project(f,l1::precise_units,false).at("fact")));
            ++out.l1_count;
        } else {out.events.emplace_back(normalize(f,body));++out.l2_count;}
    }
    require(input.eof()&&out.l1_count&&out.l2_count,"empty or incomplete tape");
    out.session=session;
    out.digest=sha256(bytes);
    return out;
}
} // namespace qmt::platform

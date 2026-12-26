// One private arena per producer. Nothing backed by it escapes quote().
// The slow path owns validation errors and the exact feed-counter semantics.
#include "platform/raw_l2_adapter.hpp"
#define BOOST_ALL_NO_LIB
#include <boost/json/src.hpp>
namespace qmt::platform {
namespace bj=boost::json;
namespace {
std::int64_t exact_int(const bj::value& v) {
    // Let the reference decoder handle floating point, exponents and uint64 overflow.
    return v.as_int64();
}
std::string copy_text(const bj::value& v) {
    const auto& s=v.as_string();
    return {s.data(),s.size()};
}
void fill_depth(const bj::value& levels,std::vector<l2::Level>& depth) {
    const auto& a=levels.as_array();
    if(a.size()>4096)throw std::invalid_argument("depth");
    depth.reserve(a.size());
    for(const auto& v:a){
        auto p=exact_int(v.at("price")),q=exact_int(v.at("quantity"));
        if(p<=0||q<0)throw std::invalid_argument("level");
        depth.push_back({static_cast<double>(p),static_cast<double>(q)});
    }
}
}
bool RawL2Adapter::quote(const std::string& line,size_t expected,const std::string& id,InputTiming& m){
    try {
        // Fail closed to the original decoder on any unsupported representation.
        bj::static_resource pool(arena.get(),65536);
        auto row=bj::parse(line,&pool);
        const auto& f=row.at("fact").as_object();
        if(row.at("kind")!="fact"||f.at("feed_kind")!="l2_quote")return false;
        l2::Input in;
        in.source=copy_text(f.at("source_id"));
        in.session=copy_text(f.at("source_session_id"));
        in.symbol=copy_text(f.at("symbol"));
        in.exchange=copy_text(f.at("exchange"));
        in.revision=copy_text(f.at("source_field_schema_revision"));
        in.generation=exact_int(f.at("source_generation"));
        in.sequence=exact_int(f.at("source_sequence"));
        in.feed_sequence=exact_int(f.at("feed_sequence"));
        in.received=exact_int(f.at("received_at_utc_ns"));
        in.payload_hash=copy_text(f.at("payload_hash_sha256"));
        in.feed=l2::Feed::Quote;
        if(in.session!=tape.session||in.source!="qmt"||in.generation!=generation||
           !members.contains(in.symbol)||f.at("source_sdk_release")!="fixture"||
           f.at("payload_encoding")!="qmt-json-lossless"||in.sequence!=expected)return false;
        auto& last=per_feed[{in.symbol,"l2_quote"}];
        if(in.feed_sequence!=last+1)return false;
        m.envelope=ticks();
        const auto& data=f.at("raw_payload_base64").as_string();
        if(data.empty()||data.size()>1400000)return false;
        DWORD n=static_cast<DWORD>(data.size());
        bytes.resize(n);
        if(!CryptStringToBinaryA(data.data(),n,CRYPT_STRING_BASE64|CRYPT_STRING_STRICT,
            reinterpret_cast<BYTE*>(bytes.data()),&n,nullptr,nullptr))return false;
        bytes.resize(n);
        if(sha256(bytes)!=in.payload_hash)return false;
        m.payload=ticks();
        auto body=bj::parse(bytes,&pool);
        auto& e=in.event.emplace();
        e.time=exact_int(body.at("event_time_ns"));
        if(body.at("feed_kind")!="l2_quote"||l1::day_of(e.time)!=tape.day||
           exact_int(row.at("now_ns"))!=in.received)return false;
        m.parsed=ticks();
        if(e.time<=0||e.time/1000000!=exact_int(body.at("vendor_payload").at("time"))||
           body.at("operation")!="snapshot")return false;
        e.kind="quote";
        fill_depth(body.at("bids"),e.bids);
        fill_depth(body.at("asks"),e.asks);
        // Preserve the ordered identity produced by nlohmann::json::dump().
        bj::object identity(&pool);
        identity.reserve(13);
        identity.emplace("event_type","raw.frame");
        for(auto k:{"exchange","feed_kind","feed_sequence","payload_encoding","payload_hash_sha256",
                    "source_field_schema_revision","source_generation","source_id","source_sdk_release",
                    "source_sequence","source_session_id","symbol"})
            identity.emplace(k,f.at(k));
        in.event_id="raw-"+sha256(bj::serialize(identity));
        if(in.event_id!=id)return false;
        m.decoded=std::move(in);
        ++last;
        return true;
    } catch(const std::exception&) {
        // No counter advance on this path. The reference reports the original
        // exception or accepts a non-integer representation with its original semantics.
        return false;
    }
}
}

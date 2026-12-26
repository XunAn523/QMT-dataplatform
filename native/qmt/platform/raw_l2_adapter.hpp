#pragma once
#include "platform/replay.hpp"

namespace qmt::platform {
// The full mixed tape supplies global positions across both L1 and L2.
// A fresh adapter owns the replay's L2 feed counters, never the input buffers.
struct InputTiming {
    uint64_t received{},envelope{},payload{},parsed{},normal{},routed{},applied{},cached{};
    uint64_t enqueue_begin{},enqueue_end{},retries{};
    l2::Input decoded;
};
class RawL2Adapter {
    const Tape& tape;
    const std::set<std::string> members;
    const uint64_t generation;
    std::map<std::pair<std::string,std::string>,uint64_t> per_feed;
public:
    explicit RawL2Adapter(const Tape& source,const l2::Policy& policy)
        :tape(source),members(policy.symbols.begin(),policy.symbols.end()),
         generation(J::parse(source.raw.at(0)).at("fact").at("source_generation").get<uint64_t>()){}
    void accept(const std::string& line,size_t expected,const std::string& expected_id,InputTiming& m){
        m.received=ticks();
        {
            require(line.size()<=2*1024*1024,"frame budget exceeded");
            auto row=J::parse(line);
            require(row.at("kind")=="fact","unexpected message");
            auto& f=row.at("fact");
            auto symbol=f.at("symbol").get<std::string>(),type=f.at("feed_kind").get<std::string>();
            require(f.at("source_session_id")==tape.session&&f.at("source_generation")==generation&&
                members.contains(symbol)&&f.at("source_id")=="qmt"&&f.at("source_sdk_release")=="fixture"&&
                f.at("payload_encoding")=="qmt-json-lossless"&&f.at("source_sequence")==expected&&
                f.at("feed_sequence")==++per_feed[{symbol,type}],"bad source or feed");
            m.envelope=ticks();
            auto payload=decode64(f.at("raw_payload_base64"));
            require(sha256(payload)==f.at("payload_hash_sha256").get<std::string>(),"payload mismatch");
            m.payload=ticks();
            auto body=J::parse(payload);
            require(body.at("feed_kind")==f.at("feed_kind")&&l1::day_of(body.at("event_time_ns"))==tape.day&&
                row.at("now_ns")==f.at("received_at_utc_ns"),"clock or feed mismatch");
            m.parsed=ticks();
            m.decoded=normalize(f,body);
            require(m.decoded.event_id==expected_id,"input identity changed");
        }
        m.normal=ticks();
    }
};
}

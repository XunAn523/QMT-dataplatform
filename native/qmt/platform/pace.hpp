#pragma once
#include "platform/replay.hpp"
namespace qmt::platform {
// Extend the fixed 300 mixed events with rotating vendor snapshots. Update
// packet identity and both clocks. This is a diagnostic, not the AS6 baseline.
inline void extend_quotes(Tape& tape,unsigned hz){
    std::vector<J> templates;
    std::string raw;
    for(auto& line:tape.raw){
        auto row=J::parse(line);
        if(row.at("fact").at("feed_kind")=="l2_quote")templates.push_back(std::move(row));
        raw+=line+"\n";
    }
    require(templates.size()==100&&tape.l2_count==300&&hz==350,"pace requires fixed Mock input");
    const auto start=J::parse(tape.raw.back()).at("now_ns").get<Time>();
    for(size_t i=0;tape.l2_count<13*hz;++i){
        auto frame=templates[i%templates.size()];
        auto& f=frame.at("fact");
        auto body=J::parse(decode64(f.at("raw_payload_base64")));
        const Time clock=start+static_cast<Time>(i+1)*1000000000/hz;
        body["event_time_ns"]=clock;
        body.at("vendor_payload")["time"]=clock/1000000;
        auto bytes=body.dump();
        std::string encoded(2*bytes.size()+16,0);
        DWORD length=static_cast<DWORD>(encoded.size());
        require(CryptBinaryToStringA(reinterpret_cast<const BYTE*>(bytes.data()),DWORD(bytes.size()),
            CRYPT_STRING_BASE64|CRYPT_STRING_NOCRLF,encoded.data(),&length)!=0,"payload encode failed");
        encoded.resize(length);
        require(decode64(encoded)==bytes,"payload round trip");
        frame["now_ns"]=clock+1000000;
        f["received_at_utc_ns"]=clock+1000000;
        f["source_sequence"]=tape.raw.size()+1;
        f["feed_sequence"]=2+i/templates.size();
        f["raw_payload_base64"]=encoded;
        f["payload_hash_sha256"]=sha256(bytes);
        tape.events.emplace_back(normalize(f,body));
        tape.raw.push_back(frame.dump());raw+=tape.raw.back()+"\n";
        ++tape.l2_count;
    }
    tape.events.emplace_back(Barrier{});++tape.barriers;
    tape.digest=sha256(raw);
}
}

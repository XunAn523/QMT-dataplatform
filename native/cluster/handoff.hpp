#pragma once
#include "adapters/qmt/sha256.hpp"
#include <nlohmann/json.hpp>
#include <algorithm>
#include <cstdint>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>

namespace qmt::handoff {
using Json=nlohmann::json;
using Number=std::uint64_t;
using l1::wire::sha256;
struct Conflict:std::runtime_error { using std::runtime_error::runtime_error; };
inline void check(bool ok,const char* reason){if(!ok)throw Conflict(reason);}
inline bool digest(const std::string& value){
    return value.size()==64&&value.find_first_not_of("0123456789abcdef")==std::string::npos;
}
// The cluster wire contract uses the high 64 bits of the ASCII symbol hash.
// A local worker index is never a durable partition identifier.
inline Number partition(const std::string& symbol,Number parts){
    check(parts>0&&parts<=4096,"partition count");
    check(symbol.size()==9&&symbol[6]=='.'&&symbol.find_first_not_of("0123456789")==6&&
          (symbol.substr(7)=="SH"||symbol.substr(7)=="SZ"||symbol.substr(7)=="BJ"),"noncanonical symbol");
    return std::stoull(sha256(symbol).substr(0,16),nullptr,16)%parts;
}
struct Term {
    std::string scope,owner,profile;
    Number epoch,source,route,lease;
    bool operator==(const Term&)const=default;
    void validate()const{
        check(!scope.empty()&&!owner.empty()&&digest(profile)&&epoch&&source&&route&&lease,"term identity");
    }
    void successor(const Term& next)const{
        validate();next.validate();
        check(next.scope==scope&&next.epoch>epoch&&next.lease!=lease&&next.route==route&&
              next.source==source&&next.profile==profile,"handoff requires same stream and newer authority");
    }
};
struct Event {
    Number ordinal,offset,source,route,part;
    std::string symbol,profile,lane,identity,payload;
    Number sequence,index;
    bool l1=false;
    void validate(const Term& t,Number parts)const{
        t.validate();
        auto shard=partition(symbol,parts);
        check(ordinal&&source==t.source&&route==t.route&&profile==t.profile&&part==(l1?0:shard),
              "wrong epoch or route");
        check(!identity.empty()&&!lane.empty()&&sequence&&payload.size()<=768*1024,"bad event");
    }
    std::string fingerprint()const{
        return sha256(Json::array({ordinal,offset,source,route,part,symbol,profile,lane,identity,
            sha256(payload),sequence,index,l1}).dump());
    }
};
struct Cursor {
    Number ordinal{},next_offset{};
    std::string last;
    std::map<std::string,std::pair<Number,Number>> positions;
    // Commit this copy only after the corresponding effect is confirmed.
    bool advance(const Event& e){
        auto hash=e.fingerprint();
        if(ordinal&&e.ordinal==ordinal&&hash==last)return false;
        check(e.ordinal==ordinal+1&&e.offset>=next_offset&&e.offset<INT64_MAX,"gap, duplicate or stale offset");
        auto pos=std::pair{e.sequence,e.index};
        auto prior=positions.find(e.lane);
        if(prior!=positions.end())check(pos>prior->second,"original position reused");
        else check(positions.size()<256,"too many lanes");
        positions[e.lane]=pos;ordinal=e.ordinal;next_offset=e.offset+1;last=std::move(hash);
        return true;
    }
};
enum class Durability { visible, local, shared_model };
struct PayloadRef {
    std::string key,version,hash;
    Number size{};
    Durability level{};
    bool operator==(const PayloadRef&)const=default;
    void validate()const{
        check(level==Durability::shared_model&&key.starts_with("mock-object/")&&key.size()>12&&
              key.find("..")==std::string::npos&&!version.empty()&&digest(hash)&&size,"unverified reference");
    }
    void verify(const std::string& bytes)const{
        validate();check(bytes.size()==size&&sha256(bytes)==hash,"object content changed");
    }
};
struct Receipt {
    Term term;
    std::string operation,wire;
    Number ordinal,next_offset;
    PayloadRef ref;
    bool operator==(const Receipt&)const=default;
    void validate()const{
        term.validate();ref.validate();
        check(!operation.empty()&&digest(wire)&&ordinal&&next_offset,"incomplete receipt");
    }
};
// The authorizing service must hold the database fence until its effect ends.
// Timeout is unknown, so no call here can convert a timeout to a success.
class Acks {
    Term active_;
    Number confirmed_;
    std::map<Number,Receipt> pending_;
public:
    explicit Acks(Term active,Number confirmed=0):active_(std::move(active)),confirmed_(confirmed){
        active_.validate();
    }
    void expect(Receipt receipt){
        receipt.validate();
        check(receipt.term==active_&&receipt.ordinal>confirmed_&&pending_.size()<1024,"invalid admission");
        auto key=receipt.ordinal;
        check(pending_.emplace(key,std::move(receipt)).second,"duplicate outstanding ordinal");
    }
    template<class Authority,class Read,class Apply>
    void deliver(const Receipt& ack,Authority authority,Read read,Apply apply){
        check(ack.term==active_&&authority(active_),"owner revoked");
        auto it=pending_.find(ack.ordinal);
        check(ack.ordinal==confirmed_+1&&it!=pending_.end()&&it->second==ack,"wrong or noncontiguous ACK");
        auto bytes=read(ack.ref);
        ack.ref.verify(bytes);
        check(authority(active_),"revoked during fetch");
        apply(ack,bytes); // If the result is unknown, reconciliation uses the same operation id.
        pending_.erase(it);++confirmed_;
    }
    Number confirmed()const{return confirmed_;}
};
}

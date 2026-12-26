#include "handoff.hpp"
#include <iostream>
#include <utility>

namespace {
using namespace qmt::handoff;
struct Unavailable {};
struct Unknown {};

unsigned checked{}, negative{};
void expect(bool value,const char* message){
    if(!value)throw std::runtime_error(message);
    ++checked;
}
template<class E=Conflict,class F> void rejects(const char* message,F test){
    try{test();}
    catch(const E&){++checked;++negative;return;}
    throw std::runtime_error(message);
}

const Term first{"feed-A","worker-A",sha256("frozen policy"),1,33,7,91};
const Term second{"feed-A","worker-B",first.profile,2,33,7,92};
const std::string bytes("a\0b",3);
const PayloadRef object{"mock-object/run/01","v1",sha256(bytes),bytes.size(),Durability::shared_model};
Event frame(Number i){
    return {i,i+40,33,7,27,"600000.SH",first.profile,"orders","src-"+std::to_string(i),bytes,i,0};
}
Receipt ack(const Term& term,Number i){
    return {term,"effect-"+std::to_string(i),frame(i).fingerprint(),i,i+41,object};
}

void routes(){
    expect(partition("600000.SH",31)==27,"SH partition");
    expect(partition("000001.SZ",31)==13,"SZ partition");
    expect(partition("830001.BJ",31)==10,"BJ partition");
    expect(partition("600000.SH",1)==0&&partition("600000.SH",4096)==0x2d9,"partition boundaries");
    for(auto name:{"600000.sh","60000.SH","60000X.SH","600000.HK","600000-SH","600000.SH "})
        rejects("noncanonical symbol accepted",[&]{partition(name,31);});
    for(Number parts:{0,4097})rejects("invalid partition count",[&]{partition("600000.SH",parts);});
    auto event=frame(1);
    event.validate(first,31);
    event.validate(second,31);
    expect(event.fingerprint()==frame(1).fingerprint(),"unstable wire identity");
    auto bad=[&](auto mutate){
        auto e=event;mutate(e);
        rejects("invalid event accepted",[&]{e.validate(first,31);});
    };
    bad([](auto& e){++e.route;});
    bad([](auto& e){++e.source;});
    bad([](auto& e){++e.part;});
    bad([](auto& e){e.profile=sha256("another policy");});
    bad([](auto& e){e.ordinal=0;});
    bad([](auto& e){e.sequence=0;});
    bad([](auto& e){e.identity.clear();});
    bad([](auto& e){e.lane.clear();});
    bad([](auto& e){e.l1=true;});
    bad([](auto& e){e.payload.resize(768*1024+1);});
    event.l1=true;event.part=0;event.payload.resize(768*1024);
    event.validate(first,31);
    expect(event.fingerprint()!=frame(1).fingerprint(),"L1 wire alias");
}
void takeover(){
    first.successor(second);
    rejects("same term takeover",[]{first.successor(first);});
    rejects("old epoch reclaimed",[]{second.successor(first);});
    auto bad=[](auto mutate){
        auto next=second;mutate(next);
        rejects("invalid authority accepted",[&]{first.successor(next);});
    };
    bad([](auto& t){t.owner.clear();});
    bad([](auto& t){t.scope="other";});
    bad([](auto& t){t.epoch=first.epoch;});
    bad([](auto& t){t.lease=first.lease;});
    bad([](auto& t){t.lease=0;});
    bad([](auto& t){++t.source;});
    bad([](auto& t){++t.route;});
    bad([](auto& t){t.profile=sha256("edited");});
    bad([](auto& t){t.profile=std::string(64,'G');});
    Cursor persisted;
    Cursor speculative=persisted;
    expect(speculative.advance(frame(1))&&persisted.ordinal==0,"unconfirmed effect leaked");
    persisted=speculative;
    Cursor restored=persisted;
    expect(!restored.advance(frame(1))&&restored.next_offset==42,"retry advanced cursor");
    auto changed=frame(1);changed.payload="bad";
    rejects("different duplicate accepted",[&]{restored.advance(changed);});
    rejects("hole in ordinal",[&]{restored.advance(frame(3));});
    auto e=frame(2);e.offset=41;
    rejects("old offset",[&]{restored.advance(e);});
    e.offset=INT64_MAX;
    rejects("offset overflow",[&]{restored.advance(e);});
    e.offset=65;e.sequence=1;
    rejects("original position reused",[&]{restored.advance(e);});
    expect(restored.ordinal==1&&restored.next_offset==42&&restored.last==persisted.last&&
           restored.positions==persisted.positions,"failed transition moved cursor");
    e.index=1;
    expect(restored.advance(e)&&restored.next_offset==66,"nonconsecutive broker offset or output index");
    rejects("stale replay accepted",[&]{restored.advance(frame(1));});
    Cursor many;
    for(Number i=1;i<=256;++i){
        auto f=frame(i);f.lane=std::to_string(i);many.advance(f);
    }
    rejects("lane quota",[&]{many.advance(frame(257));});
    expect(many.positions.size()==256&&many.ordinal==256,"lane failure moved cursor");
}
void references(){
    object.verify(bytes);
    rejects("short object",[]{object.verify("ab");});
    rejects("digest mismatch",[]{object.verify("abc");});
    auto bad=[](auto mutate){
        auto ref=object;mutate(ref);
        rejects("invalid shared object",[&]{ref.validate();});
    };
    bad([](auto& r){r.level=Durability::local;});
    bad([](auto& r){r.level=Durability::visible;});
    bad([](auto& r){r.key="mock-object/";});
    bad([](auto& r){r.key="mock-object/../escape";});
    bad([](auto& r){r.version.clear();});
    bad([](auto& r){r.size=0;});
    bad([](auto& r){r.hash=std::string(63,'a');});
}
void delivery(){
    auto one=ack(first,1),two=ack(first,2);
    Acks pending(first);
    pending.expect(one);pending.expect(two);
    rejects("duplicate outstanding",[&]{pending.expect(one);});
    rejects("unassigned owner admitted",[&]{pending.expect(ack(second,3));});
    Term authority=first;
    auto live=[&](const Term& term){return authority==term;};
    unsigned reads{},calls{};
    auto fetch=[&](const PayloadRef& ref){
        ++reads;
        if(ref!=object)throw std::runtime_error("wrong object lookup");
        return bytes;
    };
    std::map<std::string,std::string> effects;
    auto apply=[&](const Receipt& r,const std::string& data){
        ++calls;
        if(!live(r.term)||data!=bytes)throw std::runtime_error("invalid effect");
        auto entry=effects.emplace(r.operation,r.wire);
        if(entry.first->second!=r.wire)throw Conflict("operation content changed");
    };
    auto send=[&](const Receipt& r){pending.deliver(r,live,fetch,apply);};
    rejects("out of order ACK",[&]{send(two);});
    auto bad=[&](auto mutate){
        auto r=one;mutate(r);
        rejects("mismatching ACK",[&]{send(r);});
    };
    bad([](auto& r){r.term=second;});
    bad([](auto& r){r.term.owner="worker-C";});
    bad([](auto& r){++r.term.lease;});
    bad([](auto& r){++r.term.source;});
    bad([](auto& r){++r.term.route;});
    bad([](auto& r){r.operation="unknown";});
    bad([](auto& r){r.wire=sha256("edited");});
    bad([](auto& r){++r.next_offset;});
    bad([](auto& r){r.ref.version="v2";});
    bad([](auto& r){r.ref.hash=sha256("bad");});
    bad([](auto& r){r.ref.key="mock-object/other";});
    bad([](auto& r){r.ref.level=Durability::local;});
    expect(!reads&&!calls&&!pending.confirmed(),"invalid ACK fetched or applied");
    rejects<Unavailable>("missing object ignored",[&]{
        pending.deliver(one,live,[](const auto&)->std::string{throw Unavailable{};},apply);
    });
    rejects("corrupted object applied",[&]{
        pending.deliver(one,live,[](const auto&){return std::string("bad");},apply);
    });
    rejects<Unavailable>("authority outage ignored",[&]{
        pending.deliver(one,[](const auto&)->bool{throw Unavailable{};},fetch,apply);
    });
    expect(!calls&&!pending.confirmed(),"outage moved prefix");
    // The mock effect store commits exactly once, but the first reply is lost.
    rejects<Unknown>("timeout treated as success",[&]{
        pending.deliver(one,live,fetch,[&](const auto& r,const auto& data){
            apply(r,data);throw Unknown{};
        });
    });
    expect(!pending.confirmed()&&effects.size()==1&&calls==1,"unknown outcome silently confirmed");
    rejects("gap after timeout",[&]{send(two);});
    send(one);
    expect(pending.confirmed()==1&&effects.size()==1&&calls==2,"idempotent retry failed");
    rejects("duplicate completed ACK",[&]{send(one);});
    rejects("confirmed ordinal readmitted",[&]{pending.expect(one);});
    rejects("revoked during fetch",[&]{
        pending.deliver(two,live,[&](const auto& ref){authority=second;return fetch(ref);},apply);
    });
    rejects("late old owner ACK",[&]{send(two);});
    expect(pending.confirmed()==1&&effects.size()==1&&calls==2,"fenced write leaked");
    Acks resumed(second,pending.confirmed());
    auto replacement=ack(second,2);
    resumed.expect(replacement);
    rejects("old ACK under new lease",[&]{resumed.deliver(two,live,fetch,apply);});
    resumed.deliver(replacement,live,fetch,apply);
    expect(resumed.confirmed()==2&&effects.size()==2&&calls==3,"new owner failed to catch up");
    Acks bounded(second);
    for(Number i=1;i<=1024;++i)bounded.expect(ack(second,i));
    rejects("outstanding quota",[&]{bounded.expect(ack(second,1025));});
    bounded.deliver(ack(second,1),live,fetch,apply);
    bounded.expect(ack(second,1025));
    expect(bounded.confirmed()==1,"quota slot not reusable");
}
}
int main()try{
    routes();takeover();references();delivery();
    std::cout<<Json{{"scope","local_protocol_model"},{"status","PASS"},{"checks",checked},
        {"expected_rejections",negative},{"groups",4}}.dump()<<'\n';
    return 0;
}catch(const std::exception& e){
    std::cerr<<"handoff contract failed after "<<checked<<" checks: "<<e.what()<<'\n';
    return 1;
}catch(...){
    std::cerr<<"unhandled handoff outcome after "<<checked<<" checks\n";
    return 1;
}

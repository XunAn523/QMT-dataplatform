#include "storage/journal.hpp"
#include <iostream>
#include <future>
#include <filesystem>
#define CHECK(x) do{if(!(x))throw std::runtime_error(#x);}while(false)
using namespace qmt::storage;
namespace fs=std::filesystem;
static Bytes bytes(const std::string& s){return {reinterpret_cast<const std::byte*>(s.data()),s.size()};}
static Completion await(Endpoint& endpoint){
    auto until=std::chrono::steady_clock::now()+std::chrono::seconds(10);Completion c;
    while(!endpoint.try_poll(c)){if(std::chrono::steady_clock::now()>until)throw std::runtime_error("completion deadline");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    return c;
}
static Options small_options(){Options o;o.max_payload=4096;o.segment_bytes=8192;o.pool_bytes=2*1024*1024;
    o.queue_bytes=1024*1024;o.queue_items=16;o.control_reserve=4;o.max_log_bytes=65536;return o;}
static void format_test(){
    Checkpoint c{9,2,42,8,3,4,{}};auto wire=encode(c);CHECK(decode_checkpoint(wire).sequence==8);
    wire[300]^=std::byte{1};bool rejected=false;try{decode_checkpoint(wire);}catch(...){rejected=true;}CHECK(rejected);
    std::vector<std::byte> f(header_bytes+5+trailer_bytes);std::memcpy(f.data()+header_bytes,"hello",5);
    auto p=encode_record(f,5,{1,2},7,3,4);CHECK(validate_record(f,3,4,5).record_hash==p.record_hash);
    f[header_bytes]^=std::byte{1};rejected=false;try{validate_record(f,3,4,5);}catch(...){rejected=true;}CHECK(rejected);
}
static void lifecycle(const fs::path& root){
    auto o=small_options();
    {
        Journal j(root,o);auto& ep=j.endpoint();std::string s="immutable payload";
        CHECK(ep.try_append({0,1},bytes(s))==Admission::Accepted);s.assign(s.size(),'x');
        auto c=await(ep);CHECK(c.outcome==Outcome::Durable&&c.position.sequence==1&&c.position.payload_hash==hash(bytes("immutable payload")));
        CHECK(ep.try_append({0,1},bytes("immutable payload"))==Admission::Accepted);
        CHECK(await(ep).position.sequence==1);
        CHECK(ep.try_append({0,1},bytes("changed"))==Admission::Accepted);CHECK(await(ep).error==Error::Conflict);
        std::array<std::byte,64> read{};CHECK(ep.try_read({0,1},read)==Admission::Accepted);
        c=await(ep);CHECK(c.outcome==Outcome::Durable&&std::memcmp(read.data(),"immutable payload",17)==0);
        CHECK(j.durable_sequence()==1);CHECK(j.close());CHECK(ep.try_append({0,2},bytes(s))==Admission::Rejected);
    }
    {o.recovery_only=true;Journal j(root,o);CHECK(j.durable_sequence()==1);CHECK(j.inspect({0,1}).has_value());CHECK(j.read_verified({0,1}).size()==17);}
    {o.recovery_only=false;Journal j(root,o);auto& ep=j.endpoint();CHECK(ep.try_append({0,2},bytes("second"))==Admission::Accepted);CHECK(await(ep).position.sequence==2);}
    {o.epoch=2;bool reject=false;try{Journal j(root,o);}catch(...){reject=true;}CHECK(reject);}
}
static void backpressure(const fs::path& root){
    auto o=small_options();o.queue_items=4;o.control_reserve=1;
    Journal j(root,o);auto& ep=j.endpoint();
    for(unsigned i=1;i<=3;++i)CHECK(ep.try_append({0,i},bytes("data"))==Admission::Accepted);
    // Outstanding completion slots stay reserved even after requests leave the queue.
    CHECK(ep.try_append({0,4},bytes("data"))==Admission::Backpressure);
    CHECK(ep.try_append({0,4},bytes("control"),true)==Admission::Accepted);
    CHECK(ep.try_append({0,5},bytes("control"),true)==Admission::Backpressure);
    CHECK(j.close());for(unsigned i=1;i<=4;++i)CHECK(await(ep).outcome==Outcome::Durable);
    CHECK(ep.outstanding()==0);
}
static void rollover(const fs::path& root){
    auto o=small_options();o.segment_bytes=4608;o.write_chunk=31;
    {
        Journal j(root,o);auto& ep=j.endpoint();
        for(unsigned i=1;i<=6;++i){std::string s(2000,char('a'+i));CHECK(ep.try_append({0,i},bytes(s))==Admission::Accepted);
            CHECK(await(ep).position.sequence==i);}
        CHECK(j.close());
    }
    o.recovery_only=true;Journal j(root,o);CHECK(j.durable_sequence()==6);
    CHECK(j.inspect({0,6})->segment==2);CHECK(j.read_verified({0,6})==std::vector<std::byte>(2000,std::byte{'g'}));
}
static void multiple_producers(const fs::path& root){
    auto o=small_options();o.producers=2;o.max_log_bytes=131072;Journal j(root,o);
    auto producer=[&](unsigned lane){auto& ep=j.endpoint(lane);
        for(unsigned i=1;i<=20;++i){CHECK(ep.try_append({lane+1,i},bytes("event"))==Admission::Accepted);
            CHECK(await(ep).outcome==Outcome::Durable);}};
    auto a=std::async(std::launch::async,producer,0),b=std::async(std::launch::async,producer,1);a.get();b.get();
    CHECK(j.close());CHECK(j.durable_sequence()==40);
}
static void failures(const fs::path& root){
    auto o=small_options();o.fault=[](const char* point){if(std::string_view(point)=="after_write")throw std::runtime_error("injected");};
    {Journal j(root,o);auto& ep=j.endpoint();CHECK(ep.try_append({0,1},bytes("tail"))==Admission::Accepted);
        CHECK(await(ep).outcome==Outcome::Unknown);CHECK(!j.close());CHECK(j.durable_sequence()==0);}
    o.fault=[](const char*){};bool rejected=false;try{Journal j(root,o);}catch(...){rejected=true;}CHECK(rejected);
    o.recovery_only=true;Journal view(root,o);CHECK(view.unknown_tail());CHECK(view.durable_sequence()==0);CHECK(!view.inspect({0,1}));
}
static void ownership(const fs::path& root){
    auto o=small_options();Journal first(root,o);bool rejected=false;
    try{Journal second(root,o);}catch(...){rejected=true;}CHECK(rejected);
    auto& ep=first.endpoint();CHECK(ep.try_append({0,1},bytes("owner"))==Admission::Accepted);CHECK(await(ep).outcome==Outcome::Durable);
    auto other=std::async(std::launch::async,[&]{try{ep.try_append({0,2},bytes("wrong"));return false;}catch(const std::logic_error&){return true;}});CHECK(other.get());
}
static void slow_storage_does_not_block_admission(const fs::path& root){
    auto o=small_options();std::promise<void> started,release;auto began=started.get_future();auto proceed=release.get_future().share();
    bool first=true;o.fault=[&](const char* point){if(std::string_view(point)=="after_data_flush"&&first){first=false;started.set_value();proceed.wait();}};
    Journal j(root,o);auto& ep=j.endpoint();CHECK(ep.try_append({0,1},bytes("slow"))==Admission::Accepted);
    CHECK(began.wait_for(std::chrono::seconds(10))==std::future_status::ready);
    Completion c;CHECK(!ep.try_poll(c));CHECK(j.durable_sequence()==0);
    CHECK(ep.try_append({0,2},bytes("next"))==Admission::Accepted);
    release.set_value();CHECK(await(ep).outcome==Outcome::Durable);CHECK(await(ep).outcome==Outcome::Durable);CHECK(j.close());
}
static void configuration_bounds(const fs::path& root){
    Options impossible;impossible.producers=2;bool rejected=false;
    try{Journal j(root/"invalid",impossible);}catch(const std::invalid_argument&){rejected=true;}CHECK(rejected);
    auto o=small_options();Journal j(root/"valid",o);auto& ep=j.endpoint();std::string exact(o.max_payload,'a');
    CHECK(ep.try_append({0,1},bytes(exact))==Admission::Accepted);CHECK(await(ep).outcome==Outcome::Durable);
    exact.push_back('b');CHECK(ep.try_append({0,2},bytes(exact))==Admission::Rejected);
}
int main(int argc,char** argv){
    try{if(argc!=2)throw std::invalid_argument("isolated test directory required");fs::path root=fs::absolute(argv[1]);
        if(fs::exists(root))throw std::invalid_argument("fresh test directory required");fs::create_directories(root);
        format_test();lifecycle(root/"lifecycle");backpressure(root/"backpressure");rollover(root/"rollover");
        multiple_producers(root/"producers");failures(root/"failures");ownership(root/"ownership");
        slow_storage_does_not_block_admission(root/"slow");
        configuration_bounds(root/"bounds");
        std::cout<<"PASS 9 storage contract groups\n";return 0;
    }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
}

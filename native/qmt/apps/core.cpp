#include "runtime/local_bus.hpp"
#include "adapters/qmt/bridge_protocol.hpp"
#include "build_identity.hpp"
#include <nlohmann/json.hpp>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <vector>
#include <set>
#ifdef _WIN32
#include <io.h>
#include <fcntl.h>
#endif
using nlohmann::json;
static json parse_json(auto&& input){
 std::vector<std::set<std::string>> keys(66);
 return json::parse(input,[&](int depth,json::parse_event_t event,json& parsed){
  if(depth>64)throw std::runtime_error("JSON nesting limit exceeded");
  if(event==json::parse_event_t::object_start)keys[depth+1].clear();
  if(event==json::parse_event_t::key&&!keys[depth].insert(parsed.get<std::string>()).second)
   throw std::runtime_error("duplicate JSON key");
  return true;
 });
}
static void typed_payload(const json& value){
 if(value.is_number_float())throw std::runtime_error("raw float/oversized integer requires a typed scalar envelope");
 if(value.is_structured())for(const auto& child:value)typed_payload(child);
}
static std::uint64_t number(const json& j,const char* k,std::uint64_t lo,std::uint64_t hi){
 if(!j.contains(k)||!j[k].is_number_unsigned())throw std::runtime_error(std::string("unsigned field required: ")+k);
 auto n=j[k].get<std::uint64_t>();if(n<lo||n>hi)throw std::runtime_error(std::string("field out of range: ")+k);return n;
}
int main(int argc,char** argv){
 try{
  if(argc==2 && std::string(argv[1])=="--version"){
   std::cout<<json{{"schema","qmt.build.v1"},{"git_sha",QMT_GIT_SHA},{"source_hash",QMT_SOURCE_HASH},{"dependencies",QMT_DEPENDENCY_HASH},{"compiler",QMT_COMPILER},{"domain_engines_ready",false}}.dump()<<"\n";return 0;
  }
  if(argc!=3||std::string(argv[1])!="--config")throw std::runtime_error("usage: qmt-core --config FILE (offline bridge only)");
  std::ifstream file(argv[2]);if(!file)throw std::runtime_error("config missing");
  if(std::filesystem::file_size(argv[2])>65536)throw std::runtime_error("config too large");
  auto c=parse_json(file);
  const std::vector<std::string> keys={"schema","mode","profile_hash","source_epoch","shards","queue_capacity","pool_slots","allow_live"};
  if(c.size()!=keys.size())throw std::runtime_error("exact config schema required");
  for(auto& k:keys)if(!c.contains(k))throw std::runtime_error("missing config field");
  if(c["schema"]!="qmt.runtime.v1"||c["mode"]!="standalone"||!c["allow_live"].is_boolean()||c["allow_live"]!=false)throw std::runtime_error("only explicit offline standalone supported in P1");
  auto hash=c.at("profile_hash").get<std::string>();
  if(hash.size()!=64||hash.find_first_not_of("0123456789abcdef")!=std::string::npos)throw std::runtime_error("profile hash required");
  auto epoch=number(c,"source_epoch",1,UINT64_MAX);
  auto shards=number(c,"shards",1,256),capacity=number(c,"queue_capacity",1,65536),pool=number(c,"pool_slots",1,65536);
  if(shards*(capacity+2)>262144)throw std::runtime_error("total channel capacity budget exceeded");
#ifdef _WIN32
  _setmode(_fileno(stdin),_O_BINARY);_setmode(_fileno(stdout),_O_BINARY);
#endif
  qmt::LocalBus bus(shards,capacity,pool);
  std::mutex output_mutex;std::atomic<bool> failed{false};
  std::vector<std::thread> workers;
  try{for(std::size_t i=0;i<shards;++i)workers.emplace_back([&,i]{
   qmt::Envelope e;
   while(bus.queue(i).wait(e)){
    try{
     if(e.kind==qmt::Kind::Gap){
      std::lock_guard lock(output_mutex);qmt::write_frame(std::cout,json{{"schema","qmt.runtime-gap.v1"},{"prefix",e.prefix},{"shard",i}}.dump());continue;
     }
     auto record=json::parse(bus.pool().view(e.payload));
     // This is a transport observation, NOT an L2/L1 state transition.
     auto body=json{{"schema","qmt.runtime-observation.v1"},{"ordinal",e.ingress_ordinal},{"shard",i},{"record",record}}.dump();
     std::lock_guard lock(output_mutex);qmt::write_frame(std::cout,body);
    }catch(...){failed.store(true);}
    bus.pool().release(e.payload);
   }
  });}catch(...){bus.close();for(auto& w:workers)w.join();throw;}
  std::string error;
  try{
   std::string body;std::uint64_t expected=1;
   while(qmt::read_frame(std::cin,body)){
    auto j=parse_json(body);
    if(!j.is_object()||j.size()!=8||!j.contains("payload")||!j["payload"].is_object())throw std::runtime_error("exact bridge record schema required");
    typed_payload(j["payload"]);
    if(j.at("schema")!="qmt.bridge-record.v1"||j.at("profile_hash")!=hash)throw std::runtime_error("profile/schema mismatch");
    auto seq=number(j,"sequence",1,UINT64_MAX);
    if(seq!=expected++)throw std::runtime_error("source sequence gap/regression");
    if(number(j,"source_epoch",1,UINT64_MAX)!=epoch)throw std::runtime_error("stale source epoch");
    qmt::Envelope e;e.callback_seq=seq;e.origin_id=seq;e.source_epoch=epoch;
    e.symbol_id=static_cast<std::uint32_t>(number(j,"symbol_id",0,UINT32_MAX));
    auto kind=j.at("kind").get<std::string>();
    if(kind=="fact")e.kind=qmt::Kind::Fact;
    else if(kind=="progress")e.kind=qmt::Kind::SourceProgress;
    else if(kind=="ack")e.kind=qmt::Kind::StorageAck;
    else if(kind=="stop")e.kind=qmt::Kind::StopBarrier;
    else throw std::runtime_error("unknown control kind");
    e.prefix=number(j,"prefix",0,seq-1);
    if(!bus.offer(e,body)){error="bounded overload: admission stopped";break;}
   }
  }catch(const std::exception& ex){error=ex.what();}
  bus.close();for(auto& w:workers)w.join();
  std::cout.flush();
  if(bus.pool().outstanding()!=0)throw std::runtime_error("payload leak");
  if(!error.empty()||failed.load()){std::cerr<<json{{"status","FAIL"},{"error",error.empty()?"worker/output failure":error},{"accepted",bus.accepted()},{"rejected",bus.rejected()}}.dump()<<"\n";return 1;}
  return 0;
 }catch(const std::exception& e){std::cerr<<json{{"status","UNVERIFIED"},{"error",e.what()}}.dump()<<"\n";return 2;}
}

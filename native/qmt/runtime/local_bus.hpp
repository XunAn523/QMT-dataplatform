#pragma once
#include "contracts/event.hpp"
#include "runtime/bounded_channel.hpp"
#include "runtime/payload_pool.hpp"
#include <memory>
#include <vector>
namespace qmt {
class LocalBus {
 PayloadPool pool_;
 std::vector<std::unique_ptr<Channel<Envelope>>> queues_;
 std::uint64_t ordinal_{},accepted_{},rejected_{};bool stopped_{false};
 public:
 LocalBus(std::size_t shards,std::size_t capacity,std::size_t pool):pool_(pool){
  if(!shards||shards>256)throw std::invalid_argument("shards out of range");
  for(std::size_t i=0;i<shards;++i)queues_.push_back(std::make_unique<Channel<Envelope>>(capacity));
 }
 // Called only by the single ingress sequencer. All feeds of one symbol share this route.
 bool offer(Envelope e,std::string_view payload){
  if(stopped_)return false;
  e.ingress_ordinal=++ordinal_;e.logical_shard=e.symbol_id%queues_.size();
  auto& q=*queues_[e.logical_shard];auto handle=pool_.acquire(payload);
  if(handle){
   e.payload=*handle;
   if(q.offer(e,e.kind!=Kind::Fact)){++accepted_;return true;}
   pool_.release(*handle);
  }
  ++rejected_;
  // Overload cannot silently vanish: terminate admission, publish a prefix gap if
  // reserved space is available, and close every stream. Failure remains explicit.
  Envelope gap=e;gap.kind=Kind::Gap;gap.prefix=e.ingress_ordinal;gap.payload={};
  q.offer(gap,true);close();return false;
 }
 void close(){if(stopped_)return;stopped_=true;for(auto& q:queues_)q->close();}
 Channel<Envelope>& queue(std::size_t i){return *queues_.at(i);}
 PayloadPool& pool(){return pool_;}
 std::uint64_t accepted()const{return accepted_;}
 std::uint64_t rejected()const{return rejected_;}
};
}

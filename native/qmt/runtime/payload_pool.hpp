#pragma once
#include "contracts/event.hpp"
#include <atomic>
#include <array>
#include <cstring>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <limits>
namespace qmt {
static_assert(std::atomic<std::uint64_t>::is_always_lock_free,"Native runtime requires lock-free 64-bit atomics");
// State is one atomic (generation, reference count) pair: a stale handle cannot
// retain/release a newly reused slot. Immutable after publication; every reader owns a ref.
class PayloadPool {
 struct Slot { std::atomic<std::uint64_t> state{0}; std::array<char,4096> data{}; std::size_t size{}; };
 std::unique_ptr<Slot[]> slots_; std::size_t capacity_;
 static std::uint32_t refs(std::uint64_t s){return static_cast<std::uint32_t>(s);}
 static std::uint32_t generation(std::uint64_t s){return static_cast<std::uint32_t>(s>>32);}
 public:
 explicit PayloadPool(std::size_t n):slots_(std::make_unique<Slot[]>(n)),capacity_(n){if(!n)throw std::invalid_argument("empty pool");}
 std::optional<PayloadHandle> acquire(std::string_view data){
  if(data.size()>4096)return {};
  for(std::size_t i=0;i<capacity_;++i){
   auto& slot=slots_[i];auto s=slot.state.load(std::memory_order_acquire);
   if(refs(s)!=0 || generation(s)==std::numeric_limits<std::uint32_t>::max())continue;
   auto g=generation(s)+1; auto next=(std::uint64_t(g)<<32)|1;
   if(slot.state.compare_exchange_strong(s,next,std::memory_order_acq_rel)){
    std::memcpy(slot.data.data(),data.data(),data.size());slot.size=data.size();
    return PayloadHandle{static_cast<std::uint32_t>(i),g};
   }
  }return {};
 }
 bool retain(PayloadHandle h){
  if(h.index>=capacity_)return false;
  auto& a=slots_[h.index].state;auto s=a.load(std::memory_order_acquire);
  while(generation(s)==h.generation && refs(s)>0 && refs(s)<65535){
   if(a.compare_exchange_weak(s,s+1,std::memory_order_acq_rel))return true;
  }return false;
 }
 void release(PayloadHandle h){
  if(h.index>=capacity_)throw std::logic_error("invalid payload");
  auto& a=slots_[h.index].state;auto s=a.load(std::memory_order_acquire);
  while(generation(s)==h.generation && refs(s)>0){
   if(a.compare_exchange_weak(s,s-1,std::memory_order_acq_rel))return;
  }throw std::logic_error("stale or released payload");
 }
 std::string_view view(PayloadHandle h)const{
  if(h.index>=capacity_)throw std::logic_error("invalid payload");
  auto& slot=slots_[h.index];auto s=slot.state.load(std::memory_order_acquire);
  if(generation(s)!=h.generation || !refs(s))throw std::logic_error("stale payload");
  return {slot.data.data(),slot.size};
 }
 std::size_t outstanding()const{
  std::size_t n=0;for(std::size_t i=0;i<capacity_;++i)n+=(refs(slots_[i].state.load())!=0);return n;
 }
};
}

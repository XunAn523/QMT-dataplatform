#pragma once
#include <rigtorp/SPSCQueue.h>
#include <boost/lockfree/spsc_queue.hpp>
#include <atomic>
#include <cstdint>
#include <stdexcept>
#include <thread>
namespace qmt {
template<class T> class RigtorpQueue {
 rigtorp::SPSCQueue<T> q_;
 public:explicit RigtorpQueue(std::size_t n):q_(n){}
 bool push(const T& v){return q_.try_push(v);}
 bool pop(T& v){auto* p=q_.front();if(!p)return false;v=*p;q_.pop();return true;}
};
template<class T> class BoostQueue {
 boost::lockfree::spsc_queue<T> q_;
 public:explicit BoostQueue(std::size_t n):q_(n){}
 bool push(const T& v){return q_.push(v);}
 bool pop(T& v){return q_.pop(v);}
};
// Sole producer owns close(). Consumer drains accepted records before EOF.
// Same FIFO for controls/data, so control reserve does not overtake facts.
template<class T,template<class> class Queue=RigtorpQueue> class Channel {
 Queue<T> q_;const std::size_t data_capacity_,total_;
 alignas(64) std::atomic<std::uint64_t> written_{0};
 alignas(64) std::atomic<std::uint64_t> read_{0};
 std::atomic<std::uint64_t> wake_{0};
 std::atomic<bool> closed_{false};
 std::atomic<std::uint64_t> producer_{0},consumer_{0};
 static std::uint64_t thread_token(){static std::atomic<std::uint64_t> next{1};thread_local const auto id=next.fetch_add(1);return id;}
 static void own(std::atomic<std::uint64_t>& owner){auto id=thread_token();std::uint64_t zero=0;owner.compare_exchange_strong(zero,id);if(owner.load()!=id)throw std::logic_error("SPSC endpoint owner changed");}
 void producer(){own(producer_);}
 void consumer(){own(consumer_);}
 public:
 explicit Channel(std::size_t n,std::size_t reserve=2):q_(n+reserve),data_capacity_(n),total_(n+reserve){if(!n||!reserve)throw std::invalid_argument("bounded capacity and control reserve required");}
 bool offer(const T& value,bool control=false){
  producer();if(closed_.load(std::memory_order_acquire))return false;
  auto count=written_.load(std::memory_order_relaxed)-read_.load(std::memory_order_acquire);
  if(count>=(control?total_:data_capacity_) || !q_.push(value))return false;
  written_.fetch_add(1,std::memory_order_release);
  wake_.fetch_add(1,std::memory_order_release);wake_.notify_one();return true;
 }
 bool poll(T& value){
  consumer();if(!q_.pop(value))return false;
  read_.fetch_add(1,std::memory_order_release);return true;
 }
 bool wait(T& value){
  for(;;){
   auto version=wake_.load(std::memory_order_acquire);
   if(poll(value))return true;
   if(closed_.load(std::memory_order_acquire)){
    if(poll(value))return true;return false;
   }
   wake_.wait(version,std::memory_order_acquire);
  }
 }
 void close(){producer();closed_.store(true,std::memory_order_release);wake_.fetch_add(1,std::memory_order_release);wake_.notify_all();}
 std::uint64_t accepted()const{return written_.load();}
 std::uint64_t consumed()const{return read_.load();}
};
}

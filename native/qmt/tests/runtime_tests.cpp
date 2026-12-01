#include "runtime/local_bus.hpp"
#include "adapters/qmt/bridge_protocol.hpp"
#include <iostream>
#include <sstream>
#include <chrono>
#include <future>
#define CHECK(x) do{if(!(x))throw std::runtime_error(#x);}while(false)
template<template<class>class Q> void channel_test(){
 qmt::Channel<int,Q> q(2);CHECK(q.offer(1));CHECK(q.offer(2));CHECK(!q.offer(3));
 CHECK(q.offer(4,true));CHECK(q.offer(5,true));CHECK(!q.offer(6,true));q.close();CHECK(!q.offer(7));
 int x;for(int n:{1,2,4,5}){CHECK(q.wait(x));CHECK(x==n);}CHECK(!q.wait(x));CHECK(q.accepted()==q.consumed());
 qmt::Channel<int,Q> stress(31);std::uint64_t consumed=0;
 std::thread reader([&]{int n;while(stress.wait(n)){if(n!=static_cast<int>(consumed))std::terminate();++consumed;}});
 for(int i=0;i<100000;++i){while(!stress.offer(i))std::this_thread::yield();}
 stress.close();reader.join();CHECK(consumed==100000);
 qmt::Channel<int,Q> idle(2);
 auto waiter=std::async(std::launch::async,[&]{int n;return idle.wait(n);});
 std::this_thread::sleep_for(std::chrono::milliseconds(5));idle.close();
 CHECK(waiter.wait_for(std::chrono::seconds(1))==std::future_status::ready);CHECK(!waiter.get());
 qmt::Channel<int,Q> owned(2);CHECK(owned.offer(1));
 auto other=std::async(std::launch::async,[&]{try{owned.offer(2);return false;}catch(const std::logic_error&){return true;}});
 CHECK(other.get());owned.close();CHECK(owned.wait(x));CHECK(!owned.wait(x));
}
void pool_test(){
 qmt::PayloadPool p(1);auto h=p.acquire("exact");CHECK(h);CHECK(p.retain(*h));p.release(*h);
 CHECK(!p.acquire("other"));CHECK(p.view(*h)=="exact");p.release(*h);
 auto newer=p.acquire("new");CHECK(newer);CHECK(newer->generation!=h->generation);CHECK(!p.retain(*h));
 bool thrown=false;try{p.release(*h);}catch(const std::logic_error&){thrown=true;}CHECK(thrown);
 CHECK(p.view(*newer)=="new");p.release(*newer);CHECK(p.outstanding()==0);
 CHECK(!p.acquire(std::string(4097,'a')));
 auto shared=p.acquire("immutable");CHECK(shared);
 std::vector<std::thread> readers;
 for(int i=0;i<8;++i){CHECK(p.retain(*shared));readers.emplace_back([&]{
  for(int n=0;n<10000;++n)if(p.view(*shared)!="immutable")std::terminate();p.release(*shared);
 });}
 p.release(*shared);for(auto& reader:readers)reader.join();CHECK(p.outstanding()==0);
}
void bus_test(){
 qmt::LocalBus bus(2,2,10);qmt::Envelope e;e.symbol_id=7;
 CHECK(bus.offer(e,"one"));CHECK(bus.offer(e,"two"));CHECK(!bus.offer(e,"three"));CHECK(!bus.offer(e,"four"));
 qmt::Envelope r;CHECK(bus.queue(1).wait(r));CHECK(r.ingress_ordinal==1);bus.pool().release(r.payload);
 CHECK(bus.queue(1).wait(r));CHECK(r.ingress_ordinal==2);bus.pool().release(r.payload);
 CHECK(bus.queue(1).wait(r));CHECK(r.kind==qmt::Kind::Gap&&r.prefix==3);CHECK(!bus.queue(1).wait(r));
 CHECK(!bus.queue(0).wait(r));CHECK(bus.accepted()==2&&bus.rejected()==1&&bus.pool().outstanding()==0);
 // Controls can fill the reserve: rejection and EOF must still be observable.
 qmt::LocalBus congested(1,1,8);e.kind=qmt::Kind::StorageAck;
 CHECK(congested.offer(e,"ack1"));CHECK(congested.offer(e,"ack2"));CHECK(congested.offer(e,"ack3"));
 CHECK(!congested.offer(e,"ack4"));int count=0;
 while(congested.queue(0).wait(r)){CHECK(r.kind==qmt::Kind::StorageAck);congested.pool().release(r.payload);++count;}
 CHECK(count==3&&congested.rejected()==1&&congested.pool().outstanding()==0);
 qmt::LocalBus exhausted(1,4,1);e.kind=qmt::Kind::Fact;
 CHECK(exhausted.offer(e,"data"));CHECK(!exhausted.offer(e,"no-slot"));
 CHECK(exhausted.queue(0).wait(r));exhausted.pool().release(r.payload);
 CHECK(exhausted.queue(0).wait(r)&&r.kind==qmt::Kind::Gap);CHECK(!exhausted.queue(0).wait(r));
 CHECK(exhausted.pool().outstanding()==0);
}
void frame_test(){
 std::stringstream s;qmt::write_frame(s,"123");std::string value;CHECK(qmt::read_frame(s,value));CHECK(value=="123");CHECK(!qmt::read_frame(s,value));
 for(auto bad:{std::string("QMT"),std::string("BAD!1234"),std::string("QMT1\x02\0\0\0X",9)}){
  std::stringstream in(bad);bool threw=false;try{qmt::read_frame(in,value);}catch(...){threw=true;}CHECK(threw);
 }
}
int main(){try{channel_test<qmt::RigtorpQueue>();channel_test<qmt::BoostQueue>();pool_test();bus_test();frame_test();
 std::cout<<"PASS: both queues, saturation/control FIFO, 200000 transfers, close/wake, payload reuse, gap, framing\n";return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}}

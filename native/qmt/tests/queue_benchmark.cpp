#include "runtime/bounded_channel.hpp"
#include <nlohmann/json.hpp>
#include <algorithm>
#include <chrono>
#include <ctime>
#include <iostream>
#include <vector>
#include <atomic>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#endif
using Clock=std::chrono::steady_clock;
struct Item{std::uint64_t sequence;Clock::time_point start;};
static int pin(unsigned group,unsigned cpu){
#ifdef _WIN32
 if(cpu>=64||group>=GetActiveProcessorGroupCount()||cpu>=GetActiveProcessorCount(static_cast<WORD>(group)))throw std::runtime_error("CPU placement out of range");
 GROUP_AFFINITY affinity{};affinity.Group=static_cast<WORD>(group);affinity.Mask=KAFFINITY(1)<<cpu;
 if(!SetThreadGroupAffinity(GetCurrentThread(),&affinity,nullptr))throw std::runtime_error("CPU pin failed");
 PROCESSOR_NUMBER processor{static_cast<WORD>(group),static_cast<BYTE>(cpu),0};USHORT node{};
 if(!GetNumaProcessorNodeEx(&processor,&node))throw std::runtime_error("NUMA lookup failed");return node;
#else
 (void)group;(void)cpu;return -1;
#endif
}
static double cpu_seconds(){
#ifdef _WIN32
 FILETIME created{},exited{},kernel{},user{};
 if(!GetProcessTimes(GetCurrentProcess(),&created,&exited,&kernel,&user))throw std::runtime_error("CPU clock failed");
 auto ticks=[](FILETIME t){return (std::uint64_t(t.dwHighDateTime)<<32)|t.dwLowDateTime;};return (ticks(kernel)+ticks(user))*1e-7;
#else
 return double(std::clock())/CLOCKS_PER_SEC;
#endif
}
unsigned producer_group=0,producer_cpu=0,consumer_group=0,consumer_cpu=2;
template<template<class> class Q> nlohmann::json run(const char* name){
 constexpr int n=100000; qmt::Channel<Item,Q> q(1024);
 std::vector<std::int64_t> latency;latency.reserve(n);std::atomic<bool> ready{false};bool ordered=true;
 const int producer_node=pin(producer_group,producer_cpu);int consumer_node=-1;std::string error;
 std::thread consumer([&]{
 try{consumer_node=pin(consumer_group,consumer_cpu);}catch(const std::exception& e){error=e.what();ready=true;return;}
 ready=true;Item v;int expected=0;while(q.wait(v)){
  if(v.sequence!=static_cast<std::uint64_t>(expected++))ordered=false;
  latency.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-v.start).count());
 }});
 while(!ready.load())std::this_thread::yield();
 if(!error.empty()){consumer.join();throw std::runtime_error(error);}
 auto cpu=cpu_seconds();auto begin=Clock::now();std::uint64_t rejected=0;
 // Only this synthetic saturation probe retries; production SDK admission must not.
 for(int i=0;i<n;++i){Item v{static_cast<std::uint64_t>(i),Clock::now()};while(!q.offer(v)){++rejected;std::this_thread::yield();}}
 q.close();consumer.join();auto end=Clock::now();
 if(!ordered||latency.size()!=n)throw std::runtime_error("queue lost or reordered records");
 std::sort(latency.begin(),latency.end());
 return {{"queue",name},{"count",n},{"ordered",ordered},{"seconds",std::chrono::duration<double>(end-begin).count()},
 {"process_cpu_seconds",cpu_seconds()-cpu},{"p50_ns",latency[n/2]},{"p99_ns",latency[n*99/100]},
 {"p999_ns",latency[n*999/1000]},{"full_retries",rejected},{"capacity",1024},{"batch",1},
 {"producer_group",producer_group},{"producer_cpu",producer_cpu},{"consumer_group",consumer_group},{"consumer_cpu",consumer_cpu},
 {"producer_numa",producer_node},{"consumer_numa",consumer_node},{"affinity",producer_node<0?"UNVERIFIED":"PINNED"},{"scope","developer_queue_microbenchmark"}};
}
int main(int argc,char** argv){try{
 for(int i=1;i<argc;i+=2){
  if(i+1==argc)throw std::runtime_error("placement option requires a value");
  const std::string key=argv[i];std::size_t used=0;auto value=std::stoul(argv[i+1],&used);
  if(used!=std::string(argv[i+1]).size()||value>65535)throw std::runtime_error("invalid placement");
  if(key=="--producer-group")producer_group=static_cast<unsigned>(value);
  else if(key=="--producer-cpu")producer_cpu=static_cast<unsigned>(value);
  else if(key=="--consumer-group")consumer_group=static_cast<unsigned>(value);
  else if(key=="--consumer-cpu")consumer_cpu=static_cast<unsigned>(value);
  else throw std::runtime_error("unknown placement option");
 }
 std::cout<<nlohmann::json{{"rigtorp",run<qmt::RigtorpQueue>("rigtorp")},{"boost",run<qmt::BoostQueue>("boost")},{"target_9995wx","UNVERIFIED"},{"cross_numa","UNVERIFIED"}}.dump(2)<<"\n";return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}}

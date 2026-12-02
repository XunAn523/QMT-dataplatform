#include "delivery/publisher.hpp"
#include "delivery/inproc_spsc.hpp"
#include "delivery/mock.hpp"
#ifdef _WIN32
#include "delivery/win_shm_spsc.hpp"
#endif
#include "adapters/qmt/l2_json.hpp"
#include <atomic>
#include <iostream>
#include <thread>
using namespace qmt::delivery;
namespace wire=qmt::l2::wire;
static unsigned checks=0;
static void require(bool value){++checks;if(!value)throw std::runtime_error("publisher assertion "+std::to_string(checks));}
template<class F> static void rejected(F call){bool caught=false;try{call();}catch(const std::exception&){caught=true;}require(caught);}
int main(){
 try{
    auto policy=mock_policy(100,true);qmt::l2::Limits limits;limits.symbols=100;
    qmt::l2::Lane lane(policy,limits,0,"stress-epoch",true,false);TimingObserver observer;lane.set_observer(&observer);
    auto in=mock_input(policy,0);auto first=lane.ingest(in,in.received).outputs.at(0);
    unsigned a=0,b=0,retries=0,state=1;
    Publisher retry({
      {[&](auto,bool){++a;return true;},[]{return true;}},
      {[&](auto,bool){if(retries++<3)return false;++b;return true;},[]{return true;}}
    },[&]{return state;},1);
    require(retry.publish(first,1,0,ticks()));require(a==1&&b==1&&retry.waits()==3);
    state=0;require(!retry.publish(first,2,0,ticks()));require(retry.sequence()==1);
    retry.control(Kind::Start,2);require(retry.sequence()==2);
    state=2;rejected([&]{retry.publish(first,3,0,ticks());});require(a==2&&b==2);
    unsigned committed=0;
    Publisher failure({
      {[&](auto,bool){++committed;return true;},[]{return true;}},
      {[](auto,bool){return false;},[]{return false;}}
    },[]{return 1U;},2);
    rejected([&]{failure.publish(first,1,0,ticks());});require(committed==1);
#ifdef _WIN32
    {
        auto name="qmt.copy."+std::to_string(GetCurrentProcessId())+"."+std::to_string(ticks());
        WinShmSpsc producer(name,true,2),reader(name,false);
        std::vector<std::byte> bytes(65536),copy(65536);auto frame=Encoder(bytes).encode(first,Stamp{1});
        require(producer.try_push(frame));std::size_t size=0;
        rejected([&]{reader.try_copy(std::span(copy).first(8),size);});
        require(reader.try_copy(copy,size));require(wire::public_book(decode(BookView(std::span<const std::byte>(copy).first(size))),true)==wire::public_book(first,true));
        require(!reader.try_copy(copy,size));producer.close();require(reader.drained());
    }
#endif

    InprocSpsc left(2),right(2);std::atomic<bool> stop{false},bad{false},blocked{false};
    std::vector<wire::json> one,two,expected;
    auto consume=[&](InprocSpsc& queue,std::vector<wire::json>& values,bool slow){
        try{
            std::uint64_t sequence=0;
            while(!stop.load()){
                auto lease=queue.try_acquire();if(!lease){if(queue.drained())break;pause();continue;}
                auto& view=lease->view();if(view.sequence()!=++sequence)throw std::runtime_error("sequence");
                if(slow&&sequence==1){while(!blocked.load()&&!stop.load())pause();std::this_thread::sleep_for(std::chrono::milliseconds(30));}
                values.push_back({{"kind",static_cast<unsigned>(view.kind())},{"book",wire::public_book(decode(view),true)}});
            }
        }catch(...){bad=true;stop=true;}
    };
    std::thread consumer_a([&]{consume(left,one,true);}),consumer_b([&]{consume(right,two,false);});
    Publisher publisher({
      {[&](auto value,bool control){auto accepted=left.try_push(value,control);if(!accepted)blocked=true;return accepted;},[&]{return !bad.load();}},
      {[&](auto value,bool control){return right.try_push(value,control);},[&]{return !bad.load();}}
    },[]{return 1U;},3);
    try{
        publisher.control(Kind::Start,0);
        for(std::uint64_t n=0;n<100;++n){
            auto input=mock_input(policy,n);
            auto outputs=n==0?std::vector<qmt::l2::PublicBook>{first}:lane.ingest(input,input.received).outputs;
            for(auto& book:outputs){expected.push_back(wire::public_book(book,true));publisher.publish(book,n+1,0,ticks());}
        }
        auto gap=lane.gap({},"TEST_GLOBAL_GAP",34202LL*1000000000);
        require(gap.outputs.size()==100);
        for(std::size_t n=0;n<gap.outputs.size();++n){
            expected.push_back(wire::public_book(gap.outputs[n],true));publisher.publish(gap.outputs[n],101,n,ticks());
        }
        publisher.control(Kind::End,102);left.close();right.close();
    }catch(...){stop=true;consumer_a.join();consumer_b.join();throw;}
    consumer_a.join();consumer_b.join();
    require(!bad.load());require(publisher.waits()>0);require(one==two);require(one.size()==202);
    require(one.front()["kind"]==static_cast<unsigned>(Kind::Start)&&one.back()["kind"]==static_cast<unsigned>(Kind::End));
    for(std::size_t i=0;i<expected.size();++i)require(one[i+1]["book"]==expected[i]);
    // Gap is a new delivery even though every per-stock business sequence stays unchanged.
    require(expected[0]["book_sequence"]==expected[100]["book_sequence"]);
    std::cout<<wire::json{{"status","PASS"},{"assertions",checks},{"stocks",100},{"consumers",2},{"book_updates",200},
        {"scope","bounded functional fanout; not multi-consumer performance acceptance"}}.dump()<<'\n';return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
}

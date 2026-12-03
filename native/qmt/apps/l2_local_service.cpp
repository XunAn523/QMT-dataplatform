#include "runtime/l2_service.hpp"
#include "delivery/inproc_spsc.hpp"
#include "delivery/win_shm_spsc.hpp"
#include "delivery/source_gate.hpp"
#include "delivery/publisher.hpp"
#include "delivery/timing_profile.hpp"
#include "build_identity.hpp"
#include <atomic>
#include <fstream>
#include <iostream>
#include <thread>

namespace wire=qmt::l2::wire;
using namespace qmt::delivery;
using qmt::runtime::L2Step;
struct Reply {std::vector<L2Step> steps;bool batch{},terminal{};std::uint64_t through{},full_retries{};};
struct Threads {
    std::atomic<bool> stop{false};
    std::vector<std::thread> values;
    ~Threads(){stop=true;for(auto& value:values)if(value.joinable())value.join();}
    void join(){for(auto& value:values)if(value.joinable())value.join();}
};
static bool read_frame(std::string& line) {
    line.clear();char c;while(std::cin.get(c)){if(c=='\n')return true;if(line.size()==4*1024*1024)throw std::length_error("local request limit");line+=c;}
    if(std::cin.bad())throw std::runtime_error("local input failed");return !line.empty();
}
int main(int argc,char** argv) {
 try {
    if(argc==2&&std::string(argv[1])=="--version"){
        std::cout<<wire::json{{"schema","qmt.l2.build.v1"},{"source_hash",QMT_SOURCE_HASH},{"mode","standalone_local_delivery"},
          {"baseline","9c3c6548c51f20b4a4bb97e730b0687c313955b2"}}.dump()<<'\n';return 0;
    }
    std::string backend,channel,gate_name,samples,trace_path,timing_name="normal";std::size_t capacity=1024;
    for(int i=1;i<argc;i+=2){if(i+1==argc)throw std::invalid_argument("option value");std::string key=argv[i],value=argv[i+1];
        if(key=="--backend")backend=value;else if(key=="--channel")channel=value;else if(key=="--gate")gate_name=value;
        else if(key=="--capacity")capacity=std::stoull(value);else if(key=="--samples")samples=value;
        else if(key=="--trace")trace_path=value;
        else if(key=="--timing")timing_name=value;else throw std::invalid_argument("local option");
    }
    if((backend!="inproc_spsc"&&backend!="win_shm_spsc")||!capacity||capacity>4096||gate_name.empty())
        throw std::invalid_argument("local profile");
    SourceGate gate(gate_name,false);
    TimingProfile timing(timing_name);timing.apply(0);
    InprocSpsc gateway(capacity);
    std::unique_ptr<InprocSpsc> local;std::unique_ptr<WinShmSpsc> shared;
    if(backend=="inproc_spsc")local=std::make_unique<InprocSpsc>(capacity);
    else shared=std::make_unique<WinShmSpsc>(channel,true,capacity);
    rigtorp::SPSCQueue<std::unique_ptr<Reply>> replies(2);
    std::atomic<bool> done{false},failed{false};
    std::atomic<std::uint64_t> local_received{0},local_books{0};
    struct Sample {std::uint64_t seq,formed,ready,received,input;};
    std::vector<Sample> measured;std::size_t sample_count=0;
    if(!samples.empty())measured.resize(1000000); // Fault/touch the bounded sample storage before ingress.
    TraceBuffer<ProducerSample> producer_trace(trace_path.empty()?"":trace_path+".producer.csv");
    TraceBuffer<ReceiverSample> receiver_trace(trace_path.empty()||!local?"":trace_path+".receiver.csv");
    QueueTrace queue_trace;
    Threads threads;
    threads.values.emplace_back([&]{while(!threads.stop.load()&&!done.load()){
        if(!gate.owner_alive()){failed=true;gate.revoke();break;}Sleep(1);
    }});
    if(local)threads.values.emplace_back([&]{
        try {timing.apply(1);std::uint64_t expected=0;while(!threads.stop.load()){
            std::uint64_t observed=0;
            auto lease=local->try_acquire(receiver_trace.enabled()?&observed:nullptr);if(!lease){if(local->drained())break;pause();continue;}
            auto received=ticks();const auto& v=lease->view();
            if(gate.state()==2||!gate.owner_alive())throw std::runtime_error("local source revoked");
            if(v.sequence()!=++expected)throw std::runtime_error("local delivery sequence gap");
            if(v.kind()==Kind::Book&&gate.state()!=1)throw std::runtime_error("local book before source readiness");
            if(receiver_trace.enabled())receiver_trace.add({v.sequence(),observed,received,ticks()});
            if(v.kind()==Kind::Book&&gate.state()==1)++local_books;
            if(v.kind()==Kind::Book&&gate.state()==1&&!samples.empty()){
                if(sample_count==measured.size())throw std::runtime_error("sample budget");
                measured[sample_count++]={v.sequence(),v.formed(),v.ready(),received,get<std::uint64_t>(v.bytes(),24)};
            }
            local_received.store(v.sequence());
        }}catch(...){failed=true;gate.revoke();}
    });
    threads.values.emplace_back([&]{
        try {
            timing.apply(2);std::uint64_t consumed=0;
            auto consume=[&]{
                auto lease=gateway.try_acquire();if(!lease)return false;
                auto received=ticks();const auto& v=lease->view();
                if(v.sequence()!=++consumed)throw std::runtime_error("gateway delivery sequence");
                wire::json value={{"kind",static_cast<unsigned>(v.kind())},{"sequence",v.sequence()},
                    {"input_ordinal",get<std::uint64_t>(v.bytes(),24)},{"received_ticks",received},
                    {"formed_ticks",v.formed()},{"ready_ticks",v.ready()},{"clock_frequency",frequency()}};
                if(v.kind()==Kind::Book&&gate.state()==1)value["book"]=wire::public_book(decode(v),true);
                else if(v.kind()==Kind::Book)return true;
                else value["epoch"]=v.text(176);
                std::cout<<wire::json{{"delivery",std::move(value)}}.dump(-1,' ',true)<<'\n'<<std::flush;
                if(!std::cout)throw std::runtime_error("gateway pipe failed");return true;
            };
            while(!threads.stop.load()){
                if(consume())continue;
                if(auto* item=replies.front()){
                    auto reply=std::move(*item);replies.pop();
                    while(consumed<reply->through){if(!consume()){if(threads.stop.load())return;pause();}}
                    wire::json response;
                    if(reply->batch){response["batch"]=wire::json::array();for(auto& step:reply->steps)response["batch"].push_back(step.response());}
                    else response=reply->steps.at(0).response();
                    if(reply->terminal&&local){
                        while(local_received.load()<reply->through){if(failed.load()||threads.stop.load())throw std::runtime_error("local receipt failed");pause();}
                        response["delivery"]["received"]=local_received.load();response["delivery"]["books"]=local_books.load();
                    }
                    if(reply->terminal){
                        response["delivery"]["full_retries"]=reply->full_retries;
                        response["delivery"]["timing_profile"]=timing_name;
                        response["delivery"]["cpu_roles"]=wire::json::array();
                        for(auto cpu:timing.cpus())response["delivery"]["cpu_roles"].push_back({{"group",cpu.group},{"cpu",cpu.index},{"efficiency",cpu.efficiency}});
                    }
                    auto text=response.dump(-1,' ',true);if(text.size()>=16*1024*1024)throw std::runtime_error("local response limit");
                    std::cout<<text<<'\n'<<std::flush;if(!std::cout)throw std::runtime_error("response pipe failed");
                }else if(done.load()&&gateway.drained())break;else pause();
            }
        }catch(...){failed=true;gate.revoke();}
    });
    HANDLE peer=nullptr;
    auto alive=[&]{
        if(failed.load())return false;
        if(!shared)return true;
        auto pid=shared->peer_pid();if(!pid)return true; // Capacity/deadline enforces required attachment.
        if(!peer)peer=OpenProcess(SYNCHRONIZE,FALSE,static_cast<DWORD>(pid));
        return peer&&WaitForSingleObject(peer,0)==WAIT_TIMEOUT;
    };
    struct PeerCloser {HANDLE& handle;~PeerCloser(){if(handle)CloseHandle(handle);}} closer{peer};
    Publisher publisher({
      {[&](auto bytes,bool control){auto* trace=producer_trace.enabled()?&queue_trace:nullptr;
          return shared?shared->try_push(bytes,control,trace):local->try_push(bytes,control,trace);},alive},
      {[&](auto bytes,bool control){return gateway.try_push(bytes,control);},[&]{return !failed.load();}}
    },[&]{return gate.state();},ticks());
    if(producer_trace.enabled())publisher.set_trace([&](PublishTrace stamp){if(stamp.target==0)producer_trace.add({stamp,queue_trace});});
    qmt::runtime::L2Service service;std::string line;std::uint64_t input_ordinal=0;bool started=false,ended=false;
    try {
        while(read_frame(line)){
            if(gate.state()==2||failed.load())throw std::runtime_error("source or output revoked");
            auto request=wire::json::parse(line,[](int depth,wire::json::parse_event_t,wire::json&){if(depth>64)throw std::invalid_argument("local JSON depth");return true;});
            auto reply=std::make_unique<Reply>();reply->batch=request.value("op","")=="batch";
            auto items=reply->batch?request.at("requests"):wire::json::array({request});
            if(!items.is_array()||items.empty()||items.size()>16)throw std::invalid_argument("local batch bound");
            if(reply->batch){
                const auto& first=items[0].at("input");
                for(const auto& item:items)if(item.at("op")!="ingest"||item.at("input").at("source_session_id")!=first.at("source_session_id")||
                    item.at("input").at("source_generation")!=first.at("source_generation"))throw std::invalid_argument("local batch crosses epoch");
            }
            for(const auto& item:items){
                std::optional<std::pair<std::string,qmt::l2::Sequence>> previous;if(service.lane())previous=service.lane()->epoch();
                auto step=service.step(item);input_ordinal=step.ordinal;auto op=item.at("op").get<std::string>();
                step.first_delivery=publisher.sequence()+1;
                if(step.configured){publisher.control(started?Kind::Epoch:Kind::Start,step.ordinal,item.value("book_epoch",""));started=true;}
                else if(!step.error){
                    if(service.lane()->epoch()!=previous)publisher.control(Kind::Epoch,step.ordinal);
                    if(op=="clear")publisher.control(Kind::Clear,step.ordinal);
                    if(op=="end"){publisher.control(Kind::End,step.ordinal);ended=true;reply->terminal=true;}
                    if(step.result)for(std::size_t i=0;i<step.result->outputs.size();++i)
                        publisher.publish(step.result->outputs[i],step.ordinal,i,step.ready);
                }
                step.last_delivery=publisher.sequence();if(step.last_delivery<step.first_delivery)step.first_delivery=0;
                reply->steps.push_back(std::move(step));
            }
            reply->through=publisher.sequence();
            reply->full_retries=publisher.waits();
            auto deadline=ticks()+frequency()*5;
            while(!replies.try_push(std::move(reply))){
                if(failed.load()||gate.state()==2||ticks()>deadline)throw std::runtime_error("archive response backpressure deadline");pause();
            }
            if(ended)break;
        }
        if(started&&!ended&&gate.state()!=2)publisher.control(Kind::End,input_ordinal);
        gateway.close();if(local)local->close();
        if(shared){
            shared->close();auto deadline=ticks()+frequency()*5;
            while(!shared->drained()){if(!alive()||ticks()>deadline)throw std::runtime_error("required consumer did not drain");pause();}
        }
        done=true;
        threads.join();
        if(failed.load())throw std::runtime_error("background delivery failure");
        save_producer(producer_trace);save_receiver(receiver_trace);
        if(!samples.empty()&&local){
            std::ofstream output(samples);output<<"sequence,formed_ticks,ready_ticks,received_ticks,input_ordinal\n";
            for(std::size_t i=0;i<sample_count;++i){auto& s=measured[i];output<<s.seq<<','<<s.formed<<','<<s.ready<<','<<s.received<<','<<s.input<<'\n';}
            output.close();if(!output)throw std::runtime_error("sample file failed");
        }
        return 0;
    }catch(...){gate.revoke();if(shared)shared->abort();throw;}
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 2;}
}

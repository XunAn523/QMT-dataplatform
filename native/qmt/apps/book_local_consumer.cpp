#include "delivery/win_shm_spsc.hpp"
#include "delivery/source_gate.hpp"
#include "delivery/book_encoder.hpp"
#include "delivery/timing_profile.hpp"
#include "delivery/opt_timing.hpp"
#include "adapters/qmt/l2_json.hpp"
#include "build_identity.hpp"
#include <fstream>
#include <iostream>
#include <memory>

using namespace qmt::delivery;
namespace wire=qmt::l2::wire;
int main(int argc,char** argv){
 try{
    if(argc==2&&std::string(argv[1])=="--version"){std::cout<<wire::json{{"source_hash",QMT_SOURCE_HASH},{"mode","local_book_consumer"}}.dump()<<'\n';return 0;}
    std::string channel,gate_name,output,timing_name="normal",ready_file,trace_path,opt_profile;unsigned hold_ms=0;bool samples_only=false,copy=false;
    for(int i=1;i<argc;i+=2){if(i+1==argc)throw std::invalid_argument("consumer option");std::string key=argv[i],value=argv[i+1];
        if(key=="--channel")channel=value;else if(key=="--gate")gate_name=value;else if(key=="--output")output=value;
        else if(key=="--hold-ms")hold_ms=static_cast<unsigned>(std::stoul(value));
        else if(key=="--timing")timing_name=value;
        else if(key=="--ready-file")ready_file=value;
        else if(key=="--opt-profile")opt_profile=value;
        else if(key=="--trace")trace_path=value;
        else if(key=="--samples-only"||key=="--copy"){
            if(value!="true"&&value!="false")throw std::invalid_argument("consumer boolean");
            (key=="--copy"?copy:samples_only)=value=="true";
        }else throw std::invalid_argument("unknown consumer option");}
    if(output.empty()||hold_ms>2000)throw std::invalid_argument("consumer configuration");
    if(copy&&!trace_path.empty())throw std::invalid_argument("trace requires borrowed view");
    TraceBuffer<ReceiverSample> receiver_trace(trace_path.empty()?"":trace_path+".receiver.csv");
    SourceGate gate(gate_name,false);std::unique_ptr<WinShmSpsc> queue;
    TimingProfile timing(timing_name);timing.apply(1);
    std::unique_ptr<opt::Plan> schedule;
    opt::Evidence proof;
    std::vector<unsigned> observed_cpus;
    if(!opt_profile.empty()){
        opt::check(opt_profile==opt::requested()&&timing_name=="normal"&&samples_only&&!copy&&
                   trace_path=="trace"&&ready_file=="ready.json"&&!hold_ms,"invalid OPT3 reader mode");
        schedule=std::make_unique<opt::Plan>(opt_profile);
        observed_cpus.resize(4553);
    }
    opt::Binding binding(schedule.get(),&proof,opt::reader);
    struct Sample{std::uint64_t sequence,formed,ready,received,input;};
    std::vector<Sample> samples;if(samples_only)samples.resize(1000000);
    std::vector<std::byte> copied;if(copy)copied.resize(max_frame_bytes);
    auto deadline=ticks()+frequency()*10;
    while(!queue){try{queue=std::make_unique<WinShmSpsc>(channel,false);}catch(...){if(ticks()>deadline)throw;Sleep(1);}}
    HANDLE peer=OpenProcess(SYNCHRONIZE,FALSE,static_cast<DWORD>(queue->peer_pid()));
    if(!peer)throw std::runtime_error("producer unavailable");
    struct Close{HANDLE value;~Close(){CloseHandle(value);}} close{peer};
    if(!ready_file.empty()){
        std::ofstream ready(ready_file);ready<<wire::json{{"ready",true},{"pid",GetCurrentProcessId()}}.dump();
        ready.close();if(!ready)throw std::runtime_error("consumer handshake output failed");
    }
    std::ofstream rows(output);if(!rows)throw std::runtime_error("consumer output");
    std::uint64_t expected=1,books=0;bool ended=false;
    for(;;){
        if(gate.state()==2||!gate.owner_alive())throw std::runtime_error("source revoked or owner exited");
        if(WaitForSingleObject(peer,0)!=WAIT_TIMEOUT)throw std::runtime_error("producer exited");
        std::optional<WinShmSpsc::Lease> lease;std::optional<BookView> acquired;
        std::uint64_t observed=0;
        if(copy){std::size_t size=0;if(queue->try_copy(copied,size))acquired.emplace(std::span<const std::byte>(copied).first(size));}
        else {auto candidate=queue->try_acquire(receiver_trace.enabled()?&observed:nullptr);if(candidate){lease.emplace(std::move(*candidate));acquired.emplace(lease->view());}}
        if(!acquired){if(queue->drained())break;if(WaitForSingleObject(peer,0)==WAIT_OBJECT_0)throw std::runtime_error("producer exited");pause();continue;}
        auto received=ticks();const auto& view=*acquired;
        if(gate.state()==2||!gate.owner_alive())throw std::runtime_error("source revoked during acquisition");
        if(view.kind()!=Kind::End&&WaitForSingleObject(peer,0)!=WAIT_TIMEOUT)throw std::runtime_error("producer exited during acquisition");
        if(view.sequence()!=expected++)throw std::runtime_error("delivery sequence gap");
        if(view.kind()==Kind::Book&&gate.state()!=1)throw std::runtime_error("book before source readiness");
        if(receiver_trace.enabled())receiver_trace.add({view.sequence(),observed,received,ticks()});
        if(schedule){
            auto actual=opt::cpu_id();
            schedule->confirm(opt::reader,actual);
            observed_cpus.at(view.sequence()-1)=actual;
        }
        if(view.kind()==Kind::Book&&samples_only){
            if(gate.state()!=1||books==samples.size())throw std::runtime_error("consumer source or sample bound");
            samples[books++]={view.sequence(),view.formed(),view.ready(),received,get<std::uint64_t>(view.bytes(),24)};
            continue;
        }
        wire::json row={{"sequence",view.sequence()},{"kind",static_cast<unsigned>(view.kind())},
            {"formed_ticks",view.formed()},{"ready_ticks",view.ready()},{"received_ticks",received},
            {"clock_frequency",get<std::uint64_t>(view.bytes(),56)},{"input_ordinal",get<std::uint64_t>(view.bytes(),24)}};
        if(view.kind()==Kind::Book){
            if(gate.state()!=1)throw std::runtime_error("book before source handshake");
            ++books;row["book"]=wire::public_book(decode(view),true);
        }
        if(!samples_only){rows<<row.dump(-1,' ',true)<<'\n';if(!rows)throw std::runtime_error("consumer file failed");}
        if(expected==2&&hold_ms)Sleep(hold_ms);
        if(view.kind()==Kind::End){ended=true;break;}
    }
    binding.finish();
    if(samples_only){
        rows<<"sequence,formed_ticks,ready_ticks,received_ticks,input_ordinal\n";
        for(std::uint64_t i=0;i<books;++i){auto& s=samples[i];rows<<s.sequence<<','<<s.formed<<','<<s.ready<<','<<s.received<<','<<s.input<<'\n';}
    }
    rows.close();if(!rows||!ended)throw std::runtime_error("consumer incomplete end");
    save_receiver(receiver_trace);
    wire::json placement=wire::json::array();for(auto cpu:timing.cpus())placement.push_back({{"group",cpu.group},{"cpu",cpu.index},{"efficiency",cpu.efficiency}});
    wire::json result={{"status","PASS"},{"records",expected-1},{"books",books},{"pid",GetCurrentProcessId()},
        {"mapping_address",queue->address()},{"cpu_roles",placement},{"timing_profile",timing_name},{"copy",copy},
        {"clock_frequency",frequency()},{"source_hash",QMT_SOURCE_HASH}};
    if(schedule){
        opt::check(expected==4554&&books==4550,"unexpected OPT3 sample size");
        result["cpu_roles"]=schedule->map();
        result["timing_profile"]=schedule->profile;
        result["opt_plan"]=schedule->description();
        result["opt_reader"]=proof.json(opt::reader);
        std::ofstream side("schedule.csv");
        side<<"sequence,reader_cpu\n";
        for(size_t i=0;i<observed_cpus.size();++i)side<<i+1<<','<<observed_cpus[i]<<'\n';
        side.close();opt::check(bool(side),"reader schedule output failed");
    }
    std::cout<<result.dump()<<'\n';return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 2;}
}

#include "adapters/qmt/l2_json.hpp"
#include "delivery/book_encoder.hpp"
#include "delivery/win_shm_spsc.hpp"
#include <rigtorp/SPSCQueue.h>
#include <filesystem>
#include "delivery/mock.hpp"
#include "delivery/placement.hpp"
#include "build_identity.hpp"
#include <atomic>
#include <fstream>
#include <iostream>
#include <thread>

using namespace qmt::delivery;
namespace wire=qmt::l2::wire;
struct Sample {std::uint64_t sequence,formed,ready,received;};
struct Scheduled {std::uint64_t ordinal,planned,offered;};
static wire::json distribution(std::vector<double> values) {
    if(values.empty())throw std::runtime_error("empty latency samples");std::sort(values.begin(),values.end());
    auto quantile=[&](double q){return values[static_cast<std::size_t>(std::ceil(q*values.size()))-1];};
    return {{"samples",values.size()},{"p50",quantile(.5)},{"p99",quantile(.99)},{"p999",quantile(.999)},{"maximum",values.back()}};
}

class Child {
 HANDLE process_{},thread_{};
public:
 Child(const std::wstring& args) {
  wchar_t exe[32768];if(!GetModuleFileNameW(nullptr,exe,32768))throw std::runtime_error("executable path");
  std::wstring command=L"\""+std::wstring(exe)+L"\" "+args;
  STARTUPINFOW si{};si.cb=sizeof(si);PROCESS_INFORMATION pi{};
  if(!CreateProcessW(nullptr,command.data(),nullptr,nullptr,FALSE,CREATE_NO_WINDOW,nullptr,nullptr,&si,&pi))throw std::runtime_error("consumer spawn failed");
  process_=pi.hProcess;thread_=pi.hThread;
 }
 ~Child(){if(process_){if(WaitForSingleObject(process_,0)==WAIT_TIMEOUT){TerminateProcess(process_,70);WaitForSingleObject(process_,5000);}CloseHandle(process_);}if(thread_)CloseHandle(thread_);}
 bool alive()const{return WaitForSingleObject(process_,0)==WAIT_TIMEOUT;}
 void finish(){if(WaitForSingleObject(process_,10000)!=WAIT_OBJECT_0)throw std::runtime_error("consumer drain timeout");DWORD code=1;GetExitCodeProcess(process_,&code);if(code)throw std::runtime_error("consumer failed");}
};
static int receive(const std::string& name,const std::string& output,unsigned symbols,bool verified) {
 auto cpus=physical_cpus();pin(cpus.at(1));WinShmSpsc queue(name,false);
 HANDLE peer=OpenProcess(SYNCHRONIZE,FALSE,static_cast<DWORD>(queue.peer_pid()));
 if(!peer)throw std::runtime_error("producer unavailable");
 std::vector<Sample> samples;samples.reserve(1200000);std::uint64_t expected=1;
 auto deadline=ticks()+frequency()*180;
 try {for(;;){
   if(ticks()>deadline)throw std::runtime_error("consumer deadline");
   auto lease=queue.try_acquire();
   if(!lease){if(queue.drained())break;if(WaitForSingleObject(peer,0)==WAIT_OBJECT_0)throw std::runtime_error("producer exited");qmt::delivery::pause();continue;}
   auto received=ticks();auto& view=lease->view();
   if(view.sequence()!=expected++||view.depth(0)!=10||view.depth(1)!=10)throw std::runtime_error("consumer identity/depth");
   // Full-value checks are after receive timestamp; no consumer-side Book reconstruction is required.
   auto n=view.sequence()-1,round=n/symbols;
   auto book=decode(view);auto quantity=verified?(round%3==1?210:round%3==2?205:200):200;
   if(book.book.bids[0].quantity.real()!=quantity)throw std::runtime_error("consumer book quantity");
   if(samples.size()>=1200000)throw std::runtime_error("sample budget");
   samples.push_back({view.sequence(),view.formed(),view.ready(),received});
 }}catch(...){queue.abort();CloseHandle(peer);throw;}
 CloseHandle(peer);
 std::ofstream raw(output);raw<<"sequence,formed_ticks,ready_ticks,received_ticks\n";
 for(auto& sample:samples)raw<<sample.sequence<<','<<sample.formed<<','<<sample.ready<<','<<sample.received<<'\n';
 raw.close();if(!raw)throw std::runtime_error("sample output failed");
 std::ofstream metadata(output+".consumer.json");
 metadata<<wire::json{{"pid",GetCurrentProcessId()},{"address",queue.address()},{"received",samples.size()}}.dump();metadata.close();
 if(!metadata)throw std::runtime_error("consumer metadata failed");
 return 0;
}

int main(int argc,char** argv) {
 try {
    unsigned rate=100,seconds=30,warmup=3,symbols=100;bool verified=false;std::string output,receive_name;
    if(argc==2&&std::string(argv[1])=="--version"){std::cout<<wire::json{{"schema","qmt.local-delivery.build.v1"},{"source_hash",QMT_SOURCE_HASH},{"mode","mock_benchmark"}}.dump()<<'\n';return 0;}
    for(int i=1;i<argc;i+=2){if(i+1==argc)throw std::invalid_argument("option needs value");std::string key=argv[i],value=argv[i+1];
        if(key=="--receive")receive_name=value;else if(key=="--rate")rate=static_cast<unsigned>(std::stoul(value));else if(key=="--seconds")seconds=static_cast<unsigned>(std::stoul(value));
        else if(key=="--warmup")warmup=static_cast<unsigned>(std::stoul(value));else if(key=="--symbols")symbols=static_cast<unsigned>(std::stoul(value));
        else if(key=="--profile"){if(value!="repository_defaults"&&value!="synthetic_verified")throw std::invalid_argument("profile");verified=value=="synthetic_verified";}
        else if(key=="--samples")output=value;else throw std::invalid_argument("unknown option");}
    if(!rate||rate>10000||!seconds||seconds>120||warmup>30||!symbols||symbols>1000||output.empty())throw std::invalid_argument("bounded sample configuration required");
    if(!receive_name.empty())return receive(receive_name,output,symbols,verified);
    const auto total=std::uint64_t(rate)*(seconds+warmup),discard=std::uint64_t(rate)*warmup;
    if(discard<symbols||total*sizeof(Sample)>64*1024*1024)throw std::invalid_argument("warmup/sample memory budget");
    auto cpus=physical_cpus();if(cpus.size()<3)throw std::runtime_error("three physical cores required");pin(cpus[0]);
    auto policy=mock_policy(symbols,verified);qmt::l2::Limits limits;limits.symbols=symbols;
    qmt::l2::Lane lane(policy,limits,0,"local-mock-epoch",true,false);TimingObserver observer;lane.set_observer(&observer);
    const auto name="qmt-sample-"+std::to_string(GetCurrentProcessId())+"-"+std::to_string(ticks());
    WinShmSpsc output_queue(name,true,1024);rigtorp::SPSCQueue<Scheduled> inputs(4096);
    std::vector<Sample> samples;samples.reserve(total);std::vector<std::byte> frame(65536);
    std::atomic<bool> stop{false};std::atomic<unsigned> errors{0};
    std::uint64_t input_rejected=0,output_full=0,offered=0,processed=0,published=0,max_late=0;
    Child child(L"--receive "+std::wstring(name.begin(),name.end())+L" --samples \""+std::filesystem::path(output).wstring()+L"\" --symbols "+std::to_wstring(symbols)+L" --profile "+(verified?L"synthetic_verified":L"repository_defaults"));
    auto deadline=ticks()+frequency()*10;
    while(!output_queue.consumer_attached()){if(!child.alive()||ticks()>deadline)throw std::runtime_error("consumer attach failed");Sleep(1);}
    const auto freq=frequency(),start=ticks()+freq/10;
    std::thread producer([&]{try{pin(cpus[2]);for(std::uint64_t n=0;n<total&&!stop.load();++n){auto planned=start+n*freq/rate;
        while(ticks()<planned&&!stop.load())qmt::delivery::pause();auto now=ticks();max_late=std::max(max_late,now-planned);++offered;
        if(!inputs.try_push(Scheduled{n,planned,now})){++input_rejected;stop=true;break;}
    }}catch(...){++errors;stop=true;}});
    try{while(processed<total&&!stop.load()){auto* item=inputs.front();if(!item){qmt::delivery::pause();continue;}
        auto in=mock_input(policy,item->ordinal);auto result=lane.ingest(in,in.received);auto ready=ticks();inputs.pop();++processed;
        if(result.outputs.size()!=1)throw std::runtime_error("mock output cardinality");
        const auto& book=result.outputs[0];Stamp stamp{++published,processed,0,book.formed_ticks,ready,freq,1,1};
        auto bytes=Encoder(frame).encode(book,stamp);while(!output_queue.try_push(bytes)){++output_full;if(stop.load())break;if(!child.alive())throw std::runtime_error("consumer exited");qmt::delivery::pause();}
    }}catch(...){++errors;stop=true;}
    producer.join();output_queue.close();child.finish();
    std::ifstream input(output);std::string line;std::getline(input,line);
    while(std::getline(input,line)){Sample sample{};std::replace(line.begin(),line.end(),',',' ');std::istringstream row(line);
        if(!(row>>sample.sequence>>sample.formed>>sample.ready>>sample.received))throw std::runtime_error("raw sample malformed");samples.push_back(sample);}
    std::ifstream metadata_file(output+".consumer.json");auto metadata=wire::json::parse(metadata_file);
    if(metadata.at("pid").get<unsigned>()==GetCurrentProcessId()||metadata.at("received")!=total)throw std::runtime_error("separate consumer identity");
    if(errors||input_rejected||samples.size()!=total||published!=total)throw std::runtime_error("mock sample delivery incomplete");
    std::ofstream raw(output);if(!raw)throw std::runtime_error("sample output unavailable");raw<<"sequence,formed_ticks,ready_ticks,received_ticks\n";
    std::vector<double> delivery,formed;for(const auto& s:samples){raw<<s.sequence<<','<<s.formed<<','<<s.ready<<','<<s.received<<'\n';
        if(s.sequence<=discard)continue;if(s.received<s.ready||s.ready<s.formed)throw std::runtime_error("clock ordering");
        delivery.push_back(double(s.received-s.ready)*1e6/freq);formed.push_back(double(s.received-s.formed)*1e6/freq);}
    raw.close();if(!raw)throw std::runtime_error("sample output failed");
    wire::json placement=wire::json::array();for(unsigned i=0;i<3;++i)placement.push_back({{"group",cpus[i].group},{"cpu",cpus[i].index},{"efficiency",cpus[i].efficiency}});
    std::cout<<wire::json{{"status","PASS"},{"scope","hundred_symbol_native_mock_sample"},{"backend","win_shm_spsc"},{"producer_pid",GetCurrentProcessId()},{"producer_address",output_queue.address()},{"consumer",metadata},{"source_hash",QMT_SOURCE_HASH},
        {"symbols",symbols},{"rate",rate},{"seconds",seconds},{"warmup_seconds",warmup},{"profile",verified?"synthetic_verified":"repository_defaults"},
        {"offered",offered},{"processed",processed},{"published",published},{"received",samples.size()},{"input_rejected",input_rejected},{"output_full_retries",output_full},
        {"clock_frequency",freq},{"max_offer_lateness_us",double(max_late)*1e6/freq},{"delivery_us",distribution(delivery)},{"formed_to_view_us",distribution(formed)},
        {"placement",placement},{"archive","NOT_IN_THIS_COMPONENT_TEST"}}.dump()<<'\n';return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
}

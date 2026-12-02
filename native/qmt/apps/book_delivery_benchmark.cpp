#include "adapters/qmt/l2_json.hpp"
#include "delivery/book_encoder.hpp"
#include "delivery/inproc_spsc.hpp"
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
int main(int argc,char** argv) {
 try {
    unsigned rate=100,seconds=30,warmup=3,symbols=100;bool verified=false;std::string output;
    if(argc==2&&std::string(argv[1])=="--version"){std::cout<<wire::json{{"schema","qmt.local-delivery.build.v1"},{"source_hash",QMT_SOURCE_HASH},{"mode","mock_benchmark"}}.dump()<<'\n';return 0;}
    for(int i=1;i<argc;i+=2){if(i+1==argc)throw std::invalid_argument("option needs value");std::string key=argv[i],value=argv[i+1];
        if(key=="--rate")rate=static_cast<unsigned>(std::stoul(value));else if(key=="--seconds")seconds=static_cast<unsigned>(std::stoul(value));
        else if(key=="--warmup")warmup=static_cast<unsigned>(std::stoul(value));else if(key=="--symbols")symbols=static_cast<unsigned>(std::stoul(value));
        else if(key=="--profile"){if(value!="repository_defaults"&&value!="synthetic_verified")throw std::invalid_argument("profile");verified=value=="synthetic_verified";}
        else if(key=="--samples")output=value;else throw std::invalid_argument("unknown option");}
    if(!rate||rate>10000||!seconds||seconds>120||warmup>30||!symbols||symbols>1000||output.empty())throw std::invalid_argument("bounded sample configuration required");
    const auto total=std::uint64_t(rate)*(seconds+warmup),discard=std::uint64_t(rate)*warmup;
    if(discard<symbols||total*sizeof(Sample)>64*1024*1024)throw std::invalid_argument("warmup/sample memory budget");
    auto cpus=physical_cpus();if(cpus.size()<3)throw std::runtime_error("three physical cores required");pin(cpus[0]);
    auto policy=mock_policy(symbols,verified);qmt::l2::Limits limits;limits.symbols=symbols;
    qmt::l2::Lane lane(policy,limits,0,"local-mock-epoch",true,false);TimingObserver observer;lane.set_observer(&observer);
    InprocSpsc output_queue(1024);rigtorp::SPSCQueue<Scheduled> inputs(4096);
    std::vector<Sample> samples;samples.reserve(total);std::vector<std::byte> frame(65536);
    std::atomic<bool> stop{false},consumer_ready{false};std::atomic<unsigned> errors{0};
    std::uint64_t input_rejected=0,output_full=0,offered=0,processed=0,published=0,max_late=0;
    std::thread consumer([&]{try{pin(cpus[1]);consumer_ready=true;std::uint64_t expected=1;
        while(!stop.load(std::memory_order_relaxed)){auto lease=output_queue.try_acquire();if(!lease){if(output_queue.drained())break;qmt::delivery::pause();continue;}
            auto received=ticks();const auto& view=lease->view();if(view.sequence()!=expected++||view.depth(0)!=10||view.depth(1)!=10)throw std::runtime_error("consumer identity/depth");
            samples.push_back({view.sequence(),view.formed(),view.ready(),received});
        }}catch(...){++errors;stop=true;consumer_ready=true;}});
    while(!consumer_ready.load())qmt::delivery::pause();
    const auto freq=frequency(),start=ticks()+freq/10;
    std::thread producer([&]{try{pin(cpus[2]);for(std::uint64_t n=0;n<total&&!stop.load();++n){auto planned=start+n*freq/rate;
        while(ticks()<planned&&!stop.load())qmt::delivery::pause();auto now=ticks();max_late=std::max(max_late,now-planned);++offered;
        if(!inputs.try_push(Scheduled{n,planned,now})){++input_rejected;stop=true;break;}
    }}catch(...){++errors;stop=true;}});
    try{while(processed<total&&!stop.load()){auto* item=inputs.front();if(!item){qmt::delivery::pause();continue;}
        auto in=mock_input(policy,item->ordinal);auto result=lane.ingest(in,in.received);auto ready=ticks();inputs.pop();++processed;
        if(result.outputs.size()!=1)throw std::runtime_error("mock output cardinality");
        const auto& book=result.outputs[0];Stamp stamp{++published,processed,0,book.formed_ticks,ready,freq,1,1};
        auto bytes=Encoder(frame).encode(book,stamp);while(!output_queue.try_push(bytes)){++output_full;if(stop.load())break;qmt::delivery::pause();}
    }}catch(...){++errors;stop=true;}
    producer.join();output_queue.close();consumer.join();
    if(errors||input_rejected||samples.size()!=total||published!=total)throw std::runtime_error("mock sample delivery incomplete");
    std::ofstream raw(output);if(!raw)throw std::runtime_error("sample output unavailable");raw<<"sequence,formed_ticks,ready_ticks,received_ticks\n";
    std::vector<double> delivery,formed;for(const auto& s:samples){raw<<s.sequence<<','<<s.formed<<','<<s.ready<<','<<s.received<<'\n';
        if(s.sequence<=discard)continue;if(s.received<s.ready||s.ready<s.formed)throw std::runtime_error("clock ordering");
        delivery.push_back(double(s.received-s.ready)*1e6/freq);formed.push_back(double(s.received-s.formed)*1e6/freq);}
    raw.close();if(!raw)throw std::runtime_error("sample output failed");
    wire::json placement=wire::json::array();for(unsigned i=0;i<3;++i)placement.push_back({{"group",cpus[i].group},{"cpu",cpus[i].index},{"efficiency",cpus[i].efficiency}});
    std::cout<<wire::json{{"status","PASS"},{"scope","hundred_symbol_native_mock_sample"},{"backend","inproc_spsc"},{"source_hash",QMT_SOURCE_HASH},
        {"symbols",symbols},{"rate",rate},{"seconds",seconds},{"warmup_seconds",warmup},{"profile",verified?"synthetic_verified":"repository_defaults"},
        {"offered",offered},{"processed",processed},{"published",published},{"received",samples.size()},{"input_rejected",input_rejected},{"output_full_retries",output_full},
        {"clock_frequency",freq},{"max_offer_lateness_us",double(max_late)*1e6/freq},{"delivery_us",distribution(delivery)},{"formed_to_view_us",distribution(formed)},
        {"placement",placement},{"archive","NOT_IN_THIS_COMPONENT_TEST"}}.dump()<<'\n';return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
}

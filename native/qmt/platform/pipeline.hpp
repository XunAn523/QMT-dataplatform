#pragma once
#include "platform/replay.hpp"
#include "platform/raw_l2_adapter.hpp"
#include "delivery/inproc_spsc.hpp"
#include "delivery/opt_timing.hpp"
#include "delivery/win_shm_spsc.hpp"
#include "delivery/publisher.hpp"
#include "delivery/source_gate.hpp"
#include "delivery/book_encoder.hpp"
#include <rigtorp/SPSCQueue.h>
#include <atomic>
#include <thread>
#include <mutex>
#include <future>
#include <functional>
#include <condition_variable>
#include <cmath>

namespace qmt::platform {
// Only the two ordered input owners rendezvous here. A prefix is processed,
// not durable: the storage fence publishes the verified terminal prefix later.
class PrefixBarrier {
    std::mutex mutex;
    std::condition_variable cv;
    size_t round{};
    bool arrived{},failed{};
public:
    void cancel(){
        std::lock_guard lock(mutex);
        failed=true;cv.notify_all();
    }
    void meet(){
        std::unique_lock lock(mutex);
        require(!failed,"peer cancelled");
        if(arrived){
            arrived=false;++round;cv.notify_all();return;
        }
        auto before=round;
        arrived=true;
        if(!cv.wait_for(lock,std::chrono::seconds(60),[&]{return failed||round!=before;})||failed)
            throw std::runtime_error("input prefix unconfirmed");
    }
};
struct MinuteBatch {
    std::size_t through{};
    std::vector<l1::Bar> bars;
};
struct L1Result {
    std::vector<MinuteBatch> pending;
    std::map<std::string,l1::Fact> latest;
    std::size_t processed{};
    std::vector<uint64_t> intent;
};
// Single writer. Move closed minutes into owned batches before advancing time.
// A batch remains pending until both journal and catalog receipts are verified.
inline L1Result minutes(const Tape& tape,PrefixBarrier& prefix) {
    L1Result result;
    std::map<std::string,std::vector<l1::Fact>> open;
    const auto start=tape.start;
    Time current=-1;
    auto seal=[&] {
        if(open.empty())return;
        MinuteBatch batch{result.processed,{}};
        for(auto& [symbol,group]:open){
            auto prior=result.latest.find(symbol);
            if(current<570){
                l1::Auction auction(symbol,group.front().generation,tape.day,start+555*l1::MINUTE,
                    start+570*l1::MINUTE,l1::precise_units,l1::Decimal("0"),l1::Decimal("0"),true,false);
                for(const auto& f:group)auction.accept(f);
                auto bar=auction.finish(true);
                require(bar.has_value(),"auction not ready");
                batch.bars.push_back(*bar);
            }else{
                l1::Window w;
                w.symbol=symbol;w.day=tape.day;w.units=l1::precise_units;
                w.start=start+current*l1::MINUTE;w.end=w.start+l1::MINUTE;
                w.facts=group;w.coverage=true;
                if(prior!=result.latest.end())w.baseline=prior->second;
                auto built=l1::build_minute(w);
                require(built.bar.has_value(),"minute rejected");
                batch.bars.push_back(*built.bar);
            }
            result.intent.push_back(ticks());
            result.latest.insert_or_assign(symbol,group.back());
        }
        result.pending.push_back(std::move(batch));
        open.clear();
    };
    for(const auto& entry:tape.events){
        if(std::holds_alternative<Barrier>(entry)){prefix.meet();continue;}
        auto f=std::get_if<l1::Fact>(&entry);
        if(!f)continue;
        auto minute=l1::local_minute(f->time);
        require(minute>=555&&minute<690,"unsupported Mock session");
        if(minute<570)minute=555;
        require(current<=minute,"source minute regressed");
        if(current!=minute) {
            if(current>=570)require(minute==current+1,"missing Mock minute");
            seal();current=minute;
        }
        ++result.processed;open[f->symbol].push_back(*f);
    }
    // The last unclosed window remains available as the latest quote.
    for(const auto& [symbol,group]:open)result.latest.insert_or_assign(symbol,group.back());
    return result;
}
struct BookClock final:l2::PublicOutputObserver {
    uint64_t now() noexcept override{return ticks();}
    void candidate(const l2::PublicBook&) noexcept override{}
};
struct Work {
    const l2::Input* input{};
    l2::AdmissionPlan plan;
    l2::LaneResult result;
    std::vector<l2::Snapshot> internal;
    std::uint64_t accepted{},dequeued{},ready{},released{},view{},usable{},planned{};
    std::atomic<bool> done{false};
};
struct Output {
    std::unique_ptr<Work[]> items;
    size_t count{};
    std::vector<std::size_t> per_worker;
    std::size_t books{};
    uint64_t init{},start{},backoffs{};
    size_t max_lag{},max_unmerged{};
    std::unique_ptr<InputTiming[]> timing;
    std::unique_ptr<delivery::ProducerSample[]> publication;
    std::unique_ptr<delivery::opt::Scheduling> scheduling;
};
struct Failure {
    std::atomic<bool> stop{};
    std::mutex mutex;
    std::exception_ptr error;
    template<class F> auto guard(F f){
        return [this,fn=std::move(f)]()mutable{
            try{fn();}catch(...){
                std::lock_guard lock(mutex);
                if(!error)error=std::current_exception();
                stop=true;
            }
        };
    }
};
using JournalTask=std::function<void(const Output&,const std::atomic<bool>&,std::atomic<size_t>&)>;
inline Output compute(const Tape& tape,unsigned shards,bool shared,const std::string& channel,
                      PrefixBarrier& prefix,unsigned rate=0,bool external=false,const JournalTask& journal={},std::function<unsigned()> attach={},bool raw=false) {
    using namespace delivery;
    const auto init=ticks();
    require(shards==1||shards==2||shards==4||shards==8,"invalid shard count");
    const auto& config=tape.configuration;
    const auto policy=l2::wire::policy(config.at("policy"));
    const auto limits=l2::wire::limits(config.at("limits"));
    const auto epoch=config.at("book_epoch").get<std::string>();
    std::map<std::string,unsigned> routing;
    unsigned index=0;
    for(const auto& s:policy.symbols)routing.emplace(s,index++%shards);
    const auto n=tape.l2_count;
    require(n&&n<=16384,"bounded archive reservation exhausted");
    Output out{std::make_unique<Work[]>(n),n,std::vector<std::size_t>(shards),0};
    if(external&&attach){
        const auto mode=opt::requested();
        if(mode!="normal"){
            require(shards==4&&shared&&rate==350&&n==4550,"OPT3 requires 4 shards and one independent paced reader");
            out.scheduling=std::make_unique<opt::Scheduling>(mode,n);
        }
    }
    auto* diagnostics=out.scheduling.get();
    auto bind_role=[&](unsigned slot){
        return opt::Binding(diagnostics?&diagnostics->plan:nullptr,
                            diagnostics?&diagnostics->roles.at(slot):nullptr,slot);
    };
    std::optional<RawL2Adapter> adapter;
    if(raw){
        require(external&&shared&&rate==350,"raw trace requires the paced peer profile");
        adapter.emplace(tape,policy);
        out.timing=std::make_unique<InputTiming[]>(n);
        out.publication=std::make_unique<ProducerSample[]>(n+3);
    }
    using Queue=rigtorp::SPSCQueue<Work*>;
    std::vector<std::unique_ptr<Queue>> queues;
    for(unsigned i=0;i<shards;++i)queues.push_back(std::make_unique<Queue>(1024));
    SourceGate gate(channel+".gate",true);
    std::unique_ptr<InprocSpsc> local;
    std::unique_ptr<WinShmSpsc> tx,rx;
    if(shared){
        tx=std::make_unique<WinShmSpsc>(channel,true,1024);
        if(!external)rx=std::make_unique<WinShmSpsc>(channel,false);
    } else local=std::make_unique<InprocSpsc>(1024);
    require(!external||shared,"external consumer requires SHM");
    const auto deadline=ticks()+frequency()*(60+(rate?n/rate:0));
    Failure failure;
    std::atomic<size_t> merged{0},archived{0};
    std::atomic<bool> finished{false};
    std::atomic<unsigned> prepared{};
    auto wait=[&]{
        // Bound idle polling costs without sleeping through an update.
        thread_local uint32_t polls=0;
        if(failure.stop.load(std::memory_order_relaxed)||((++polls&255)==0&&ticks()>deadline))throw std::runtime_error("pipeline cancelled or timed out");
        delivery::pause();
    };
    gate.ready();
    if(external){
        if(attach){
            auto pid=attach();
            require(tx->consumer_attached()&&tx->peer_pid()==pid,"unexpected SHM process");
        }else std::cout<<J{{"channel",channel},{"gate",channel+".gate"},{"waiting",true}}.dump()<<std::endl;
        while(!tx->consumer_attached()){wait();Sleep(1);}
    }
    std::vector<std::jthread> workers;
    workers.reserve(shards+3);
    try{
        if(journal)workers.emplace_back(failure.guard([&]{journal(out,failure.stop,archived);}));
        for(unsigned s=0;s<shards;++s)workers.emplace_back(failure.guard([&,s]{
            auto role=bind_role(s);
            l2::Lane lane(policy,limits,tape.start,epoch,true,false);
            BookClock clock; clock.detailed=raw;
            lane.set_observer(&clock);
            prepared.fetch_add(1,std::memory_order_release);
            for(;;){
                auto item=queues[s]->front();
                if(!item){
                    if(finished.load(std::memory_order_acquire)&&!queues[s]->front())break;
                    wait();continue;
                }
                auto& w=**item;
                w.dequeued=ticks();
                if(diagnostics){
                    auto& observed=diagnostics->workers[&w-out.items.get()];
                    observed.cpu=opt::cpu_id();observed.shard=s;
                }
                const auto& input=*w.input;
                for(const auto& g:w.plan.gaps){
                    auto extra=lane.gap(g.symbol,g.reason,g.now,g.publish);
                    w.result.outputs.insert(w.result.outputs.end(),extra.outputs.begin(),extra.outputs.end());
                }
                if(w.plan.excluded)lane.engine().observe_excluded(input);
                if(w.plan.fit)lane.finish_fit(input,w.result,&w.internal);
                if(raw){
                    auto& measured=out.timing[&w-out.items.get()];
                    measured.applied=clock.applied; measured.cached=clock.cached;
                }
                w.ready=ticks();++out.per_worker[s];
                w.done.store(true,std::memory_order_release);
                if(diagnostics)diagnostics->workers[&w-out.items.get()].after=opt::cpu_id();
                queues[s]->pop();
            }
            role.finish();
        }));
        if(!external)workers.emplace_back(failure.guard([&]{
            uint64_t expected=0;
            auto consume=[&](const auto& v){
                auto view=ticks();
                require(v.sequence()==++expected&&gate.state()==1,"source or sequence changed");
                if(v.kind()==Kind::Book){
                    auto ordinal=get<uint64_t>(v.bytes(),24);
                    require(ordinal>=2&&ordinal<=n+1,"ordinal outside batch");
                    auto& w=out.items[ordinal-2];
                    require(w.done.load(std::memory_order_acquire)&&v.ready()==w.ready,"wrong input identity");
                    w.view=view;w.usable=ticks();++out.books;
                }
            };
            auto read=[&](auto& q){
                while(!q.drained()){
                    auto lease=q.try_acquire();
                    if(lease)consume(lease->view());else wait();
                }
            };
            prepared.fetch_add(1,std::memory_order_release);
            if(rx)read(*rx);else read(*local);
            require(expected==out.books+3,"missing control or Book");
        }));
        workers.emplace_back(failure.guard([&]{
            auto role=bind_role(opt::publisher);
            QueueTrace qtrace{};
            Publisher publisher({{[&](auto frame,bool control){
                return tx?tx->try_push(frame,control,raw?&qtrace:nullptr):local->try_push(frame,control);
            },[&]{return !failure.stop.load()&&(!tx||!tx->aborted());}}},[&]{return gate.state();},1);
            if(raw)publisher.set_trace([&](PublishTrace p){
                require(p.sequence&&p.sequence<=n+3,"raw trace sequence");
                out.publication[p.sequence-1]={p,qtrace};
            });
            publisher.control(Kind::Start,1,epoch);
            publisher.control(Kind::Epoch,2,epoch);
            prepared.fetch_add(1,std::memory_order_release);
            for(size_t i=0;i<n;++i){
                auto& w=out.items[i];
                while(!w.done.load(std::memory_order_acquire))wait();
                const auto before=diagnostics?publisher.waits():0;
                w.released=ticks();
                for(size_t j=0;j<w.result.outputs.size();++j)
                    require(publisher.publish(w.result.outputs[j],i+2,j,w.ready),"publish rejected");
                if(diagnostics)diagnostics->publications[i]={opt::cpu_id(),publisher.waits()-before};
                merged.store(i+1,std::memory_order_release);
            }
            publisher.control(Kind::End,n+2);
            out.backoffs=publisher.waits();
            if(tx)tx->close();else local->close();
            if(external)while(!tx->drained())wait();
            role.finish();
        }));
        // A single admission owner determines global source progress before fan-out.
        auto owner_role=bind_role(opt::admission);
        l2::Lane planner(policy,limits,tape.start,epoch,true,false);
        // The publisher owns its encoder and control frames. Waiting here
        // keeps cold allocations out of the first admitted burst, while
        // preserving an independent, explicitly measured startup interval.
        while(prepared.load(std::memory_order_acquire)<shards+(external?1:2))wait();
        auto start=ticks();out.init=init;out.start=start;size_t i=0;
        for(const auto& event:tape.events){
            if(std::holds_alternative<Barrier>(event)){
                while(merged.load(std::memory_order_acquire)!=i)wait();
                prefix.meet();
                continue;
            }
            if(auto input=std::get_if<l2::Input>(&event)){
                auto& w=out.items[i];
                if(rate){w.planned=start+i*frequency()/rate;while(ticks()<w.planned)wait();}
                if(raw){
                    const auto expected=input->sequence.convert_to<size_t>();
                    auto& m=out.timing[i];
                    adapter->accept(tape.raw.at(expected-1),expected,input->event_id,m);
                    input=&m.decoded;
                }
                // Reserve space before admission, including the item being fitted.
                while(journal&&i>=archived.load(std::memory_order_acquire)+1024)wait();
                if(journal)out.max_lag=std::max(out.max_lag,i+1-archived.load(std::memory_order_acquire));
                out.max_unmerged=std::max(out.max_unmerged,i+1-merged.load(std::memory_order_acquire));
                w.accepted=ticks();w.input=input;
                w.result=planner.ingest(*input,input->received,"ok",nullptr,&w.plan);
                for(const auto& gap:w.plan.gaps)
                    require(gap.symbol.has_value()||i==0,"mid-stream global fence requires a new run");
                const auto shard=routing.at(input->symbol);
                auto& queue=*queues[shard];
                if(diagnostics)diagnostics->ingress[i]={opt::cpu_id(),shard,queue.size(),0};
                if(raw){
                    auto& m=out.timing[i];
                    m.routed=ticks();
                    do {
                        m.enqueue_begin=ticks();
                        if(queue.try_push(&w))break;
                        ++m.retries;wait();
                    }while(true);
                    m.enqueue_end=ticks();
                    if(diagnostics)diagnostics->ingress[i].retries=m.retries;
                }else while(!queue.try_push(&w)){
                    if(diagnostics)++diagnostics->ingress[i].retries;
                    wait();
                }
                ++i;
            }
        }
        require(i==n,"incomplete admission");
        finished.store(true,std::memory_order_release);
        owner_role.finish();
        workers.clear();
        if(failure.error)std::rethrow_exception(failure.error);
    }catch(...){
        failure.stop=true;gate.revoke();workers.clear();
        if(failure.error)std::rethrow_exception(failure.error);
        throw;
    }
    return out;
}
inline std::pair<L1Result,Output> run_lanes(const Tape& tape,unsigned shards,bool shared,
         const std::string& channel,unsigned rate=0,bool external=false,const JournalTask& journal={},
         std::function<void(const L1Result&)> minute_sink={},std::function<unsigned()> attach={},bool raw=false){
    PrefixBarrier prefix;
    auto task=std::async(std::launch::async,[&]{
        try{auto result=minutes(tape,prefix);if(minute_sink)minute_sink(result);return result;}catch(...){prefix.cancel();throw;}
    });
    try{
        auto books=compute(tape,shards,shared,channel,prefix,rate,external,journal,attach,raw);
        return {task.get(),std::move(books)};
    }catch(...){prefix.cancel();throw;}
}
inline J distribution(std::vector<double> v){
    if(v.empty())return nullptr;
    std::sort(v.begin(),v.end());
    auto p=[&](double q){return v.at(static_cast<size_t>(std::ceil(q*v.size()))-1);};
    return {{"n",v.size()},{"p50",p(.5)},{"p95",p(.95)},{"p99",p(.99)},{"p999",p(.999)},{"max",v.back()}};
}
inline J latency(const Output& out,size_t warmup=0){
    std::map<std::string,std::vector<double>> samples;
    for(auto i=warmup;i<out.count;++i){
        const auto& w=out.items[i];
        auto add=[&](const char* key,uint64_t a,uint64_t b){
            require(a<=b,"QPC ordering violation");
            samples[key].push_back((b-a)*1e6/delivery::frequency());
        };
        if(w.planned){
            add("late",w.planned,w.accepted);
            if(w.usable)add("planned_usable",w.planned,w.usable);
        }
        add("merge_wait",w.ready,w.released);
        if(w.usable)add("release_usable",w.released,w.usable);
        add("admit_ready",w.accepted,w.ready);add("queue",w.accepted,w.dequeued);
        if(w.usable){add("ready_usable",w.ready,w.usable);add("admit_usable",w.accepted,w.usable);}
    }
    J stats;
    for(auto& [k,v]:samples)stats[k]=distribution(v);
    return stats;
}
} // namespace qmt::platform

#pragma once
// OPT3 measurements for the Windows peer test. No global affinity, power or
// priority changes. Both processes independently resolve the same role map.
#include "delivery/placement.hpp"
#include <nlohmann/json.hpp>
#include <array>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

namespace qmt::delivery::opt {
using Json=nlohmann::json;
constexpr unsigned publisher=4, reader=5, admission=6, slots=7;
constexpr const char* names[]={"shard0","shard1","shard2","shard3","publisher","reader","admission"};

inline void check(bool ok,const char* reason){ if(!ok)throw std::runtime_error(reason); }

// No variable or normal: preserve the original peer and all other commands.
// Observe and pin* carry identical per-event sampling. pin5 and pin6 are
// one-factor diagnostics, only pin7 binds all seven latency-sensitive roles.
inline std::string requested(){
    char text[64]{};
    SetLastError(ERROR_SUCCESS);
    auto n=GetEnvironmentVariableA("QMT_OPT_TIMING",text,sizeof(text));
    if(!n){
        const auto code=GetLastError();
        check(code==ERROR_SUCCESS||code==ERROR_ENVVAR_NOT_FOUND,"cannot read QMT_OPT_TIMING");
        return "normal";
    }
    check(n<sizeof(text),"QMT_OPT_TIMING too long");
    std::string s(text,n);
    check(s=="normal"||s=="observe"||s=="pin5"||s=="pin6"||s=="pin7"||s=="above","invalid QMT_OPT_TIMING");
    return s;
}
inline unsigned cpu_id(){
    PROCESSOR_NUMBER where{};
    GetCurrentProcessorNumberEx(&where);
    return 64u*where.Group+where.Number;
}
struct Plan {
    std::string request,profile;
    std::vector<Cpu> targets;
    unsigned allowed{},fastest{},pins{};
    explicit Plan(const std::string& name):request(name),profile(name){
        check(name=="observe"||name=="pin5"||name=="pin6"||name=="pin7"||name=="above","invalid OPT3 profile");
        GROUP_AFFINITY permitted{};
        check(GetThreadGroupAffinity(GetCurrentThread(),&permitted)!=FALSE,"cannot inspect thread CPU mask");
        auto physical=physical_cpus(); // one representative per physical core, fast class first
        check(!physical.empty(),"empty CPU topology");
        auto best=physical.front().efficiency;
        for(auto c:physical){
            if(c.group!=permitted.Group||!(permitted.Mask&(KAFFINITY(1)<<c.index)))continue;
            ++allowed;
            if(c.efficiency==best)targets.push_back(c);
        }
        fastest=static_cast<unsigned>(targets.size());
        if(fastest<slots||allowed<=slots){
            // Explicit normal scheduling fallback, never accepted as a pinned result.
            targets.clear();profile="observe";
            return;
        }
        std::sort(targets.begin(),targets.end(),[](const Cpu& a,const Cpu& b){return a.index>b.index;});
        targets.resize(slots);
        pins=profile=="observe"||profile=="above"?0u:static_cast<unsigned>(profile.back()-'0');
    }
    int priority()const {return profile=="above"?THREAD_PRIORITY_ABOVE_NORMAL:THREAD_PRIORITY_NORMAL;}
    bool bound(unsigned slot)const {return slot<pins;}
    unsigned target(unsigned slot)const {
        const auto& c=targets.at(slot);
        return c.group*64u+c.index;
    }
    Json map()const {
        Json list=Json::array();
        for(unsigned i=0;i<targets.size();++i){
            const auto& c=targets[i];
            list.push_back({{"role",names[i]},{"group",c.group},{"cpu",c.index},
                {"efficiency",c.efficiency},{"pinned",bound(i)}});
        }
        return list;
    }
    Json description()const {
        return {{"requested",request},{"profile",profile},{"supported",request==profile},
                {"physical_available",allowed},{"fastest_available",fastest},{"cpu_roles",map()}};
    }
    void confirm(unsigned slot,unsigned actual)const {
        check(!bound(slot)||actual==target(slot),"actual CPU differs from pinned role");
    }
};

struct Evidence {
    DWORD tid{};
    unsigned first{},last{};
    int priority{};
    bool complete{};
    Json json(unsigned slot)const {
        check(tid&&complete,"missing OPT3 thread proof");
        return {{"role",names[slot]},{"tid",tid},{"first_cpu",first},{"last_cpu",last},
                {"thread_priority",priority},{"priority_class",NORMAL_PRIORITY_CLASS}};
    }
};
// Bind on the owning thread after creating the independent reader. Restore
// before returning to the original caller, including the cancellation path.
class Binding {
    const Plan* plan_{};
    Evidence* proof_{};
    unsigned slot_{};
    GROUP_AFFINITY saved_{};
    bool changed_{},priority_changed_{};
    unsigned observe()const {
        check(GetPriorityClass(GetCurrentProcess())==NORMAL_PRIORITY_CLASS &&
              GetThreadPriority(GetCurrentThread())==plan_->priority(),"OPT3 priority mismatch");
        if(plan_->bound(slot_)){
            GROUP_AFFINITY mask{};
            const auto& c=plan_->targets.at(slot_);
            check(GetThreadGroupAffinity(GetCurrentThread(),&mask)&&mask.Group==c.group&&
                  mask.Mask==(KAFFINITY(1)<<c.index),"effective affinity mismatch");
        }
        auto actual=cpu_id();
        plan_->confirm(slot_,actual);
        return actual;
    }
    bool restore()noexcept {
        if(priority_changed_){
            if(!SetThreadPriority(GetCurrentThread(),THREAD_PRIORITY_NORMAL))return false;
            priority_changed_=false;
        }
        if(!changed_)return true;
        if(!SetThreadGroupAffinity(GetCurrentThread(),&saved_,nullptr))return false;
        changed_=false;return true;
    }
public:
    Binding(const Plan* plan,Evidence* proof,unsigned slot):plan_(plan),proof_(proof),slot_(slot){
        if(!plan_)return;
        check(slot<slots&&proof_,"invalid OPT3 role");
        proof_->tid=GetCurrentThreadId();
        check(GetThreadPriority(GetCurrentThread())==THREAD_PRIORITY_NORMAL,"unexpected initial priority");
        proof_->priority=plan_->priority();
        // A standalone, unpinned experiment, scoped to these peer roles.
        if(proof_->priority!=THREAD_PRIORITY_NORMAL){
            check(!plan_->bound(slot)&&SetThreadPriority(GetCurrentThread(),proof_->priority),"cannot set OPT3 priority");
            priority_changed_=true;
        }
        if(plan_->bound(slot)){
            const auto& c=plan_->targets.at(slot);
            GROUP_AFFINITY mask{};
            mask.Group=static_cast<WORD>(c.group);
            mask.Mask=KAFFINITY(1)<<c.index;
            check(SetThreadGroupAffinity(GetCurrentThread(),&mask,&saved_)!=FALSE,"cannot pin OPT3 role");
            changed_=true;
        }
        try {proof_->first=observe();} catch(...){restore();throw;}
    }
    Binding(const Binding&)=delete;
    Binding& operator=(const Binding&)=delete;
    ~Binding(){restore();}
    void finish(){
        if(!plan_)return;
        proof_->last=observe();
        check(restore(),"cannot restore CPU mask");
        proof_->complete=true;
    }
};

struct Scheduling {
    struct Ingress {unsigned cpu{},shard{}; size_t depth{},retries{};};
    struct Worker {unsigned cpu{},after{},shard{};};
    struct Publish {unsigned cpu{}; uint64_t retries{};};
    Plan plan;
    std::array<Evidence,slots> roles{};
    // Separate single-writer arrays. No disk I/O or allocation in the hot loop.
    std::vector<Ingress> ingress;
    std::vector<Worker> workers;
    std::vector<Publish> publications;
    Json peer_proof;
    Scheduling(const std::string& name,size_t n):plan(name),ingress(n),workers(n),publications(n){}
    Json summary()const {
        Json meta=plan.description();
        for(unsigned i=0;i<slots;++i) {
            if(i==reader)check(peer_proof.is_object(),"missing peer CPU proof");
            meta["threads"].push_back(i==reader?peer_proof:roles[i].json(i));
        }
        return meta;
    }
    template<class Output>
    void save(const std::filesystem::path& dir,const Output& out,const Json& peer) {
        check(peer.at("opt_plan")==plan.description()&&peer.at("cpu_roles")==plan.map(),
              "peer and owner topology differ");
        peer_proof=peer.at("opt_reader");
        check(peer_proof.at("role")=="reader"&&peer_proof.at("thread_priority")==plan.priority()&&
              peer_proof.at("priority_class")==NORMAL_PRIORITY_CLASS,"reader role or priority mismatch");
        plan.confirm(reader,peer_proof.at("first_cpu").get<unsigned>());
        plan.confirm(reader,peer_proof.at("last_cpu").get<unsigned>());
        std::ofstream csv(dir/"schedule.csv");
        csv<<"index,sequence,source_sequence,shard,admission_cpu,queue_before,enqueue_retries,worker_cpu,after_fit_cpu,publisher_cpu,publish_retries,predecessor\n";
        uint64_t total=0,latest_ready=0;
        size_t leader=0;
        for(size_t i=0;i<out.count;++i){
            auto& w=out.items[i];
            const auto& a=ingress.at(i);
            const auto& b=workers.at(i);
            const auto& c=publications.at(i);
            check(a.shard<4&&a.shard==b.shard&&a.depth<=1024,"incorrect worker assignment or queue bound");
            plan.confirm(admission,a.cpu);
            plan.confirm(a.shard,b.cpu);
            plan.confirm(a.shard,b.after);
            plan.confirm(publisher,c.cpu);
            // A later-ready earlier input imposes a lower bound on merge delay.
            // This does not by itself attribute the delay to OS preemption.
            csv<<i<<','<<i+3<<','<<w.input->sequence<<','<<a.shard<<','<<a.cpu<<','<<a.depth<<','
               <<a.retries<<','<<b.cpu<<','<<b.after<<','<<c.cpu<<','<<c.retries<<','
               <<(latest_ready>w.ready?leader:0)<<'\n';
            if(w.ready>latest_ready){latest_ready=w.ready;leader=i+3;}
            total+=c.retries;
        }
        csv.close();check(bool(csv)&&total==out.backoffs,"OPT3 producer sidecar or retries differ");
    }
};
} // namespace qmt::delivery::opt

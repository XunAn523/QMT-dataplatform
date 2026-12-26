// Offline verifier for the independent-process local 100-stock experiments.
// cl /std:c++20 /EHsc /O2 /I native/qmt/third_party opt_verify.cpp
#include <nlohmann/json.hpp>
#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <numeric>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {
namespace fs = std::filesystem;
using J = nlohmann::json;
using U = std::uint64_t;
using std::string, std::to_string;
using Stamps = std::map<string, U>;
using Series = std::vector<double>;
using Measurements = std::map<string, Series>;
constexpr size_t warmup = 1050, measured = 3500, books = warmup + measured, frames = books + 3;
constexpr char facts[] = "3a7eb07192009efc3ff06440102e8c287b3f442aca43925dc7bed2737dddecc8";
constexpr char archive[] = "a89325381d014e88d875385aa4daaf4d0578efe2f9f663aaca78806cac1547a1";
constexpr char v1[] = "f0abfaa3c3ce3aac29613435c68c533c5c22b69b36705a33d7a64a2b3ea34ca5";
constexpr const char* order[] = {"A1", "B1", "B2", "A2", "A3", "B3"};

struct Invalid : std::runtime_error { using std::runtime_error::runtime_error; };
void need(bool ok, const string& why) { if (!ok) throw Invalid(why); }
void contract(bool ok, const string& why) { if (!ok) throw std::runtime_error(why); }

J document(const fs::path& path) {
    need(fs::is_regular_file(path) && fs::file_size(path) < 8*1024*1024, "missing or oversized " + path.filename().string());
    std::ifstream in(path, std::ios::binary);
    need(bool(in), "cannot open " + path.filename().string());
    std::vector<std::set<string>> keys;
    auto unique = [&](int depth, J::parse_event_t event, J& value) {
        need(depth < 64, "excessive JSON nesting");
        using E = J::parse_event_t;
        if (event == E::object_start) keys.emplace_back();
        if (event == E::key) need(!keys.empty() && keys.back().insert(value.get<string>()).second,"duplicate JSON key");
        if (event == E::object_end) keys.pop_back();
        return true;
    };
    auto j = J::parse(in, unique);
    need(!in.bad() && j.is_object(), "invalid " + path.filename().string());
    return j;
}
U count(const J& doc, const string& key) {
    const auto& n = doc.at(key);
    need(n.is_number_unsigned(), "invalid unsigned field " + key);
    return n.get<U>();
}
void expect(const J& doc, const string& key, U wanted) {
    auto n = count(doc,key);
    contract(n == wanted, key + " expected " + to_string(wanted) + ", found " + to_string(n));
}
double number(const J& doc, const string& key) {
    const auto& n = doc.at(key);
    need(n.is_number(), "missing number " + key);
    auto value = n.get<double>();
    need(std::isfinite(value) && value >= 0, "invalid number " + key);
    return value;
}
string identity(const J& doc, const string& key, size_t n) {
    auto value = doc.at(key).get<string>();
    need(value.size() == n && value.find_first_not_of("0123456789abcdef") == string::npos &&
         value.find_first_not_of('0') != string::npos, "invalid identity " + key);
    return value;
}
void close_to(double actual, double expected, const string& key) {
    need(std::isfinite(actual) && std::abs(actual - expected) < 1e-7, "recomputed " + key + " differs from report");
}

// Fixed unquoted, ASCII CSV dialect emitted by the native tools. No implicit
// conversion, missing values, duplicate header fields or unconsumed tails.
class CSV {
    std::ifstream in;
    string file;
    std::vector<string> keys;
    size_t line = 1;
    static std::vector<string> fields(const string& s) {
        size_t pos = 0;
        std::vector<string> values;
        while (true) {
            auto end = s.find(',',pos);
            values.push_back(s.substr(pos,end-pos));
            if (end == string::npos) return values;
            pos = end+1;
        }
    }
public:
    CSV(const fs::path& p, const string& header) : in(p), file(p.filename().string()), keys(fields(header)) {
        string s;
        need(in && fs::is_regular_file(p) && fs::file_size(p) < 16*1024*1024 &&
             std::getline(in,s) && s == header, "missing or wrong header " + file);
    }
    Stamps next(const string& symbol = {}, const string& feed = {}) {
        string row;
        const string at = file + ":" + to_string(++line);
        need(bool(std::getline(in,row)) && row.size() < 1024, "truncated/oversized " + at);
        auto values = fields(row);
        need(values.size() == keys.size(), "column count " + at);
        Stamps result;
        for (size_t i=0; i<keys.size(); ++i) {
            const auto& key = keys[i];
            const auto& v = values[i];
            if (key == "symbol" || key == "feed") {
                contract(v == (key == "symbol" ? symbol : feed), "wrong " + key + " at " + at);
                continue;
            }
            U x{};
            auto parsed = std::from_chars(v.data(),v.data()+v.size(),x);
            need(!v.empty() && parsed.ec == std::errc{} && parsed.ptr == v.data()+v.size(), "invalid " + key + " at " + at);
            result.emplace(key,x);
        }
        return result;
    }
    void end() { need(in.peek()==std::char_traits<char>::eof() && in.eof() && !in.bad(), "extra rows or read error " + file); }
};

// The frozen 300 mixed events consist of three sweeps in identical symbol
// order. Another 4,250 snapshots start at source_sequence 701 after L1 data.
string symbol(size_t i) {
    size_t j=i%100;
    return j<50 ? to_string(600000+j)+".SH" : to_string(1000000+j-49).substr(1)+".SZ";
}
string feed(size_t i) {
    return i<100 || i>=300 ? "l2_quote" : i<200 ? "l2_order" : "l2_transaction";
}
size_t source_seq(size_t i) { return i+(i<300 ? 101 : 401); }

double us(U first, U last, U hz, const string& why) {
    need(first && last>=first, "invalid QPC order: " + why);
    return (last-first)*1e6/hz;
}

J stats(const Series& data, size_t first, size_t end, bool l1=false) {
    need(end>first && end<=data.size(), "incomplete sample window");
    std::vector<size_t> rank(end-first);
    std::iota(rank.begin(),rank.end(),first);
    std::sort(rank.begin(),rank.end(),[&](size_t a,size_t b){
        return data[a]!=data[b] ? data[a]<data[b] : a>b;
    });
    auto q = [&](size_t k){ return data[rank.at((k*rank.size()+999)/1000-1)]; };
    J report = {{"n",rank.size()},{"mean",std::accumulate(data.begin()+first,data.begin()+end,0.)/rank.size()},
                {"p50",q(500)},{"p95",q(950)},{"p99",q(990)},{"p999",q(999)},{"max",q(1000)}};
    for (int limit : {100,200,500,1000,5000}) {
        size_t n=0, streak=0, longest=0;
        for (size_t i=first; i<end; ++i) {
            if (data[i]>limit) { ++n; longest=std::max(longest,++streak); }
            else streak=0;
        }
        report["gt"+to_string(limit)]=n;
        report["longest_gt"+to_string(limit)]=longest;
    }
    for (size_t k=0; k<std::min<size_t>(10,rank.size()); ++k) {
        size_t i=rank[rank.size()-1-k];
        J row={{"index",i},{"us",data[i]}};
        if (!l1) {
            row["sequence"]=i+3;
            row["source_sequence"]=source_seq(i);
            row["symbol"]=symbol(i);
        }
        report["slowest"].push_back(std::move(row));
    }
    return report;
}
void compare_stats(const J& got, const J& built, const string& name) {
    const auto& ref=built.at(name);
    expect(ref,"n",count(got,"n"));
    for (auto field : {"p50","p95","p99","p999","max"})
        close_to(number(got,field),number(ref,field),name+"."+field);
}

struct Matrix {
    string stage, track, primary;
    bool raw, aa;
    std::set<string> runs;
    std::map<string,string> builds, profiles;
    std::map<string,U> windows;
    U hz=0, previous_end=0;
    bool guard_failed=false, no_gain=false;
    J result;
    Matrix(string step,string path) : stage(step),track(path),primary(path=="raw"?"received_view":"admitted_view"),
        raw(path=="raw"),aa(step=="OPT0") {
        result={{"schema","qmt.opt.matrix.v1"},{"stage",stage},{"track",track},{"primary",primary},
                {"order",J::array()},{"rounds",J::object()},{"checks",J::array()},{"manual_review",J::array()},
                {"issues",J::array()},{"scope","Paired peer timing and evidence only"},
                {"external_checks",{"G1-G6 including independent re-open and audit","binary, fixture and evidence hashes",
                                    "allocation, CPU placement and storage diagnostics as applicable","disk and database budgets"}}};
    }
    void review(const string& label,const string& reason) {
        result["manual_review"].push_back({{"round",label},{"reason",reason}});
    }
    void metadata(const J& r,const J& peer,const J& resource,const string& name) {
        const auto run=identity(r,"run",32);
        need(runs.insert(run).second, "duplicate run " + run);
        auto side=name.substr(0,1);
        const auto hash=identity(r,"source_hash",64);
        if (!builds.contains(side)) builds[side]=hash;
        need(hash==builds[side],"source changed mid-series");
        if (aa && !builds.empty()) need(hash==builds.begin()->second,"A/A mixed builds");
        if (!raw && (aa || stage=="OPT5") && side=="A") need(hash==v1,"release A must be frozen Windows v1");
        const auto pid=count(r,"owner_pid"), reader=count(r,"peer_pid");
        need(pid && reader && reader!=pid && count(peer,"pid")==reader,"producer/peer PID mismatch");
        const auto freq=count(r,"qpc_frequency");
        need(freq && freq<=1000000000 && (!hz || hz==freq) && count(peer,"clock_frequency")==freq,
             "QPC frequency inconsistent");
        hz=freq;
        need(r.at("external")==true && r.at("backend")=="win_shm_spsc" && peer.at("copy")==false &&
             peer.at("source_hash")==hash, "wrong consumer topology or build");
        contract(peer.at("status")=="PASS" && r.at("replay_complete")==true &&
                 r.at("failure").is_null() && r.at("archive_error").is_null(),"failed run");
        if (r.contains("track")) need(r.at("track")==track, "incorrect track");
        auto profile=peer.at("timing_profile").get<string>();
        need(!profile.empty(),"missing timing profile");
        if (stage<"OPT3") need(profile=="normal" && peer.at("cpu_roles")==J::array(),"unexpected reader tuning");
        if (!profiles.contains(side)) profiles[side]=profile;
        need(profiles[side]==profile,"timing profile changed mid-series");
        need(r.at("tape_sha256")==facts,"expanded input digest differs");
        expect(peer,"records",frames); expect(peer,"books",books);
        expect(r,"barriers",3); expect(r,"symbols",100); expect(r,"warmup",warmup); expect(r,"rate",350);
        expect(r,"l1_processed",400); expect(r,"l2_processed",books); expect(r,"records",books+2);
        expect(r,"bars",300); expect(r,"internal",books); expect(r,"public",books);
        for(auto key:{"rejected","dropped","lost","duplicates","unknown","failed","timeouts"})
            if(r.contains(key)) expect(r,key,0);
        const auto& workers=r.at("workers");
        need(workers.is_array() && workers.size()==4,"expected four workers");
        U sum=0;
        for(const auto& worker:workers){
            need(worker.is_number_unsigned() && worker>0 && worker<=books,"bad worker count");
            sum+=worker.get<U>();
        }
        contract(sum==books,"worker sum mismatch");
        const auto& prefix=r.at("prefix");
        expect(prefix,"accepted",400); expect(prefix,"processed",400);
        expect(prefix,"committed_minutes",300); expect(prefix,"pending_minutes",0);
        expect(prefix,"queryable_prefix",4552); expect(prefix,"verified_rows",14052);
        const auto& storage=r.at("storage");
        contract(storage.at("digest")==archive, "archive content mismatch");
        expect(storage,"rows",14052);
        auto group=count(storage,"group_us");
        need(group==1000 || (stage=="OPT4" && (group==500 || group==2000)), "unregistered commit window");
        if (!windows.contains(side)) windows[side]=group;
        need(windows[side]==group,"commit window changed mid-series");
        contract(storage.at("live_result_ack")==true && storage.at("first_chunk_before_last_admission")==true,
                 "no observed concurrent archive");
        const auto& p=r.at("pipeline");
        contract(count(storage,"peak_inflight")<=512 && count(p,"archive_lag_peak")<=1024,
                 "archive capacity exceeded");
        need(count(storage,"peak_inflight") && count(p,"archive_lag_peak") && count(p,"unmerged_peak"),
             "missing resource high-water mark");
        if (count(p,"publish_retries")) review(name,"nonzero publication retries require attribution");
        need(number(resource,"cpu_ms")>0 && number(resource,"peak_bytes")>0,"invalid combined process measurements");
        if(resource.contains("exit")) expect(resource,"exit",0);
        if(resource.contains("owner_pid")) expect(resource,"owner_pid",pid);
        if(resource.contains("peer_pid")) expect(resource,"peer_pid",reader);
    }

    // OPT3 alone requires equivalent observation on both sides. Other stages
    // retain their prior contracts and validate the sidecars whenever present.
    J topology;
    void schedule(const fs::path& dir,const string& name,const J& report,const J& peer,
                  const std::vector<Stamps>& stamps,J& round) {
        const bool enabled=report.contains("opt_timing");
        if(!enabled){
            need(stage!="OPT3" && !peer.contains("opt_plan") && !fs::exists(dir/"schedule.csv") &&
                 !fs::exists(dir/"peer"/"schedule.csv"),"absent or orphaned OPT3 evidence");
            return;
        }
        need(stage>="OPT3","placement was not registered for this stage");
        auto meta=report.at("opt_timing");
        const auto threads=meta.at("threads");
        meta.erase("threads");
        const auto profile=meta.at("profile").get<string>();
        need(meta.at("supported")==true&&meta.at("requested")==profile&&
             peer.at("timing_profile")==profile&&peer.at("opt_plan")==meta&&
             peer.at("cpu_roles")==meta.at("cpu_roles"),"unsupported, fallback or mismatched CPU plan");
        if(stage=="OPT3")need((name[0]=='A'?profile=="observe":profile=="pin7"||profile=="above"),"expected observe A and a registered OPT3 B");
        else need(profile=="above"||profile=="observe","diagnostic placement cannot qualify");
        if(stage=="OPT4")need(profile==profiles.at("A"),"unexpected OPT4 CPU change");
        if(stage=="OPT3"&&builds.contains("B"))need(builds.at("A")==builds.at("B"),"OPT3 must vary placement alone");
        need(count(meta,"fastest_available")>=7&&count(meta,"physical_available")>7&&
             count(meta,"physical_available")>=count(meta,"fastest_available"),"not enough distinct physical cores");
        auto cpus=meta.at("cpu_roles");
        need(cpus.is_array()&&threads.is_array()&&cpus.size()==7&&threads.size()==7,"expected seven roles");
        constexpr const char* roles[]={"shard0","shard1","shard2","shard3","publisher","reader","admission"};
        std::array<U,7> target{},last{},changes{},seen{};
        std::set<U> ids,tids;
        auto sample=[&](size_t slot,U cpu){
            need(cpu<65536u*64u && (profile!="pin7"||cpu==target.at(slot)),"actual CPU mismatch for "+string(roles[slot]));
            if(seen.at(slot)&&last[slot]!=cpu)++changes[slot];
            last[slot]=cpu;
            ++seen[slot];
        };
        for(size_t i=0;i<7;++i){
            auto& c=cpus.at(i); const auto& t=threads.at(i);
            const auto group=count(c,"group"),index=count(c,"cpu");
            need(c.at("role")==roles[i]&&t.at("role")==roles[i]&&c.at("pinned")==(profile=="pin7")&&
                 group==count(cpus.at(0),"group")&&group<65536&&index<64&&
                 count(c,"efficiency")==count(cpus.at(0),"efficiency"),"invalid physical role assignment");
            target[i]=group*64+index;
            need(ids.insert(target[i]).second&&count(t,"tid")&&tids.insert(count(t,"tid")).second,
                 "duplicate core or thread");
            expect(t,"priority_class",32); // NORMAL_PRIORITY_CLASS
            expect(t,"thread_priority",profile=="above"?1:0); // thread-local, never real-time
            sample(i,count(t,"first_cpu"));
            c.erase("pinned");
        }
        if(topology.is_null())topology=cpus;
        need(topology==cpus&&threads.at(5)==peer.at("opt_reader"),"CPU inventory or peer changed");
        CSV sender(dir/"schedule.csv","index,sequence,source_sequence,shard,admission_cpu,queue_before,enqueue_retries,worker_cpu,after_fit_cpu,publisher_cpu,publish_retries,predecessor");
        CSV receiver(dir/"peer"/"schedule.csv","sequence,reader_cpu");
        auto read_cpu=[&](U seq){
            auto r=receiver.next();
            contract(r.at("sequence")==seq,"reader CPU sidecar sequence");
            sample(5,r.at("reader_cpu"));
            return r.at("reader_cpu");
        };
        read_cpu(1); read_cpu(2);
        std::vector<Stamps> evidence;
        evidence.reserve(books);
        U predecessor=0,latest=0,publication_retries=0,blocked=0;
        std::array<U,4> inputs{},depths{},retries{};
        for(size_t i=0;i<books;++i){
            auto x=sender.next();
            const size_t shard=((i%100+50)%100)%4; // sorted policy order is Shenzhen, Shanghai
            const auto ready=stamps[i].at("ready");
            const auto earlier=latest>ready?predecessor:0;
            contract(x.at("index")==i&&x.at("sequence")==i+3&&x.at("source_sequence")==source_seq(i)&&
                     x.at("shard")==shard&&x.at("predecessor")==earlier,"CPU sidecar input or ordering mismatch at "+to_string(i));
            if(earlier)++blocked;
            x["prior_ready_delay_ticks"]=latest>ready?latest-ready:0;
            if(ready>latest){latest=ready;predecessor=i+3;}
            sample(6,x.at("admission_cpu"));
            sample(shard,x.at("worker_cpu"));
            sample(shard,x.at("after_fit_cpu"));
            sample(4,x.at("publisher_cpu"));
            x["reader_cpu"]=read_cpu(i+3);
            contract(x.at("queue_before")<=1024,"input queue exceeded bounded depth");
            ++inputs[shard];
            depths[shard]=std::max(depths[shard],x.at("queue_before"));
            need(x.at("enqueue_retries")<=std::numeric_limits<U>::max()-retries[shard]&&
                 x.at("publish_retries")<=std::numeric_limits<U>::max()-publication_retries,"retry counter overflow");
            retries[shard]+=x.at("enqueue_retries");
            publication_retries+=x.at("publish_retries");
            evidence.push_back(std::move(x));
        }
        read_cpu(frames);
        sender.end();receiver.end();
        for(size_t i=0;i<7;++i)sample(i,count(threads.at(i),"last_cpu"));
        for(size_t i=0;i<4;++i)contract(inputs[i]==report.at("workers").at(i),"worker projection differs");
        contract(publication_retries==count(report.at("pipeline"),"publish_retries"),"publisher retries differ");
        round["schedule"]={{"plan",meta},{"threads",threads},{"sampled_cpu_changes_by_role",changes},
                           {"worker_inputs",inputs},{"max_sampled_queue_before",depths},
                           {"enqueue_retries",retries},{"publish_retries",publication_retries},
                           {"preceding_later_ready_count",blocked}};
        auto detail=[&](U seq){
            const auto& event=evidence.at(seq-3);
            J row=event;
            row["symbol"]=symbol(seq-3);
            if(event.at("predecessor")){
                const auto ix=event.at("predecessor")-3;
                row["blocking_symbol"]=symbol(ix);
                row["blocking_shard"]=evidence.at(ix).at("shard");
            }
            return row;
        };
        for(auto window:{"warmup","steady","all"}){
            for(auto key:{primary,string("ready_view")})
                for(auto& item:round.at("groups").at(window).at(key).at("slowest"))
                    item["schedule"]=detail(count(item,"sequence"));
        }
        if(round.contains("tail_alerts"))
            for(auto& event:round.at("tail_alerts"))event["schedule"]=detail(count(event,"peak_sequence"));
    }

    J analyse(const fs::path& dir,const string& name) {
        const auto report=document(dir/"report.json"), peer=document(dir/"peer"/"summary.json"),
                   resources=document(dir/"resource.json");
        metadata(report,peer,resources,name);
        CSV tick(dir/"ticks.csv","index,planned,admitted,dequeued,ready,view,usable,released,journal_admit,durable_ack,queryable,verified");
        CSV book(dir/"peer"/"books.csv","sequence,formed_ticks,ready_ticks,received_ticks,input_ordinal");
        CSV rx(dir/"peer"/"trace.receiver.csv","sequence,observed_ticks,view_ticks,usable_ticks");
        CSV minutes(dir/"l1-ticks.csv","index,intent,pg_confirmed,send_attempt");
        need(fs::exists(dir/"source.csv")==raw, "track and source.csv presence disagree");
        std::vector<CSV> src;
        if(raw) src.emplace_back(dir/"source.csv","index,symbol,feed,source_sequence,received,envelope,payload,parsed,normal,routed,applied,cached,encoded,attempt,copied,commit_begin,commit_end,completed");
        std::vector<Stamps> trace;
        U last=previous_end;
        for(size_t i=0;i<frames;++i){
            auto row=rx.next();
            contract(row.at("sequence")==i+1,"peer sequence gap at " + to_string(i+1));
            need(row.at("observed_ticks") && last<=row.at("observed_ticks") &&
                 row.at("observed_ticks")<=row.at("view_ticks") && row.at("view_ticks")<=row.at("usable_ticks"),
                 "receiver timeline or round order at " + to_string(i+1));
            last=row.at("usable_ticks");
            trace.push_back(std::move(row));
        }
        rx.end();

        Measurements m;
        std::vector<Stamps> clocks;
        clocks.reserve(books);
        std::map<string,size_t> symbols;
        U first_plan=0, last_ack=0, last_admitted=0, last_released=0;
        size_t overlaps=0;
        for(size_t i=0;i<books;++i){
            auto t=tick.next(), b=book.next();
            const auto& c=trace.at(i+2);
            const auto pos=to_string(i);
            need(t.at("index")==i && b.at("sequence")==i+3 && b.at("input_ordinal")==i+2 &&
                 b.at("ready_ticks")==t.at("ready") && b.at("received_ticks")==t.at("view") &&
                 c.at("view_ticks")==t.at("view") && c.at("usable_ticks")==t.at("usable"),"trace join at "+pos);
            t["formed"]=b.at("formed_ticks");
            t["observed"]=c.at("observed_ticks");
            if(!i) first_plan=t.at("planned");
            need(first_plan>previous_end && t.at("planned")-first_plan==i*hz/350 &&
                 t.at("admitted")>=last_admitted && t.at("released")>=last_released,"feed timing/order at "+pos);
            last_admitted=t.at("admitted"); last_released=t.at("released");
            last_ack=std::max(last_ack,t.at("durable_ack"));
            if(i) need(t.at("queryable")==clocks[0].at("queryable") && t.at("verified")==clocks[0].at("verified"),
                       "inconsistent group visibility endpoint");
            auto interval=[&](const string& a,const string& z){
                string key=a+"_"+z;
                m[key].push_back(us(t.at(a),t.at(z),hz,key+" at "+pos));
            };
            interval("planned","admitted"); interval("planned","view"); interval("planned","usable");
            interval("admitted","dequeued"); interval("dequeued","formed"); interval("formed","ready");
            interval("ready","released"); interval("released","observed"); interval("observed","view"); interval("view","usable");
            interval("admitted","formed"); interval("admitted","ready"); interval("dequeued","ready");
            interval("formed","view"); interval("formed","usable"); interval("released","usable");
            interval("admitted","view"); interval("admitted","usable"); interval("ready","view"); interval("ready","usable");
            interval("ready","journal_admit"); interval("journal_admit","durable_ack"); interval("ready","durable_ack");
            interval("durable_ack","queryable"); interval("queryable","verified");
            interval("ready","queryable"); interval("ready","verified");
            if(raw){
                auto x=src.front().next(symbol(i),feed(i));
                contract(x.at("index")==i && x.at("source_sequence")==source_seq(i),"raw input identity at "+pos);
                t.insert(x.begin(),x.end());
                interval("planned","received"); interval("received","envelope"); interval("envelope","payload");
                interval("payload","parsed"); interval("parsed","normal"); interval("normal","admitted");
                interval("received","normal"); interval("received","admitted"); interval("admitted","routed");
                interval("routed","dequeued"); interval("dequeued","applied"); interval("applied","formed");
                interval("formed","cached"); interval("cached","ready"); interval("cached","view"); interval("cached","usable");
                interval("released","encoded"); interval("encoded","attempt"); interval("attempt","copied");
                interval("copied","commit_begin"); interval("commit_begin","commit_end"); interval("commit_end","completed");
                interval("commit_begin","observed"); interval("received","formed"); interval("received","cached");
                interval("received","ready"); interval("received","view"); interval("received","usable");
                // The reader can observe the published cursor before the producer's post-store QPC call.
                if(t.at("observed")<t.at("commit_end")) ++overlaps;
            }
            if(i>=warmup) ++symbols[symbol(i)];
            clocks.push_back(std::move(t));
        }
        tick.end(); book.end();
        if(raw) src.front().end();
        need(symbols.size()==100,"universe size");
        for(const auto& item:symbols) need(item.second==35,"symbol frequency");
        const auto& tail=clocks.back();
        const auto queryable=tail.at("queryable"), verified=tail.at("verified");
        need(clocks.front().at("durable_ack")<last_admitted,"first result not confirmed during intake");
        auto first=clocks.at(warmup).at("admitted");
        need(first<last_admitted,"invalid sample duration");
        const double actual=(measured-1)*1.0*hz/(last_admitted-first);
        need(actual>=349 && actual<=351,"admission rate outside [349,351]");
        close_to(actual,number(report,"actual_hz"),"actual_hz");
        need(number(report,"elapsed_ms")>=us(first_plan,verified,hz,"elapsed span")/1000.,"impossible elapsed_ms");
        close_to(us(clocks.front().at("admitted"),tail.at("usable"),hz,"consumer span"),
                 number(report.at("pipeline"),"first_admission_to_last_usable_us"),"consumer span");

        J round={{"run",report.at("run")},{"source_hash",report.at("source_hash")},{"owner_pid",report.at("owner_pid")},
                 {"peer_pid",peer.at("pid")},{"timing_profile",peer.at("timing_profile")},{"cpu_roles",peer.at("cpu_roles")},
                 {"qpc_frequency",hz},{"actual_hz",actual},{"elapsed_ms",report.at("elapsed_ms")},
                 {"resource",resources},{"pipeline",report.at("pipeline")},{"storage",report.at("storage")},
                 {"prefix",report.at("prefix")},{"workers",report.at("workers")},{"overlap_after_cursor",overlaps},
                 {"cpu_seconds_per_1000",number(resources,"cpu_ms")/books},
                 {"planned_start_tick",first_plan},{"last_verified_tick",verified},
                 {"drain_us",{{"last_accepted_last_fit_ack",us(last_admitted,last_ack,hz,"drain ack")},
                              {"last_accepted_queryable",us(last_admitted,queryable,hz,"drain PG")},
                              {"last_accepted_verified",us(last_admitted,verified,hz,"drain readback")}}}};
        const auto& latency=report.at("latency_us");
        U pg=0,send=0;
        Series confirm, attempt;
        for(size_t i=0;i<300;++i){
            auto t=minutes.next();
            if(!i){ pg=t.at("pg_confirmed"); send=t.at("send_attempt"); }
            need(i==t.at("index") && pg==t.at("pg_confirmed") && send==t.at("send_attempt") &&
                 pg<=send && send<=queryable && t.at("intent")>previous_end,"L1 clock/group at " + to_string(i));
            confirm.push_back(us(t.at("intent"),pg,hz,"intent to decision"));
            attempt.push_back(us(t.at("intent"),send,hz,"intent to CH request"));
        }
        minutes.end();
        round["l1"]["l1_confirm"]=stats(confirm,0,300,true);
        round["l1"]["l1_attempt"]=stats(attempt,0,300,true);
        for(auto key:{"l1_confirm","l1_attempt"}) compare_stats(round["l1"][key],latency,key);

        for(const string window:{"warmup","steady","all"}){
            const auto start=window=="steady"?warmup:0;
            const auto stop=window=="warmup"?warmup:books;
            auto& group=round["groups"][window];
            for(auto& [key,data]:m) {
                need(data.size()==books,"sample coverage "+key);
                group[key]=stats(data,start,stop);
            }
            // Include the entire local timeline for the slowest primary and delivery samples.
            for(auto key:{primary,string("ready_view")}){
                for(auto& item:group.at(key).at("slowest")){
                    const auto ix=item.at("index").get<size_t>();
                    item["qpc"]=clocks.at(ix);
                    item["feed"]=feed(ix);
                }
            }
        }
        const auto& steady=round["groups"]["steady"];
        for(const auto& [key,metric]:std::map<string,string>{
                {"late","planned_admitted"},{"merge_wait","ready_released"},{"queue","admitted_dequeued"},
                {"admit_ready","admitted_ready"},{"planned_usable","planned_usable"},{"ready_usable","ready_usable"},
                {"admit_usable","admitted_usable"},{"release_usable","released_usable"},
                {"storage_ack","journal_admit_durable_ack"},{"fit_queryable","ready_verified"}})
            compare_stats(steady.at(metric),latency,key);

        // Capture clock-defined seconds and retain delayed arrivals outside their planned bins.
        std::array<size_t,14> bins{};
        for(const auto& t:clocks) ++bins[std::min<U>(13,(t.at("admitted")-first_plan)/hz)];
        round["admissions_after_13s"]=bins[13];
        for(size_t sec=0;sec<13;++sec){
            J group={{"second",sec+1},{"phase",sec<3?"warmup":"steady"},{"actual_admissions",bins[sec]}};
            for(auto key:{primary,string("planned_admitted"),string("planned_view"),string("ready_usable")})
                group[key]=stats(m.at(key),sec*350,(sec+1)*350);
            round["seconds"].push_back(std::move(group));
        }
        const auto& values=m.at(primary);
        for(size_t i=0;i<books;){
            if(values[i]<=1000){ ++i; continue; }
            size_t j=i+1, worst=i;
            while(j<books && values[j]>1000){ if(values[j]>values[worst]) worst=j; ++j; }
            if(j-i>=3 || values[worst]>5000){
                J event={{"first_sequence",i+3},{"last_sequence",j+2},{"length",j-i},{"peak_us",values[worst]},
                         {"peak_sequence",worst+3},{"symbol",symbol(worst)},{"source_sequence",source_seq(worst)},
                         {"window",j<=warmup?"warmup":i>=warmup?"steady":"cross_boundary"},{"peak_qpc",clocks.at(worst)}};
                round["tail_alerts"].push_back(event);
            }
            i=j;
        }
        if(round.contains("tail_alerts")) review(name,"inspect thread evidence for >5 ms event or consecutive >1 ms events (including warmup)");
        schedule(dir,name,report,peer,clocks,round);
        previous_end=std::max(last,verified);
        return round;
    }

    using Triple=std::array<double,3>;
    static double median(Triple values){
        std::sort(values.begin(),values.end());
        return values[1];
    }
    double metric(const J& row,const string& key,const string& stat) const {
        if(key=="peak_bytes") return number(row.at("resource"),key);
        if(key=="cpu_seconds_per_1000") return number(row,key);
        if(key=="archive_lag_peak") return number(row.at("pipeline"),key);
        if(key=="l1_confirm" || key=="l1_attempt") return number(row.at("l1").at(key),stat);
        return number(row.at("groups").at("steady").at(key),stat);
    }
    Triple values(const string& side,const string& key,const string& stat) const {
        Triple out{};
        for(size_t i=0;i<3;++i)
            out[i]=metric(result.at("rounds").at(side+to_string(i+1)),key,stat);
        return out;
    }
    void gate(const string& key,const string& stat,double limit,bool objective=false,bool symmetric=false,bool report_only=false) {
        const auto a=values("A",key,stat),b=values("B",key,stat);
        const auto ma=median(a),mb=median(b);
        const bool improvement=limit<1.;
        auto valid=[&](double x,double y,bool pair){
            if(symmetric && y<x) std::swap(x,y);
            if(x==0) return !improvement && y==0;
            if(improvement && pair) return y<x;
            return y/x<=limit;
        };
        unsigned matches=0;
        for(size_t i=0;i<3;++i) if(valid(a[i],b[i],true)) ++matches;
        const bool passed=valid(ma,mb,false) && matches>=2;
        const auto den=symmetric?std::min(ma,mb):ma;
        const auto num=symmetric?std::max(ma,mb):mb;
        J item={{"metric",key},{"stat",stat},{"kind",report_only?"observation":symmetric?"AA":objective?"target":"guard"},
                {"A",a},{"B",b},{"median_A",ma},{"median_B",mb},{"limit",limit},{"pairs",matches},
                {"direction",improvement?"B<A":symmetric?"max/min<=limit":"B/A<=limit"},{"passed",passed}};
        item["B_over_A"]=ma?J(mb/ma):J(nullptr);
        item["reduction_pct"]=ma&&!aa?J((1-mb/ma)*100):J(nullptr);
        item["test_ratio"]=den?J(num/den):J(nullptr);
        result["checks"].push_back(item);
        if(!passed && !report_only){
            if(aa) review("matrix","A/A variation: "+key+"."+stat);
            else if(objective) no_gain=true;
            else guard_failed=true;
        }
    }
    void evaluate() {
        for(auto key:{primary,string("planned_view"),string("ready_view")}) gate(key,"p99",1.10);
        gate("ready_usable","p99",1.20);
        gate(primary,"p999",1.20);
        for(const auto key:{"ready_durable_ack","journal_admit_durable_ack","ready_queryable",
                            "ready_verified","l1_confirm","l1_attempt"}) gate(key,"p99",1.20,false,false,stage<"OPT4");
        gate("peak_bytes","peak",1.15);
        gate("cpu_seconds_per_1000","per_1000",1.15);
        const auto a=values("A",primary,"gt1000"), b=values("B",primary,"gt1000");
        const auto sa=std::accumulate(a.begin(),a.end(),0.),sb=std::accumulate(b.begin(),b.end(),0.);
        const double allowance=stage=="OPT3"?0:1;
        bool tail_ok=sb<=sa+allowance;
        result["checks"].push_back({{"metric",primary},{"stat","gt1000"},{"kind","guard"},{"A",a},{"B",b},
                                    {"sum_A",sa},{"sum_B",sb},{"allowance",allowance},{"passed",tail_ok}});
        if(!tail_ok){
            if(aa) review("matrix","A/A formal tail count");
            else guard_failed=true;
        }
        if(aa) gate(primary,"p99",1.20,false,true);
        if(stage=="OPT1") {
            gate("received_normal","p50",.80,true);
            gate(primary,"p99",.95,true);
        } else if(stage=="OPT2"){
            gate("dequeued_ready","p50",.90,true);
            gate(primary,"p99",1.,true);
            result["external_checks"].push_back("OPT2 deep-copy bytes per event mean ratio <= 0.80, allocation counts and peak");
        } else if(stage=="OPT3"){
            gate(primary,"p999",.85,true);
            gate("planned_view","p99",1.,true);
            result["external_checks"].push_back("ETW diagnostics for causal attribution, separate from the measured series");
        } else if(stage=="OPT4"){
            gate("ready_durable_ack","p99",.70,true);
            gate("journal_admit_durable_ack","p99",.80,true);
            gate("archive_lag_peak","max",1.,true);
        } else if(stage=="OPT5"){
            if(raw){
                gate(primary,"p50",.85,true);
                gate(primary,"p99",.90,true);
            } else {
                gate(primary,"p99",.95,true);
                gate(primary,"p999",1.,true);
                gate("ready_durable_ack","p99",.80,true);
            }
        }
        result["built_in_match"]=true;
        result["valid_rounds"]=6;
        result["input_sha256"]=facts;
        result["archive_sha256"]=archive;
        result["qpc_frequency"]=hz;
        result["builds"]=builds;
        result["group_us"]=windows;
        result["status"]=guard_failed?"FAIL":!result.at("manual_review").empty()?"REVIEW":no_gain?"NO_GAIN":"PASS";
    }
    int run(const fs::path& dir) {
        need((raw || track=="release") && (aa || stage=="OPT5" || (raw && stage=="OPT1") ||
             (!raw && (stage=="OPT2" || stage=="OPT3" || stage=="OPT4"))), "invalid stage/track");
        bool failure=false;
        for(const string label:order) {
            result["order"].push_back(label);
            try {
                auto row=analyse(dir/label,label);
                result["rounds"][label]=std::move(row);
            } catch(const std::exception& e) {
                bool invalid=dynamic_cast<const Invalid*>(&e) || dynamic_cast<const J::exception*>(&e) ||
                             dynamic_cast<const fs::filesystem_error*>(&e) || dynamic_cast<const std::out_of_range*>(&e);
                if(!invalid) failure=true;
                result["issues"].push_back({{"round",label},{"status",invalid?"UNVERIFIED":"FAIL"},{"error",e.what()}});
            }
        }
        result["valid_rounds"]=result.at("rounds").size();
        if(!result["issues"].empty()){
            result["status"]=failure?"FAIL":"UNVERIFIED";
            return 1;
        }
        evaluate();
        return result["status"]=="PASS"?0:2;
    }
};

void publish(const fs::path& dir,const J& result) {
    const auto path=dir/"comparison.json";
    need(!fs::is_symlink(fs::symlink_status(path)), "output cannot be a symbolic link");
    std::ofstream file(path,std::ios::binary|std::ios::trunc);
    file<<result.dump(-1,' ',true,J::error_handler_t::replace)<<'\n';
    file.close();
    need(bool(file),"cannot save comparison.json");
}
} // namespace

int main(int argc,char** argv) try {
    if(argc!=4) throw Invalid("usage: opt-verify OPT0|...|OPT5 release|raw MATRIX_DIR");
    const fs::path dir=argv[3];
    need(fs::is_directory(dir),"missing matrix directory");
    Matrix matrix(argv[1],argv[2]);
    int code=1;
    try { code=matrix.run(dir); }
    catch(const std::exception& e) {
        matrix.result["status"]="UNVERIFIED";
        matrix.result["issues"].push_back({{"error",e.what()}});
    }
    const auto& summary=matrix.result;
    publish(dir,summary);
    std::cout<<matrix.stage<<" "<<matrix.track<<" "<<summary.at("status").get<string>()
             <<" valid="<<summary.at("rounds").size()<<"/6 issues="<<summary.at("issues").size()
             <<" reviews="<<summary.at("manual_review").size()<<"\n";
    return code;
} catch(const std::exception& e) {
    std::cerr<<"UNVERIFIED "<<e.what()<<"\n";
    return 1;
}

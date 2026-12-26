#pragma once
#include "platform/store.hpp"
#include "platform/records.hpp"
#include "platform/peer.hpp"
#include "build_identity.hpp"
#include <bcrypt.h>
namespace qmt::platform {
inline std::string unique_id(){
    unsigned char b[16];
    require(BCryptGenRandom(nullptr,b,sizeof(b),BCRYPT_USE_SYSTEM_PREFERRED_RNG)>=0,"random identity unavailable");
    const char* d="0123456789abcdef";std::string id;
    for(auto x:b){id.push_back(d[x>>4]);id.push_back(d[x&15]);}
    return id;
}
inline Rows rows_for(const Archive& a){
    Rows rows;
    auto add=[&](const std::string& part,const J& list){
        size_t i=0;
        for(auto& item:list)rows.push_back({part,++i,item.dump()});
    };
    add("bars",a.bars);add("book_outputs",a.books);add("fit_records",a.records);add("quotes",a.quotes);
    return rows;
}
// Finalize a coherent view only after required receipts, verified reads and a closed source prefix.
inline J fence(const Archive& a,const Tape& tape,const Rows& restored){
    size_t records=0,books=0,bars=0,quotes=0;
    for(auto& r:restored){
        if(r.part=="fit_records"){
            require(r.idx==++records,"fit sequence");
            if(records==tape.l2_count+2)
                require(J::parse(r.body).at("body").at("request").at("op")=="end","missing End");
        }else if(r.part=="book_outputs")require(r.idx==++books,"book sequence");
        else if(r.part=="bars")require(r.idx==++bars&&a.bars.at(bars-1).dump()==r.body,"minute mismatch");
        else if(r.part=="quotes")require(r.idx==++quotes&&a.quotes.at(J::parse(r.body).at("symbol").get<std::string>()).dump()==r.body,"quote mismatch");
        else throw std::runtime_error("unknown row kind");
    }
    require(a.report.at("l1_processed")==tape.l1_count&&a.report.at("l2_processed")==tape.l2_count&&
        records==tape.l2_count+2&&bars==a.bars.size()&&quotes==a.quotes.size()&&
        books==a.report.at("internal").get<size_t>()+a.report.at("public").get<size_t>()&&
        (a.records.empty()||rows_for(a)==restored),"cannot confirm terminal prefix");
    std::set<std::pair<std::string,Time>> keys;
    for(auto& bar:a.bars){
        require(bar.at("quality")=="COMPLETE"&&keys.emplace(bar.at("symbol").get<std::string>(),bar.at("label_ns").get<Time>()).second,
            "bad or duplicate L1 minute");
    }
    return {{"accepted",tape.l1_count},{"processed",tape.l1_count},{"committed_minutes",keys.size()},
            {"pending_minutes",0},{"queryable_prefix",records},{"verified_rows",restored.size()}};
}
inline Store settings(const fs::path& root,const std::string& run,const J& secret){
    require(run.size()==32&&run.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid run identity");
    Store store;
    store.run=run;store.root=root/run;
    store.pg_password=secret.at("pg");store.ch_password=secret.at("ch");
    return store;
}
inline Archive execute(Store& store,const Tape& tape,unsigned shards,bool shared,unsigned rate=0,const fs::path& golden={},const std::string& channel={},bool independent=false,bool raw=false){
    require(fs::create_directory(store.root),"fresh run required");
    const auto start=std::chrono::steady_clock::now();
    auto archive_input=std::async(std::launch::async,[&]{
        Rows rows;
        for(auto& line:tape.raw)rows.push_back({"facts",rows.size()+1,line});
        store.ingest(rows);
    });
    Stream stream;
    std::vector<size_t> fit_index;
    fit_index.reserve(tape.l2_count);
    std::promise<L1Result> minutes_done;
    auto minutes_ready=minutes_done.get_future();
    JournalTask sink=[&](const Output& out,const std::atomic<bool>& cancel,std::atomic<size_t>& archived){
        Projection projection{tape};
        size_t i=0;
        bool l1_saved=false;
        store.stream(stream,[&](Rows& rows){
            require(!cancel.load(),"archive cancelled");
            auto emit=[&](bool fit,size_t idx,J&& record){
                rows.push_back({fit?"fit_records":"book_outputs",idx,record.dump()});
            };
            if(!projection.seq)projection.add(tape.configuration,J::array(),emit);
            if(i<out.count&&out.items[i].done.load(std::memory_order_acquire)){
                fit_index.push_back(rows.size());
                projection.ingest(out.items[i],emit);
                archived.store(++i,std::memory_order_release);
            }
            if(!l1_saved&&minutes_ready.wait_for(std::chrono::seconds(0))==std::future_status::ready){
                Archive l1;project_l1(l1,tape,minutes_ready.get());
                for(auto& bar:l1.bars)bar["committed"]=true;
                for(auto& row:rows_for(l1))rows.push_back(std::move(row));
                l1_saved=true;
            }
            if(i!=out.count||!l1_saved)return false;
            projection.add({{"op","end"}},J::array(),emit);
            return true;
        });
    };
    const auto name=channel.empty()?"qmt.cpp."+store.run:channel;
    std::unique_ptr<Peer> peer;
    std::function<unsigned()> attach;
    if(independent){
        require(shared&&channel.empty(),"standalone reader requires private SHM");
        peer=std::make_unique<Peer>(name,store.root);
        attach=[&]{peer->start();return peer->pid();};
    }
    auto [one,output]=run_lanes(tape,shards,shared,name,rate,independent||!channel.empty(),
        sink,[&](const auto& result){minutes_done.set_value(result);},attach,raw);
    if(peer)peer->collect(output);
    archive_input.get();
    auto a=assemble(tape,output,one,!channel.empty(),rate!=0);
    if(peer){
        a.report["external"]=true;
        if(output.scheduling) a.report["opt_timing"]=output.scheduling->summary();
        a.report["peer_pid"]=peer->pid();a.report["owner_pid"]=GetCurrentProcessId();
    }
    if(!golden.empty())compare(a,golden);
    // This is the immutable archive projection. It can become visible only
    // through the queryable catalog entry and a verified terminal receipt.
    for(auto& bar:a.bars)bar["committed"]=true;
    auto result=std::async(std::launch::async,[&]{
        auto receipt=store.commit(stream,[&](const Rows& rows,const std::string& sha){
            J seal=a.report;
            seal["run"]=store.run;seal["source_hash"]=QMT_SOURCE_HASH;
            seal["backend"]=shared?"win_shm_spsc":"inproc_spsc";
            seal["prefix"]=fence(a,tape,rows);
            seal["storage"]={{"rows",rows.size()},{"digest",sha}};
            seal["replay_complete"]=false;
            std::ofstream file(store.root/"sealed.tmp");
            file<<seal.dump();file.close();
            require(bool(file),"cannot seal result manifest");
            fs::rename(store.root/"sealed.tmp",store.root/"sealed.json");
        });
        receipt["first_chunk_before_last_admission"]=stream.first_chunk<output.items[output.count-1].accepted;
        receipt["live_result_ack"]=stream.receipts.at(1).ack<output.items[output.count-1].accepted;
        Rows{}.swap(stream.rows);
        auto progress=fence(a,tape,store.recover(receipt.at("digest")));
        stream.verified=ticks();
        return std::make_pair(receipt,progress);
    }).get();
    if(rate){
        const size_t warmup=3*rate;
        require(output.count==13*rate&&output.books==output.count,"missing benchmark messages");
        a.report["latency_us"]=latency(output,warmup);
        a.report["warmup"]=warmup;
        a.report["rate"]=rate;
        a.report["qpc_frequency"]=delivery::frequency();
        a.report["input_mode"]=raw?"raw":"preloaded";
        if(raw){
            std::size_t fast_count=0;
            for(size_t k=0;k<output.count;++k)fast_count+=output.timing[k].fast;
            a.report["raw_adapter"]={{"fast_quotes",fast_count},{"reference",output.count-fast_count}};
            std::ofstream details(store.root/"source.csv");
            std::ofstream queue(store.root/"enqueue.csv");
            queue<<"index,routed,enqueue_begin,enqueue_end,retries,dequeued\n";
            details<<"index,symbol,feed,source_sequence,received,envelope,payload,parsed,normal,routed,applied,cached,encoded,attempt,copied,commit_begin,commit_end,completed\n";
            for(size_t k=0;k<output.count;++k){
                const auto& m=output.timing[k];
                const auto& p=output.publication[k+2].publish;
                const auto& q=output.publication[k+2].queue;
                require(p.sequence==k+3&&p.ready==output.items[k].ready,"publish identity");
                details<<k<<','<<m.decoded.symbol<<','<<l2::feed_name(m.decoded.feed)<<','<<m.decoded.sequence<<','
                 <<m.received<<','<<m.envelope<<','<<m.payload<<','<<m.parsed<<','<<m.normal<<','<<m.routed<<','
                 <<m.applied<<','<<m.cached<<','<<p.encoded<<','<<p.attempt<<','<<q.copied<<','<<q.commit_begin<<','
                 <<q.commit_end<<','<<p.completed<<'\n';
                queue<<k<<','<<m.routed<<','<<m.enqueue_begin<<','<<m.enqueue_end<<','<<m.retries<<','<<output.items[k].dequeued<<'\n';
            }
            details.close();queue.close();require(bool(details)&&bool(queue),"source trace failed");
        }
        std::ofstream csv(store.root/"ticks.csv");
        csv<<"index,planned,admitted,dequeued,ready,view,usable,released,journal_admit,durable_ack,queryable,verified\n";
        std::vector<double> acknowledgements,visibility,confirmed,attempt;
        auto delta=[](uint64_t start,uint64_t stop){
            require(start&&start<=stop,"non-monotonic measurement");
            return (stop-start)*1e6/delivery::frequency();
        };
        require(fit_index.size()==output.count&&one.intent.size()==a.bars.size(),"missing archive clock");
        for(size_t i=0;i<output.count;++i){
            const auto& w=output.items[i];
            require(w.usable&&w.result.outputs.size()==1,"expected one Book per update");
            const auto& r=stream.receipts.at(fit_index[i]);
            require(w.ready<=r.admitted&&r.ack<=stream.queryable&&stream.queryable<=stream.verified,"premature history");
            csv<<i<<','<<w.planned<<','<<w.accepted<<','<<w.dequeued<<','<<w.ready<<','<<w.view<<','<<w.usable
                <<','<<w.released<<','<<r.admitted<<','<<r.ack<<','<<stream.queryable<<','<<stream.verified<<'\n';
            if(i>=warmup){
                acknowledgements.push_back(delta(r.admitted,r.ack));
                visibility.push_back(delta(w.ready,stream.verified));
            }
        }
        csv.close();require(bool(csv),"clock trace failed");
        std::ofstream l1trace(store.root/"l1-ticks.csv");
        l1trace<<"index,intent,pg_confirmed,send_attempt\n";
        for(size_t i=0;i<one.intent.size();++i){
            auto stamp=one.intent[i];
            confirmed.push_back(delta(stamp,stream.pg_confirmed));
            attempt.push_back(delta(stamp,stream.minute_send));
            l1trace<<i<<','<<stamp<<','<<stream.pg_confirmed<<','<<stream.minute_send<<'\n';
        }
        l1trace.close();require(bool(l1trace)&&stream.pg_confirmed<=stream.minute_send,"minute send not reserved");
        auto& stats=a.report["latency_us"];
        stats["storage_ack"]=distribution(std::move(acknowledgements));
        stats["fit_queryable"]=distribution(std::move(visibility));
        stats["l1_confirm"]=distribution(std::move(confirmed));
        stats["l1_attempt"]=distribution(std::move(attempt));
        a.report["actual_hz"]=(output.count-warmup-1)*1e6/
            delta(output.items[warmup].accepted,output.items[output.count-1].accepted);
    }
    a.report["run"]=store.run;
    a.report["source_hash"]=QMT_SOURCE_HASH;
    a.report["storage"]=result.first;
    const auto us=[](uint64_t span){return span*1e6/delivery::frequency();};
    uint64_t last=0;
    for(size_t i=0;i<output.count;++i)last=std::max(last,output.items[i].usable);
    a.report["pipeline"]={{"startup_us",us(output.start-output.init)},
        {"archive_lag_peak",output.max_lag},{"unmerged_peak",output.max_unmerged},
        {"publish_retries",output.backoffs}};
    if(last){
        a.report["pipeline"]["first_admission_to_last_usable_us"]=us(last-output.items[0].accepted);
        a.report["pipeline"]["init_to_last_usable_us"]=us(last-output.init);
    }
    a.report["prefix"]=result.second;
    a.report["elapsed_ms"]=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-start).count();
    a.report["replay_complete"]=true;
    a.report["backend"]=shared?"win_shm_spsc":"inproc_spsc";
    a.report["archive_error"]=nullptr;a.report["failure"]=nullptr;
    std::ofstream f(store.root/"report.tmp");f<<a.report.dump(2);f.close();
    require(bool(f),"report write failed");
    fs::rename(store.root/"report.tmp",store.root/"report.json");
    if(store.root.parent_path().filename()=="cases")std::ofstream(store.root/"as6-scratch")<<store.run;
    return a;
}
inline Archive reopen(const Store& store){
    Archive a;
    a.report=read_json(store.root/"report.json");
    auto rows=store.recover(a.report.at("storage").at("digest"));
    for(auto& r:rows){
        auto v=J::parse(r.body);
        if(r.part=="bars")a.bars.push_back(v);
        else if(r.part=="fit_records")a.records.push_back(v);
        else if(r.part=="book_outputs")a.books.push_back(v);
        else if(r.part=="quotes")a.quotes[v.at("symbol").get<std::string>()]=v;
        else throw std::runtime_error("invalid archive category");
    }
    require(a.report.at("failure").is_null()&&a.report.at("archive_error").is_null()&&
            a.report.at("prefix").at("verified_rows")==rows.size()&&a.report.at("storage").at("rows")==rows.size()&&
            a.report.at("bars")==a.bars.size()&&a.report.at("symbols")==a.quotes.size()&&
            a.report.at("records")==a.records.size()&&a.report.at("l2_processed").get<size_t>()+2==a.records.size()&&
            a.report.at("run").get<std::string>()==store.run&&a.report.at("replay_complete")==true&&
            a.report.at("prefix").at("queryable_prefix")==a.records.size()&&rows==rows_for(a),"invalid archive report");
    return a;
}
// Reconcile an interrupted PG decision without re-inserting a single CH row.
// This path never fabricates latency or replays a public delivery.
inline Archive resume(const Store& store){
    if(fs::exists(store.root/"report.json"))return reopen(store);
    auto r=read_json(store.root/"sealed.json");
    require(r.at("run")==store.run&&r.at("replay_complete")==false&&
        r.at("source_hash")==QMT_SOURCE_HASH&&r.at("storage").at("rows")==r.at("prefix").at("verified_rows"),
        "invalid recovery manifest");
    auto sha=r.at("storage").at("digest").get<std::string>();
    auto rows=store.recover(sha,true);
    require(rows.size()==r.at("storage").at("rows"),"recovery changed extent");
    r["replay_complete"]=true;r["recovered"]=true;
    r["archive_error"]=nullptr;r["failure"]=nullptr;
    auto pending=store.root/("resume-"+unique_id()+".tmp");
    std::ofstream f(pending);f<<r.dump(2);f.close();require(bool(f),"recovery report failed");
    fs::rename(pending,store.root/"report.json");
    if(store.root.parent_path().filename()=="cases")std::ofstream(store.root/"as6-scratch")<<store.run;
    return reopen(store);
}
}

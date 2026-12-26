#include "platform/store.hpp"
#include "delivery/clock.hpp"
#include "platform/store_trace.hpp"
#include <future>
#include <array>
#include <mutex>
#include <condition_variable>
#include <fstream>
#include "storage/journal.hpp"
#include "adapters/qmt/sha256.hpp"
#include <winhttp.h>
#include <libpq-fe.h>
#include <algorithm>
#include <sstream>
#include <memory>
#include <thread>

namespace qmt::platform {
namespace {
using Json=nlohmann::json;
using l1::wire::sha256;
void check(bool ok,const std::string& what){if(!ok)throw std::runtime_error(what);}
std::string pack(const Row& r){return Json::array({r.part,r.idx,r.body}).dump();}
std::string digest(const Rows& rows){
    std::string buf;
    for(const auto& r:rows)buf+=sha256(pack(r));
    return sha256(buf);
}
struct Pg {
    std::unique_ptr<PGconn,decltype(&PQfinish)> db{nullptr,PQfinish};
    explicit Pg(const Store& s) {
        const auto port=std::to_string(s.pg);
        const char* keys[]={"host","port","dbname","user","password","connect_timeout","sslmode","gssencmode","options",nullptr};
        const char* vals[]={"127.0.0.1",port.c_str(),"qmt_mock","qmtapp",s.pg_password.c_str(),"5","disable","disable",
                            "-c synchronous_commit=on -c statement_timeout=10000 -c lock_timeout=3000",nullptr};
        db.reset(PQconnectdbParams(keys,vals,0));
        check(db&&PQstatus(db.get())==CONNECTION_OK,"local PG unavailable");
        check(exec("SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on' AND NOT pg_is_in_recovery()")=="t",
            "PG durability settings");
    }
    std::string exec(const char* sql,std::vector<std::string> args={},bool test_lock=false){
        std::vector<const char*> vals;
        for(auto& x:args)vals.push_back(x.c_str());
        std::unique_ptr<PGresult,decltype(&PQclear)> res(PQexecParams(db.get(),sql,int(vals.size()),nullptr,
            vals.data(),nullptr,nullptr,0),PQclear);
        check(res!=nullptr,"PG result missing");
        auto status=PQresultStatus(res.get());
        if(test_lock){
            const auto state=PQresultErrorField(res.get(),PG_DIAG_SQLSTATE);
            check(state&&std::string_view(state)=="55P03","expected a PG row lock timeout");
            throw std::runtime_error("injected PG lock timeout");
        }
        check(status==PGRES_TUPLES_OK||status==PGRES_COMMAND_OK,"PG operation failed or unknown");
        return PQntuples(res.get())?PQgetvalue(res.get(),0,0):"";
    }
};
struct Http {
    HINTERNET handle;
    explicit Http(HINTERNET p):handle(p){check(bool(handle),"CH connection failed");}
    ~Http(){WinHttpCloseHandle(handle);}
};
std::string ch_sql(const Store& s,std::string query,const std::function<void(const std::string&)>& line={},uint64_t* attempt=nullptr){
    Http session(WinHttpOpen(L"qmt-native",WINHTTP_ACCESS_TYPE_NO_PROXY,nullptr,nullptr,0));
    WinHttpSetTimeouts(session.handle,5000,5000,15000,30000);
    Http conn(WinHttpConnect(session.handle,L"127.0.0.1",static_cast<INTERNET_PORT>(s.ch),0));
    Http req(WinHttpOpenRequest(conn.handle,L"POST",L"/",nullptr,nullptr,nullptr,0));
    DWORD policy=WINHTTP_OPTION_REDIRECT_POLICY_NEVER;
    check(!!WinHttpSetOption(req.handle,WINHTTP_OPTION_REDIRECT_POLICY,&policy,sizeof(policy)),"redirect policy");
    std::wstring header=L"X-ClickHouse-User: qmtapp\r\nX-ClickHouse-Key: ";
    header.append(s.ch_password.begin(),s.ch_password.end());header+=L"\r\n";
    if(attempt)*attempt=delivery::ticks();
    check(query.size()<128*1024*1024&&WinHttpSendRequest(req.handle,header.c_str(),DWORD(header.size()),
        query.data(),DWORD(query.size()),DWORD(query.size()),0)&&WinHttpReceiveResponse(req.handle,nullptr),"CH response unavailable");
    DWORD code=0,size=sizeof(code);
    check(WinHttpQueryHeaders(req.handle,WINHTTP_QUERY_STATUS_CODE|WINHTTP_QUERY_FLAG_NUMBER,nullptr,&code,&size,nullptr)&&code==200,
        "CH SQL HTTP status "+std::to_string(code));
    std::string reply;char buf[16384];DWORD n=0;
    do{
        check(WinHttpReadData(req.handle,buf,sizeof(buf),&n)&&reply.size()+n<=128*1024*1024,"CH read error");
        reply.append(buf,n);
        if(line){
            size_t start=0,end;
            while((end=reply.find('\n',start))!=std::string::npos){
                line(reply.substr(start,end-start));start=end+1;
            }
            if(start)reply.erase(0,start);
            check(reply.size()<=4*1024*1024,"CH row too large");
        }
    }while(n);
    check(!line||reply.empty(),"truncated CH row");
    check(!reply.starts_with("Code: "),"CH query error");
    return reply;
}
void validate(const Store& s){
    check(s.run.size()==32&&s.run.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid run");
    check(s.pg_password.size()==64&&s.ch_password.size()==64,"expected isolated credentials");
}
bool matching_ch(const Store& s,const Rows& rows){
    size_t index=0;
    ch_sql(s,"SELECT part,idx,body FROM qmt_cpp_mock.events WHERE run='"+s.run+
        "' ORDER BY part,idx FORMAT JSONEachRow",[&](const std::string& line){
        const auto j=Json::parse(line);
        const auto& expected=rows.at(index++);
        check(j.at("part")==expected.part&&j.at("idx")==expected.idx&&j.at("body")==expected.body,"CH data mismatch");
    });
    return index==rows.size();
}
storage::Options options(const Store& s){
    storage::Options o;
    o.max_payload=1024*1024;o.segment_bytes=4*1024*1024;
    o.pool_bytes=8*1024*1024;o.queue_bytes=4*1024*1024;
    o.queue_items=128;o.control_reserve=8;
    o.group_window=std::chrono::microseconds(s.group_us);
    return o;
}
void append(const Store& s,const char* name,const Rows& rows){
    using namespace storage;
    opt4::Trace trace;
    Journal journal(s.root/name,trace.track(options(s)));
    trace.backend.store(&journal,std::memory_order_release);
    opt4::Span offer;
    auto& ep=journal.endpoint();size_t sent=0,done=0;
    std::vector<bool> seen(rows.size());
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(90);
    while(done<rows.size()){
        check(std::chrono::steady_clock::now()<deadline,"unconfirmed IOCP tail");
        while(sent<rows.size()&&sent-done<512){
            const auto str=pack(rows[sent]);
            const auto attempt=delivery::ticks();
            if(!offer.first)offer.first=attempt;
            auto status=ep.try_append({1,sent+1},std::as_bytes(std::span(str.data(),str.size())));
            if(status==Admission::Backpressure){++offer.retries;break;}
            check(status==Admission::Accepted,"journal rejected");
            offer.admit=attempt;offer.begin=sent;offer.end=sent+1;offer.bytes=str.size();
            trace.submitted(offer);offer={};++sent;
        }
        Completion c{};
        if(!ep.try_poll(c)){std::this_thread::yield();continue;}
        check(c.outcome==Outcome::Durable&&c.id.hi==1&&c.id.lo&&c.id.lo<=sent&&!seen[c.id.lo-1],"invalid or duplicate receipt");
        trace.complete(c.id.lo-1,delivery::ticks());
        check(hex(c.position.payload_hash)==sha256(pack(rows[c.id.lo-1])),"journal checksum");
        seen[c.id.lo-1]=true;++done;
    }
    check(journal.close(),"journal close incomplete");
    trace.save(s.root,rows,true);
}
Rows restore(const Store& s,const char* name,size_t count){
    auto o=options(s);o.recovery_only=true;
    storage::Journal journal(s.root/name,o);
    Rows result;
    const auto physical=journal.durable_sequence();
    check(count<=65536&&physical&&physical<=count,"invalid catalog size");
    auto unpack=[&](const Json& row){
        check(result.size()<count&&row.is_array()&&row.size()==3,"invalid journal row");
        result.push_back({row.at(0),row.at(1),row.at(2)});
    };
    for(size_t i=1;i<=physical;++i){
        auto bytes=journal.read_verified({1,i});
        auto row=Json::parse(reinterpret_cast<const char*>(bytes.data()),reinterpret_cast<const char*>(bytes.data())+bytes.size());
        if(row.is_object()&&std::string_view(name)=="results"){
            const auto& group=row.at("qmt_rows_v1");
            check(group.is_array()&&group.size()>=2&&group.size()<=16,"invalid batch size");
            for(auto& item:group)unpack(item);
        }else unpack(row);
    }
    check(!journal.unknown_tail()&&result.size()==count&&
        !journal.inspect({1,physical+1})&&journal.close(),"unregistered journal tail");
    if(std::string_view(name)=="results")
        std::sort(result.begin(),result.end(),[](const Row& x,const Row& y){
            return std::tie(x.part,x.idx)<std::tie(y.part,y.idx);
        });
    return result;
}
}
void Store::ingest(const Rows& raw)const{
    validate(*this);
    Pg metadata(*this);
    metadata.exec("CREATE SCHEMA IF NOT EXISTS qmt_cpp_mock");
    metadata.exec("CREATE TABLE IF NOT EXISTS qmt_cpp_mock.runs (run text PRIMARY KEY, raw_count bigint NOT NULL, raw_sha text NOT NULL, "
        "state text NOT NULL, event_count bigint, event_sha text, created timestamptz NOT NULL DEFAULT now())");
    append(*this,"source",raw);
    check(metadata.exec("INSERT INTO qmt_cpp_mock.runs(run,raw_count,raw_sha,state) VALUES($1,$2,$3,'RAW') ON CONFLICT DO NOTHING RETURNING run",
        {run,std::to_string(raw.size()),digest(raw)})==run,"duplicate run identity");
}
// A single owner submits and polls Journal. Only contiguous durable rows
// may enter the columnar writer. One bounded chunk is in flight at a time.
void Store::legacy(Stream& data,const std::function<bool(Rows&)>& next)const{
    using namespace storage;
    using delivery::ticks;
    validate(*this);
    data.started=ticks();
    opt4::Trace trace;
    Journal journal(root/"results",trace.track(options(*this)));
    trace.backend.store(&journal,std::memory_order_release);
    opt4::Span offer;size_t contiguous=0;
    auto& ep=journal.endpoint();
    auto sink=column_sink(root/"events.parquet");
    std::future<void> writer;
    size_t sent=0,confirmed=0,shipped=0;
    bool end=false;
    const auto deadline=ticks()+delivery::frequency()*110;
    auto& rows=data.rows;
    auto& receipts=data.receipts;
    struct Batch{size_t begin,end;std::string digest;};
    std::vector<Batch> batches;
    while(!end||confirmed<rows.size()||shipped<confirmed){
        check(ticks()<deadline,"unconfirmed IOCP/column tail");
        if(!end&&rows.size()-sent<512){
            auto start=ticks(),old=rows.size();
            end=next(rows);
            check(rows.size()<=65536,"projection capacity");
            auto done=ticks();
            trace.projections.insert(trace.projections.end(),rows.size()-old,{start,done});
            for(auto i=old;i<rows.size();++i)trace.retained+=rows[i].body.size();
        }
        check(rows.size()<=65536,"stream capacity exceeded");
        while(sent<rows.size()&&sent-confirmed<512){
            // Co-locate an input and its outputs when already available.
            // No timer or partial confirmation is added. Recovery accepts both
            // the original row encoding and this versioned physical envelope.
            size_t end_ix=sent+1,bytes_hint=rows[sent].body.size();
            while(end_ix<rows.size()&&end_ix-sent<16&&end_ix-confirmed<512&&
                  rows[end_ix].part!="fit_records"&&bytes_hint+rows[end_ix].body.size()<=128*1024){
                bytes_hint+=rows[end_ix++].body.size();
            }
            std::string bytes;
            if(end_ix==sent+1)bytes=pack(rows[sent]);
            else{
                Json group=Json::array();
                for(auto i=sent;i<end_ix;++i)group.push_back(Json::array({rows[i].part,rows[i].idx,rows[i].body}));
                bytes=Json{{"qmt_rows_v1",std::move(group)}}.dump();
            }
            auto before=ticks();
            if(!offer.first||offer.end!=end_ix){offer={};offer.first=before;offer.end=end_ix;}
            auto status=ep.try_append({1,batches.size()+1},std::as_bytes(std::span(bytes.data(),bytes.size())));
            if(status==Admission::Backpressure){++offer.retries;break;}
            check(status==Admission::Accepted,"result rejected");
            offer.admit=before;offer.begin=sent;offer.bytes=bytes.size();
            trace.submitted(offer);offer={};
            batches.push_back({sent,end_ix,sha256(bytes)});
            receipts.insert(receipts.end(),end_ix-sent,Receipt{before,0});sent=end_ix;
            data.peak=std::max(data.peak,sent-confirmed);
        }
        Completion c{};
        while(ep.try_poll(c)){
            auto stamp=ticks();
            check(c.outcome==Outcome::Durable&&c.id.hi==1&&c.id.lo&&c.id.lo<=batches.size(),"invalid durable result");
            trace.complete(c.id.lo-1,stamp);
            const auto& batch=batches[c.id.lo-1];
            check(!receipts[batch.begin].ack&&hex(c.position.payload_hash)==batch.digest,"duplicate or corrupt receipt");
            for(size_t i=batch.begin;i<batch.end;++i)receipts[i].ack=stamp;
            while(confirmed<sent&&receipts[confirmed].ack)++confirmed;
            while(contiguous<trace.packets.size()&&trace.packets[contiguous].end<=confirmed)
                trace.packets[contiguous++].prefix=stamp;
        }
        if(confirmed-shipped>=512||(end&&confirmed==rows.size()&&confirmed>shipped)){
            if(writer.valid()){
                auto begin=ticks();
                writer.get();trace.queue_wait+=ticks()-begin;
            }
            auto finish=std::min(shipped+512,confirmed);
            Rows chunk(rows.begin()+shipped,rows.begin()+finish);
            auto first=shipped==0;
            opt4::Column col{shipped,finish,0,ticks()};
            for(auto& row:chunk)col.bytes+=row.body.size();
            trace.max_column_rows=std::max(trace.max_column_rows,chunk.size());
            trace.max_column_bytes=std::max(trace.max_column_bytes,col.bytes);
            writer=std::async(std::launch::async,[&,first,col,chunk=std::move(chunk)]()mutable{
                col.started=ticks();
                if(first){
                    ch_sql(*this,"CREATE DATABASE IF NOT EXISTS qmt_cpp_mock");
                    ch_sql(*this,"CREATE TABLE IF NOT EXISTS qmt_cpp_mock.events (run String,part String,idx UInt32,body String) ENGINE=MergeTree ORDER BY (run,part,idx)");
                }
                sink(chunk);col.encoded=ticks();
                std::string insert="INSERT INTO qmt_cpp_mock.events FORMAT JSONEachRow\n";
                bool have=false;
                for(auto& row:chunk)if(row.part!="bars"){have=true;insert+=Json{{"run",run},{"part",row.part},{"idx",row.idx},{"body",row.body}}.dump()+"\n";}
                if(have)ch_sql(*this,std::move(insert));
                col.finished=ticks();
                trace.columns.push_back(col);
                if(first)data.first_chunk=col.finished;
            });
            shipped=finish;++data.chunks;
        }
        if(!end&&sent==rows.size())Sleep(1);
        else std::this_thread::yield();
    }
    check(journal.close()&&journal.durable_sequence()==batches.size(),"incomplete stream");
    if(writer.valid())writer.get();
    sink({});
    check(shipped==sent&&sent==confirmed&&sent==rows.size(),"unconfirmed columnar tail");
    data.physical=batches.size();data.finished=ticks();
    data.diagnostics=trace.save(root,rows);
}

namespace {
using opt4::Tick;
using delivery::ticks;
using opt4::max_rows;
using opt4::max_pending;
using opt4::block_bytes;
std::string option(const char* key){
    char value[64]{};
    const auto n=GetEnvironmentVariableA(key,value,static_cast<DWORD>(sizeof(value)));
    check(n<sizeof(value),"oversized storage test option");
    return std::string(value,n);
}

// A storage-only, cooperative poll interval. Never set a system-wide clock
// resolution. A failed timer creation or wait is an explicit run failure.
class PollDelay {
    storage::Handle timer_;
    static HANDLE create(){
        constexpr DWORD high_resolution=0x00000002; // CREATE_WAITABLE_TIMER_HIGH_RESOLUTION
        HANDLE h=CreateWaitableTimerExW(nullptr,nullptr,high_resolution,TIMER_MODIFY_STATE|SYNCHRONIZE);
        if(!h&&GetLastError()==ERROR_INVALID_PARAMETER)
            h=CreateWaitableTimerExW(nullptr,nullptr,0,TIMER_MODIFY_STATE|SYNCHRONIZE);
        return h;
    }
public:
    PollDelay():timer_(create()){}
    void idle()const{
        LARGE_INTEGER due{};
        due.QuadPart=-2000; // 200 us target, not a guarantee on a preemptible OS.
        check(SetWaitableTimer(timer_.get(),&due,0,nullptr,nullptr,FALSE)&&
              WaitForSingleObject(timer_.get(),2000)==WAIT_OBJECT_0,"storage poll timer");
    }
};
struct Guard {
    std::atomic<bool> stopped{};
    std::mutex mutex;
    std::exception_ptr error;
    const Tick deadline=ticks()+110*delivery::frequency();
    void check_running()const{
        check(!stopped.load(std::memory_order_acquire)&&ticks()<deadline,"storage cancelled or timed out");
    }
    template<class Fn> void run(Fn&& fn)noexcept{
        try{fn();}catch(...){
            std::lock_guard lock(mutex);
            if(!error)error=std::current_exception();
            stopped.store(true,std::memory_order_release);
        }
    }
};
struct Packet {
    opt4::Span span;
    std::string encoded,digest;
};
struct Options4 {
    std::string fault;
    bool pack_ready{};
    explicit Options4(const Store& s):fault(option("QMT_OPT4_FAULT")){
        const auto pack_mode=option("QMT_OPT4_PACK");
        check(pack_mode.empty()||pack_mode=="0"||pack_mode=="1","invalid OPT4 packing switch");
        pack_ready=pack_mode=="1";
        if(!fault.empty()){
            check(s.root.parent_path().filename()=="cases","storage fault only in scratch cases");
            check(fault=="delay-column"||fault=="fail-column"||fault=="fail-project"||
                  fault=="ack-order"||fault=="ack-duplicate"||fault=="ack-hole"||
                  fault=="ack-corrupt"||fault=="short-write"||fault=="quota"||fault=="cancel"||
                  fault=="checkpoint"||fault=="pg-lock"||fault=="pg-unknown"||
                  fault=="ch-unknown"||fault=="commit-unknown","unknown OPT4 fault");
        }
    }
};

// Fresh storage per run. Slots are sized once and never relocated until all
// three roles join. A submitted packet publishes its immutable row interval,
// and the column dispatcher acquires it only after the entire prefix is durable.
struct Split {
    const Store& store;
    Stream& data;
    const Options4 setting;
    opt4::Trace trace;
    Guard guard;
    // The physical envelope owns the encoded bytes through try_append. SPSC
    // sends only the moved string handle. Credits include the borrowed front.
    rigtorp::SPSCQueue<Packet> pending{120};
    rigtorp::SPSCQueue<opt4::Column> columns{1};
    std::atomic<size_t> claimed{},claimed_bytes{},completed{};
    std::atomic<bool> projection_done{},column_end{};
    size_t queued{},submitted{},durable{},shipped{};
    size_t next_ack{};
    std::vector<size_t> body_prefix{0};
    std::vector<std::string> hashes;
    bool injected{};

    Split(const Store& s,Stream& d):store(s),data(d),setting(s){
        data.rows.resize(max_rows);
        data.receipts.reserve(max_rows);
        body_prefix.reserve(max_rows+1);
        hashes.reserve(max_rows);
        trace.projections.reserve(max_rows);
    }
    void project(const std::function<bool(Rows&)>& next){
        PollDelay timer;
        // The established callback uses rows.size() for absolute logical
        // positions. Moved-from placeholders retain only those offsets.
        Rows scratch;
        size_t published_bytes=0;
        bool end=false;
        while(!end){
            guard.check_running();
            if(setting.fault=="fail-project"&&queued>8)throw std::runtime_error("injected projection failure");
            const auto base=scratch.size();
            do{
                const auto old=scratch.size();
                const auto before=ticks();
                end=next(scratch);
                const auto after=ticks();
                check(scratch.size()>=old&&scratch.size()<=max_rows,"invalid projected extent");
                if(old==scratch.size())break;
                trace.projections.insert(trace.projections.end(),scratch.size()-old,{before,after});
                // A parameter experiment may pack multiple already available
                // inputs. There is no delay or wait to form a larger packet.
            }while(setting.pack_ready&&!end&&scratch.size()-base<14);
            if(base==scratch.size()){
                if(!end)timer.idle();
                continue;
            }
            for(size_t i=base;i<scratch.size();++i){
                check(scratch[i].body.size()<=1024*1024,"oversized logical body");
                trace.retained+=scratch[i].body.size();
                check(trace.retained<=256*1024*1024,"retained logical bytes exceed journal budget");
                data.rows[i]=std::move(scratch[i]);
            }
            while(queued<scratch.size()){
                Packet p;
                auto& span=p.span;
                span.begin=queued;span.end=queued+1;
                auto hint=data.rows[queued].body.size();
                while(span.end<scratch.size()&&span.end-queued<16){
                    const auto& row=data.rows[span.end];
                    if((!setting.pack_ready&&row.part=="fit_records")||hint+row.body.size()>128*1024)break;
                    hint+=row.body.size();++span.end;
                }
                if(span.end==queued+1)p.encoded=pack(data.rows[queued]);
                else{
                    Json group=Json::array();
                    for(auto i=queued;i<span.end;++i){
                        const auto& r=data.rows[i];
                        group.push_back(Json::array({r.part,r.idx,r.body}));
                    }
                    p.encoded=Json{{"qmt_rows_v1",std::move(group)}}.dump();
                }
                span.bytes=p.encoded.size();
                check(span.bytes<=1024*1024,"oversized physical request");
                p.digest=sha256(p.encoded);
                const auto end_row=span.end;
                const auto end_byte=published_bytes+span.bytes;
                Tick wait_start=0;
                for(;;){
                    guard.check_running();
                    const auto rows=end_row-claimed.load(std::memory_order_acquire);
                    const auto bytes=end_byte-claimed_bytes.load(std::memory_order_acquire);
                    if(rows<=max_pending&&bytes<=block_bytes&&pending.try_push(std::move(p))){
                        trace.queued_rows=std::max(trace.queued_rows,rows);
                        trace.queued_bytes=std::max(trace.queued_bytes,bytes);
                        if(wait_start)trace.throttle+=ticks()-wait_start;
                        break;
                    }
                    if(!wait_start)wait_start=ticks();
                    timer.idle();
                }
                queued=end_row;published_bytes=end_byte;
            }
        }
        projection_done.store(true,std::memory_order_release);
    }

    void consume(){
        PollDelay timer;
        auto sink=column_sink(store.root/"events.parquet");
        size_t pos=0;
        for(;;){
            guard.check_running();
            const bool done=column_end.load(std::memory_order_acquire);
            auto item=columns.front();
            if(!item){
                if(done)break;
                timer.idle();continue;
            }
            auto chunk=*item;
            columns.pop();
            check(chunk.begin==pos&&chunk.end>pos&&chunk.end<=max_rows,"noncontiguous column task");
            auto batch=std::span<const Row>(data.rows.data()+pos,chunk.end-pos);
            chunk.started=ticks();
            if(!pos){
                if(setting.fault=="delay-column")Sleep(1800);
                if(setting.fault=="fail-column")throw std::runtime_error("injected column failure");
                ch_sql(store,"CREATE DATABASE IF NOT EXISTS qmt_cpp_mock");
                ch_sql(store,"CREATE TABLE IF NOT EXISTS qmt_cpp_mock.events (run String,part String,idx UInt32,body String) ENGINE=MergeTree ORDER BY (run,part,idx)");
            }
            guard.check_running();
            sink(batch);
            chunk.encoded=ticks();
            std::string insert="INSERT INTO qmt_cpp_mock.events FORMAT JSONEachRow\n";
            bool have=false;
            for(const auto& row:batch)if(row.part!="bars"){
                have=true;
                insert+=Json{{"run",store.run},{"part",row.part},{"idx",row.idx},{"body",row.body}}.dump()+"\n";
            }
            if(have)ch_sql(store,std::move(insert));
            chunk.finished=ticks();
            if(!pos)data.first_chunk=chunk.finished;
            trace.columns.push_back(chunk);
            pos=chunk.end;
            completed.store(pos,std::memory_order_release);
        }
        sink({});
    }

    bool submit(storage::Endpoint& ep){
        auto* p=pending.front();
        if(!p)return false;
        auto& span=p->span;
        check(span.begin==submitted&&span.end>submitted&&span.end<=max_rows,"broken projected packet");
        if(span.end-durable>max_pending)return false;
        const auto id=hashes.size()+1;
        const auto stamp=ticks();
        if(!span.first)span.first=stamp;
        const auto status=ep.try_append({1,id},std::as_bytes(std::span(p->encoded.data(),p->encoded.size())));
        if(status==storage::Admission::Backpressure){++span.retries;return false;}
        check(status==storage::Admission::Accepted,"result journal admission rejected");
        span.admit=stamp;
        trace.submitted(span);
        hashes.push_back(std::move(p->digest));
        for(auto i=span.begin;i<span.end;++i)body_prefix.push_back(body_prefix.back()+data.rows[i].body.size());
        data.receipts.insert(data.receipts.end(),span.end-submitted,Receipt{stamp,0});
        submitted=span.end;
        data.peak=std::max(data.peak,submitted-durable);
        const auto n=span.bytes;
        pending.pop();
        claimed_bytes.fetch_add(n,std::memory_order_release);
        claimed.store(submitted,std::memory_order_release);
        return true;
    }
    void accept(const storage::Completion& c,Tick stamp){
        check(c.outcome==storage::Outcome::Durable&&c.id.hi==1&&c.id.lo&&c.id.lo<=hashes.size()&&
              c.position.sequence==c.id.lo,"invalid durable result");
        const auto idx=static_cast<size_t>(c.id.lo-1);
        auto& p=trace.packets.at(idx);
        check(!p.ack&&storage::hex(c.position.payload_hash)==hashes[idx],"duplicate or corrupt receipt");
        trace.complete(idx,stamp);
        for(auto i=p.begin;i<p.end;++i)data.receipts[i].ack=stamp;
        while(next_ack<trace.packets.size()&&trace.packets[next_ack].ack){
            auto& done=trace.packets[next_ack++];
            check(done.begin==durable,"invalid durable prefix");
            done.prefix=stamp;
            durable=done.end;
        }
    }
    // No caller other than this thread ever uses the Journal endpoint. In
    // particular, Backpressure does not suspend polling or retry an accepted ID.
    void pump(storage::Journal& journal){
        PollDelay timer;
        auto& ep=journal.endpoint();
        storage::Completion withheld{};
        bool holding=false;
        Tick blocked_at=0;
        for(;;){
            guard.check_running();
            bool progress=false;
            storage::Completion c{};
            while(ep.try_poll(c)){
                const auto stamp=ticks();
                progress=true;
                if(c.id.lo==2&&(setting.fault=="ack-order"||setting.fault=="ack-hole")){
                    withheld=c;holding=true;continue;
                }
                if(c.id.lo==2&&setting.fault=="ack-corrupt")c.position.payload_hash[0]^=std::byte{1};
                accept(c,stamp);
                if(c.id.lo==2&&setting.fault=="ack-duplicate")accept(c,ticks());
                if(holding){
                    check(durable==trace.packets.front().end&&shipped<=durable,"crossed receipt gap");
                    check(setting.fault!="ack-hole","injected missing middle receipt");
                    accept(withheld,ticks());holding=false;injected=true;
                }
            }
            const bool done=projection_done.load(std::memory_order_acquire)&&!pending.front();
            const auto waiting=durable-shipped;
            if(waiting>=max_pending||(done&&durable==submitted&&waiting)){
                // Limit queued + active to two chunks, both in rows and bytes.
                // Acquire completed before dispatch so the concurrent owner can
                // keep polling even if no downstream task can be submitted.
                const auto completed_rows=completed.load(std::memory_order_acquire);
                auto end=shipped;
                while(end<durable&&end-shipped<max_pending&&
                      body_prefix[end+1]-body_prefix[shipped]<=block_bytes)++end;
                check(end>shipped,"column byte budget exceeded");
                const auto body=body_prefix[end]-body_prefix[shipped];
                const auto unconsumed=body_prefix[end]-body_prefix[completed_rows];
                if(end-completed_rows<=2*max_pending&&unconsumed<=2*block_bytes&&
                   columns.try_push(opt4::Column{shipped,end,body,ticks()})){
                    trace.max_column_rows=std::max(trace.max_column_rows,end-completed_rows);
                    trace.max_column_bytes=std::max(trace.max_column_bytes,unconsumed);
                    shipped=end;++data.chunks;progress=true;
                    if(blocked_at){trace.queue_wait+=ticks()-blocked_at;blocked_at=0;}
                }else if(!blocked_at)blocked_at=ticks();
            }
            if(done&&shipped==submitted&&submitted==durable){
                check(!holding&&(!setting.fault.starts_with("ack-")||injected),"receipt fault not exercised");
                break;
            }
            // Do not build a second unbounded confirmed queue behind a stalled sink.
            if(!blocked_at&&durable-shipped<max_pending){
                for(size_t i=0;i<16&&submit(ep);++i)progress=true;
            }
            if(!progress)timer.idle();
        }
        column_end.store(true,std::memory_order_release);
    }
    void run(const std::function<bool(Rows&)>& next){
        data.started=ticks();
        data.split=true;
        auto config=trace.track(options(store));
        config.poll_active_batch=true;
        if(setting.fault=="short-write")config.write_chunk=1024;
        if(setting.fault=="quota")config.max_log_bytes=config.segment_bytes;
        if(setting.fault=="cancel")config.cancel_writes=true;
        if(setting.fault=="checkpoint"){
            auto observe=config.fault;
            config.fault=[observe](const char* phase){
                observe(phase);
                if(std::string_view(phase)=="before_checkpoint_write")
                    throw std::runtime_error("injected checkpoint refusal");
            };
        }
        storage::Journal journal(store.root/"results",std::move(config));
        trace.backend.store(&journal,std::memory_order_release);
        std::jthread producer,writer;
        guard.run([&]{
            writer=std::jthread([this]{guard.run([this]{consume();});});
            producer=std::jthread([&]{guard.run([&]{project(next);});});
            pump(journal);
        });
        if(producer.joinable())producer.join();
        if(writer.joinable())writer.join();
        const bool closed=journal.close();
        if(guard.error){
            // A partial observation is not a commit decision. A lost completion
            // remains unresolved even if a backend checkpoint advanced.
            try{
                Json cut={{"run",store.run},{"phase","result-stream"},{"fault",setting.fault},
                    {"replay_complete",false},{"submitted",submitted},{"confirmed_prefix",durable},
                    {"unconfirmed",submitted-durable},{"shipped",shipped},{"completed",completed.load()},
                    {"backend_sequence",journal.durable_sequence()},{"physical_submitted",hashes.size()},
                    {"inflight_peak",data.peak},{"journal_closed_cleanly",closed}};
                std::ofstream(store.root/"storage-failure.json")<<cut.dump();
            }catch(...){/* Preserve the first error, e.g. an out-of-space condition. */}
            std::rethrow_exception(guard.error);
        }
        check(closed&&!journal.unknown_tail()&&journal.durable_sequence()==hashes.size(),"incomplete result journal");
        check(submitted&&queued==submitted&&submitted==durable&&durable==shipped&&
              shipped==completed.load()&&data.chunks==trace.columns.size(),"column or receipt gap");
        data.rows.resize(submitted);
        data.physical=hashes.size();data.finished=ticks();
        data.diagnostics=trace.save(store.root,data.rows);
        data.diagnostics["pack_ready"]=setting.pack_ready;
        data.diagnostics["poll_active_batch"]=true;
        if(!setting.fault.empty())data.diagnostics["injection"]=setting.fault;
        if(setting.fault=="delay-column"){
            const auto& first=trace.columns.front();
            const auto active=std::count_if(trace.packets.begin(),trace.packets.end(),[&](const auto& p){
                return p.ack>first.started&&p.ack<first.finished;
            });
            data.diagnostics["acks_during_first_chunk"]=active;
        }
    }
};
} // namespace

void Store::stream(Stream& data,const std::function<bool(Rows&)>& next)const{
    validate(*this);
    check(data.rows.empty()&&data.receipts.empty(),"fresh stream required");
    const auto mode=option("QMT_OPT4_LEGACY");
    check(mode.empty()||mode=="0"||mode=="1","invalid OPT4 storage switch");
    if(mode=="1"){
        check(option("QMT_OPT4_FAULT").empty(),"fault injection requires split storage");
        legacy(data,next);
    }else Split(*this,data).run(next);
}
Json Store::commit(Stream& data,const Prepare& prepare)const{
    validate(*this);
    auto& rows=data.rows;
    std::sort(rows.begin(),rows.end(),[](const Row& x,const Row& y){
        return std::tie(x.part,x.idx)<std::tie(y.part,y.idx);
    });
    auto elapsed=[&](uint64_t stamp){return (stamp-data.started)*1000.0/delivery::frequency();};
    Pg metadata(*this);
    auto sha=digest(rows);
    prepare(rows,sha);
    const auto injection=data.diagnostics.value("injection",std::string{});
    std::unique_ptr<Pg> test_lock;
    if(injection=="pg-lock"){
        // Only the isolated case's RAW row, on a separate short-lived session.
        test_lock=std::make_unique<Pg>(*this);
        test_lock->exec("BEGIN");
        check(test_lock->exec("SELECT run FROM qmt_cpp_mock.runs WHERE run=$1 AND state='RAW' FOR UPDATE",
                              {run})==run,"test row missing");
    }
    check(metadata.exec("UPDATE qmt_cpp_mock.runs SET state='DURABLE',event_count=$2,event_sha=$3 WHERE run=$1 AND state='RAW' RETURNING run",
        {run,std::to_string(rows.size()),sha},bool(test_lock))==run,"unknown result receipt");
    data.pg_confirmed=delivery::ticks();
    if(injection=="pg-unknown")throw std::runtime_error("injected PG durable reply loss");
    // The PG transaction reserves the complete group. Only now may the
    // minute projection be sent to the required ClickHouse destination.
    std::string minutes="INSERT INTO qmt_cpp_mock.events FORMAT JSONEachRow\n";
    bool pending=false;
    for(const auto& row:rows)if(row.part=="bars"){
        minutes+=Json{{"run",run},{"part",row.part},{"idx",row.idx},{"body",row.body}}.dump()+"\n";
        pending=true;
    }
    if(pending)ch_sql(*this,std::move(minutes),{},&data.minute_send);
    if(injection=="ch-unknown")throw std::runtime_error("injected CH minute reply loss");
    if(crash_after_durable&&root.parent_path().filename()=="cases")std::_Exit(86);
    check(matching_columnar(root/"events.parquet",rows),"Parquet readback mismatch");
    check(matching_ch(*this,rows),"CH content differs");
    check(metadata.exec("UPDATE qmt_cpp_mock.runs SET state='QUERYABLE' WHERE run=$1 AND state='DURABLE' AND event_sha=$2 RETURNING run",
        {run,sha})==run,"unknown catalog commit");
    data.queryable=delivery::ticks();
    if(injection=="commit-unknown")throw std::runtime_error("injected PG queryable reply loss");
    return {{"stream_ms",elapsed(data.finished)},{"pg_elapsed_ms",elapsed(data.pg_confirmed)},
            {"queryable_elapsed_ms",elapsed(data.queryable)},{"rows",rows.size()},{"digest",sha},
            {"pipeline_mode",data.split?"split":"legacy"},{"diagnostics",data.diagnostics},
            {"physical_rows",data.physical},{"peak_inflight",data.peak},{"chunks",data.chunks},{"group_us",group_us}};
}
// Retire only verified scratch cases. Production and legacy runs have no marker.
void Store::retire(const std::string& expected_digest)const{
    validate(*this);
    check(root.parent_path().filename()=="cases","scratch cases only");
    std::ifstream marker(root/"as6-scratch");
    std::string id;marker>>id;
    check(id==run,"scratch id mismatch");
    Pg metadata(*this);
    check(metadata.exec("UPDATE qmt_cpp_mock.runs SET state='RETIRED' WHERE run=$1 AND state='QUERYABLE' AND event_sha=$2 RETURNING run",
        {run,expected_digest})==run,"retirement failed");
}
Rows Store::recover(const std::string& expected_digest,bool reconcile)const{
    validate(*this);
    Pg metadata(*this);
    auto row=metadata.exec("SELECT row_to_json(r)::text FROM qmt_cpp_mock.runs r WHERE run=$1 AND (state='QUERYABLE' OR (state='DURABLE' AND $2='yes'))",{run,reconcile?"yes":"no"});
    check(!row.empty(),"incomplete or unknown run");
    auto info=Json::parse(row);
    check(info.at("event_sha")==expected_digest,"catalog digest differs from receipt");
    auto source=restore(*this,"source",info.at("raw_count"));
    check(digest(source)==info.at("raw_sha").get<std::string>(),"source digest changed");
    auto rows=restore(*this,"results",info.at("event_count"));
    check(digest(rows)==info.at("event_sha").get<std::string>()&&matching_columnar(root/"events.parquet",rows)&&
        matching_ch(*this,rows),"readback conflict");
    if(reconcile&&info.at("state")=="DURABLE"){
        check(metadata.exec("UPDATE qmt_cpp_mock.runs SET state='QUERYABLE' WHERE run=$1 AND state='DURABLE' AND event_sha=$2 RETURNING run",
              {run,expected_digest})==run,"concurrent recovery or changed run");
    }
    return rows;
}
}

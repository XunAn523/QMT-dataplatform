#include "platform/store.hpp"
#include "delivery/clock.hpp"
#include <future>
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
    std::string exec(const char* sql,std::vector<std::string> args={}){
        std::vector<const char*> vals;
        for(auto& x:args)vals.push_back(x.c_str());
        std::unique_ptr<PGresult,decltype(&PQclear)> res(PQexecParams(db.get(),sql,int(vals.size()),nullptr,
            vals.data(),nullptr,nullptr,0),PQclear);
        check(res!=nullptr,"PG result missing");
        auto status=PQresultStatus(res.get());
        check(status==PGRES_TUPLES_OK||status==PGRES_COMMAND_OK,"PG operation failed or unknown");
        return PQntuples(res.get())?PQgetvalue(res.get(),0,0):"";
    }
};
struct Http {
    HINTERNET handle;
    explicit Http(HINTERNET p):handle(p){check(bool(handle),"CH connection failed");}
    ~Http(){WinHttpCloseHandle(handle);}
};
std::string ch_sql(const Store& s,std::string query){
    Http session(WinHttpOpen(L"qmt-native",WINHTTP_ACCESS_TYPE_NO_PROXY,nullptr,nullptr,0));
    WinHttpSetTimeouts(session.handle,5000,5000,15000,30000);
    Http conn(WinHttpConnect(session.handle,L"127.0.0.1",static_cast<INTERNET_PORT>(s.ch),0));
    Http req(WinHttpOpenRequest(conn.handle,L"POST",L"/",nullptr,nullptr,nullptr,0));
    DWORD policy=WINHTTP_OPTION_REDIRECT_POLICY_NEVER;
    check(!!WinHttpSetOption(req.handle,WINHTTP_OPTION_REDIRECT_POLICY,&policy,sizeof(policy)),"redirect policy");
    std::wstring header=L"X-ClickHouse-User: qmtapp\r\nX-ClickHouse-Key: ";
    header.append(s.ch_password.begin(),s.ch_password.end());header+=L"\r\n";
    check(query.size()<128*1024*1024&&WinHttpSendRequest(req.handle,header.c_str(),DWORD(header.size()),
        query.data(),DWORD(query.size()),DWORD(query.size()),0)&&WinHttpReceiveResponse(req.handle,nullptr),"CH response unavailable");
    DWORD code=0,size=sizeof(code);
    check(WinHttpQueryHeaders(req.handle,WINHTTP_QUERY_STATUS_CODE|WINHTTP_QUERY_FLAG_NUMBER,nullptr,&code,&size,nullptr)&&code==200,
        "CH SQL HTTP status "+std::to_string(code));
    std::string reply;char buf[16384];DWORD n=0;
    do{
        check(WinHttpReadData(req.handle,buf,sizeof(buf),&n)&&reply.size()+n<=128*1024*1024,"CH read error");
        reply.append(buf,n);
    }while(n);
    check(!reply.starts_with("Code: "),"CH query error");
    return reply;
}
void validate(const Store& s){
    check(s.run.size()==32&&s.run.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid run");
    check(s.pg_password.size()==64&&s.ch_password.size()==64,"expected isolated credentials");
}
Rows ch_rows(const Store& s){
    auto data=ch_sql(s,"SELECT part,idx,body FROM qmt_cpp_mock.events WHERE run='"+s.run+
        "' ORDER BY part,idx FORMAT JSONEachRow");
    std::istringstream stream(data);
    Rows rows;std::string line;
    while(std::getline(stream,line)){
        auto j=Json::parse(line);
        rows.push_back({j.at("part").get<std::string>(),j.at("idx").get<uint64_t>(),j.at("body").get<std::string>()});
    }
    return rows;
}
storage::Options options(const Store& s){
    storage::Options o;
    o.max_payload=1024*1024;o.segment_bytes=4*1024*1024;
    o.group_window=std::chrono::microseconds(s.group_us);
    return o;
}
void append(const Store& s,const char* name,const Rows& rows){
    using namespace storage;
    Journal journal(s.root/name,options(s));
    auto& ep=journal.endpoint();size_t sent=0,done=0;
    std::vector<bool> seen(rows.size());
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(90);
    while(done<rows.size()){
        check(std::chrono::steady_clock::now()<deadline,"unconfirmed IOCP tail");
        while(sent<rows.size()&&sent-done<512){
            const auto str=pack(rows[sent]);
            auto status=ep.try_append({1,sent+1},std::as_bytes(std::span(str.data(),str.size())));
            if(status==Admission::Backpressure)break;
            check(status==Admission::Accepted,"journal rejected");++sent;
        }
        Completion c{};
        if(!ep.try_poll(c)){std::this_thread::yield();continue;}
        check(c.outcome==Outcome::Durable&&c.id.hi==1&&c.id.lo&&c.id.lo<=sent&&!seen[c.id.lo-1],"invalid or duplicate receipt");
        check(hex(c.position.payload_hash)==sha256(pack(rows[c.id.lo-1])),"journal checksum");
        seen[c.id.lo-1]=true;++done;
    }
    check(journal.close(),"journal close incomplete");
}
Rows restore(const Store& s,const char* name,size_t count){
    auto o=options(s);o.recovery_only=true;
    storage::Journal journal(s.root/name,o);
    Rows result;
    check(count<=65536,"invalid catalog size");
    for(size_t i=1;i<=count;++i){
        auto bytes=journal.read_verified({1,i});
        auto row=Json::parse(reinterpret_cast<const char*>(bytes.data()),reinterpret_cast<const char*>(bytes.data())+bytes.size());
        result.push_back({row.at(0),row.at(1),row.at(2)});
    }
    check(!journal.unknown_tail()&&journal.durable_sequence()==count&&
        !journal.inspect({1,count+1})&&journal.close(),"unregistered journal tail");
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
void Store::stream(Stream& data,const std::function<bool(Rows&)>& next)const{
    using namespace storage;
    using delivery::ticks;
    validate(*this);
    data.started=ticks();
    Journal journal(root/"results",options(*this));
    auto& ep=journal.endpoint();
    auto sink=column_sink(root/"events.parquet");
    std::future<void> writer;
    size_t sent=0,confirmed=0,shipped=0;
    bool end=false;
    const auto deadline=ticks()+delivery::frequency()*110;
    auto& rows=data.rows;
    auto& receipts=data.receipts;
    while(!end||confirmed<rows.size()||shipped<confirmed){
        check(ticks()<deadline,"unconfirmed IOCP/column tail");
        if(!end&&rows.size()-sent<512)end=next(rows);
        check(rows.size()<=65536,"stream capacity exceeded");
        while(sent<rows.size()&&sent-confirmed<512){
            auto bytes=pack(rows[sent]);
            auto before=ticks();
            auto status=ep.try_append({1,sent+1},std::as_bytes(std::span(bytes.data(),bytes.size())));
            if(status==Admission::Backpressure)break;
            check(status==Admission::Accepted,"result rejected");
            receipts.push_back({before,0});++sent;
            data.peak=std::max(data.peak,sent-confirmed);
        }
        Completion c{};
        while(ep.try_poll(c)){
            auto stamp=ticks();
            check(c.outcome==Outcome::Durable&&c.id.hi==1&&c.id.lo&&c.id.lo<=sent,"invalid durable result");
            auto i=c.id.lo-1;
            check(!receipts[i].ack&&hex(c.position.payload_hash)==sha256(pack(rows[i])),"duplicate or corrupt receipt");
            receipts[i].ack=stamp;
            while(confirmed<sent&&receipts[confirmed].ack)++confirmed;
        }
        if(confirmed-shipped>=512||(end&&confirmed==rows.size()&&confirmed>shipped)){
            if(writer.valid())writer.get();
            auto finish=std::min(shipped+512,confirmed);
            Rows chunk(rows.begin()+shipped,rows.begin()+finish);
            auto first=shipped==0;
            writer=std::async(std::launch::async,[&,first,chunk=std::move(chunk)]{
                if(first){
                    ch_sql(*this,"CREATE DATABASE IF NOT EXISTS qmt_cpp_mock");
                    ch_sql(*this,"CREATE TABLE IF NOT EXISTS qmt_cpp_mock.events (run String,part String,idx UInt32,body String) ENGINE=MergeTree ORDER BY (run,part,idx)");
                }
                sink(chunk);
                std::string insert="INSERT INTO qmt_cpp_mock.events FORMAT JSONEachRow\n";
                for(auto& row:chunk)insert+=Json{{"run",run},{"part",row.part},{"idx",row.idx},{"body",row.body}}.dump()+"\n";
                ch_sql(*this,std::move(insert));
                if(first)data.first_chunk=ticks();
            });
            shipped=finish;++data.chunks;
        }
        if(!end&&sent==confirmed&&sent==rows.size())Sleep(1);
        else std::this_thread::yield();
    }
    check(journal.close()&&journal.durable_sequence()==rows.size(),"incomplete stream");
    if(writer.valid())writer.get();
    sink({});
    check(shipped==sent&&sent==confirmed&&sent==rows.size(),"unconfirmed columnar tail");
    data.finished=ticks();
}
Json Store::commit(Stream& data)const{
    validate(*this);
    auto& rows=data.rows;
    std::sort(rows.begin(),rows.end(),[](const Row& x,const Row& y){
        return std::tie(x.part,x.idx)<std::tie(y.part,y.idx);
    });
    auto elapsed=[&](uint64_t stamp){return (stamp-data.started)*1000.0/delivery::frequency();};
    Pg metadata(*this);
    auto sha=digest(rows);
    check(metadata.exec("UPDATE qmt_cpp_mock.runs SET state='DURABLE',event_count=$2,event_sha=$3 WHERE run=$1 AND state='RAW' RETURNING run",
        {run,std::to_string(rows.size()),sha})==run,"unknown result receipt");
    data.pg_confirmed=delivery::ticks();
    check(read_columnar(root/"events.parquet")==rows,"Parquet readback mismatch");
    check(ch_rows(*this)==rows,"CH content differs");
    check(metadata.exec("UPDATE qmt_cpp_mock.runs SET state='QUERYABLE' WHERE run=$1 AND state='DURABLE' AND event_sha=$2 RETURNING run",
        {run,sha})==run,"unknown catalog commit");
    data.queryable=delivery::ticks();
    return {{"stream_ms",elapsed(data.finished)},{"pg_elapsed_ms",elapsed(data.pg_confirmed)},
            {"queryable_elapsed_ms",elapsed(data.queryable)},{"rows",rows.size()},{"digest",sha},
            {"peak_inflight",data.peak},{"chunks",data.chunks},{"group_us",group_us}};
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
Rows Store::recover(const std::string& expected_digest)const{
    validate(*this);
    Pg metadata(*this);
    auto row=metadata.exec("SELECT row_to_json(r)::text FROM qmt_cpp_mock.runs r WHERE run=$1 AND state='QUERYABLE'",{run});
    check(!row.empty(),"incomplete or unknown run");
    auto info=Json::parse(row);
    check(info.at("event_sha")==expected_digest,"catalog digest differs from receipt");
    auto source=restore(*this,"source",info.at("raw_count"));
    check(digest(source)==info.at("raw_sha").get<std::string>(),"source digest changed");
    auto rows=restore(*this,"results",info.at("event_count"));
    check(digest(rows)==info.at("event_sha").get<std::string>()&&read_columnar(root/"events.parquet")==rows&&
        ch_rows(*this)==rows,"readback conflict");
    return rows;
}
}

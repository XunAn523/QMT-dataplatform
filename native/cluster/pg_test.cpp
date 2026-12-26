// Bounded compatibility test. Only the local PostgreSQL transaction layer is real.
// Broker messages, lease identities and versioned payloads are fixture inputs.
#include "handoff.hpp"
#include <libpq-fe.h>
#include <array>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <vector>

using namespace qmt::handoff;
namespace {
using Strings=std::vector<std::string>;
using Rows=std::vector<Strings>;
using std::to_string;
struct Pg {
    std::unique_ptr<PGconn,decltype(&PQfinish)> db{nullptr,PQfinish};
    Pg(const std::string& password,const std::string& lab){
        const char* keys[]={"host","port","dbname","user","password","connect_timeout",
                            "sslmode","gssencmode","options",nullptr};
        const char* values[]={"127.0.0.1","25434","qmt_mock","qmtapp",password.c_str(),"5","disable","disable",
            "-c synchronous_commit=on -c statement_timeout=10000 -c lock_timeout=3000 -c client_min_messages=warning",nullptr};
        db.reset(PQconnectdbParams(keys,values,0));
        check(db&&PQstatus(db.get())==CONNECTION_OK,"isolated PG unavailable");
        check(sql("SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on' "
                  "AND NOT pg_is_in_recovery()")==Rows{{"t"}},"unsafe PG settings");
        sql("SET search_path TO "+lab);
    }
    Rows sql(const std::string& s,const Strings& args={}){
        std::vector<const char*> ptrs;
        for(const auto& a:args)ptrs.push_back(a.c_str());
        std::unique_ptr<PGresult,decltype(&PQclear)> r(PQexecParams(db.get(),s.c_str(),
            int(ptrs.size()),nullptr,ptrs.data(),nullptr,nullptr,0),PQclear);
        if(!r||(PQresultStatus(r.get())!=PGRES_TUPLES_OK&&PQresultStatus(r.get())!=PGRES_COMMAND_OK)){
            const auto code=r?PQresultErrorField(r.get(),PG_DIAG_SQLSTATE):nullptr;
            throw std::runtime_error("PG command failed "+std::string(code?code:"unknown"));
        }
        Rows rows;
        for(int i=0;i<PQntuples(r.get());++i){
            Strings row;
            for(int j=0;j<PQnfields(r.get());++j)row.emplace_back(PQgetvalue(r.get(),i,j));
            rows.push_back(std::move(row));
        }
        return rows;
    }
};
std::string binding(const Term& t){
    return Json::array({t.scope,t.owner,t.profile,t.epoch,t.source,t.route,t.lease}).dump();
}
bool take(Pg& db,const Term& from,const Term& to){
    from.successor(to);
    return !db.sql("UPDATE fence SET authority=$2 WHERE authority=$1 RETURNING authority",
                  {binding(from),binding(to)}).empty();
}
bool owns(Pg& db,const Term& t){
    return db.sql("SELECT authority FROM fence FOR UPDATE")==Rows{{binding(t)}};
}
struct Sample {Event event; PayloadRef ref;};
std::vector<Sample> load(const std::filesystem::path& dir,const Term& t){
    std::vector<Sample> all;
    std::set<std::string> symbols;
    std::array<Number,4> counts{};
    for(int p=0;p<32;++p){
        std::ifstream f(dir/("page-"+to_string(p)+".json"));
        if(!f)break;
        auto page=Json::parse(f);
        for(const auto& row:page.at("rows")){
            const auto& body=row.at("body");
            if(body.at("request").at("op")!="ingest")continue;
            const auto& in=body.at("request").at("input");
            const auto& out=body.at("outputs").at(1);
            const auto& book=out.at("book");
            auto symbol=in.at("symbol").get<std::string>();
            check(out.at("stage")=="public"&&book.at("symbol")==symbol,"public fixture mismatch");
            symbols.insert(symbol);
            auto part=partition(symbol,4);
            auto bytes=book.dump();
            auto id=in.at("event_id").get<std::string>();
            auto index=counts.at(part)++;
            Event e{index+1,index,t.source,t.route,part,symbol,t.profile,"L2",id,bytes,
                in.at("source_sequence").get<Number>(),0};
            e.validate(t,4);
            all.push_back({e,{"mock-object/"+id,"v1",sha256(bytes),bytes.size(),Durability::shared_model}});
        }
    }
    check(all.size()==300&&symbols.size()==100&&*std::min_element(counts.begin(),counts.end())>0,
          "expected 100 symbols and 300 books in four partitions");
    return all;
}
// The fixture store is a model. The receipt binds the exact object version and bytes.
using Objects=std::map<std::pair<std::string,std::string>,std::string>;
Strings record(const Sample& sample){
    const auto& [e,r]=sample;
    return {to_string(e.part),to_string(e.ordinal),e.identity,e.fingerprint(),
            to_string(e.offset+1),r.key,r.version,r.hash,to_string(r.size)};
}
bool append(Pg& db,const Term& t,const std::vector<Sample>& samples,size_t begin,size_t end){
    db.sql("BEGIN");
    if(!owns(db,t)){db.sql("ROLLBACK");return false;}
    try {
        for(auto i=begin;i<end;++i){
            const auto& item=samples.at(i);
            item.event.validate(t,4);
            item.ref.verify(item.event.payload);
            auto row=record(item);
            auto written=db.sql("INSERT INTO ledger VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) "
                "ON CONFLICT DO NOTHING RETURNING *",row);
            if(written.empty()){
                auto prev=db.sql("SELECT * FROM ledger WHERE op=$1",{item.event.identity});
                check(prev==Rows{row},"operation conflict");
            }
        }
        db.sql("COMMIT");return true;
    } catch(...){db.sql("ROLLBACK");throw;}
}
using Positions=std::array<Cursor,4>;
Positions resume(Pg& db,const Term& t,const std::vector<Sample>& samples,const Objects& objects,
                 size_t limit){
    db.sql("BEGIN");
    check(owns(db,t),"consumer lost ownership");
    auto rows=db.sql("SELECT * FROM ledger ORDER BY part,ord");
    check(rows.size()==limit,"ledger cardinality");
    Positions cursors;
    std::map<std::string,Strings> by_id;
    for(const auto& r:rows)check(by_id.emplace(r.at(2),r).second,"duplicate operation");
    for(size_t i=0;i<limit;++i){
        const auto& sample=samples.at(i);
        const auto& [e,ref]=sample;
        check(by_id.at(e.identity)==record(sample),"persisted receipt differs");
        auto data=objects.at({ref.key,ref.version});
        ref.verify(data);
        check(e.payload==data,"restored content mismatch");
        auto& c=cursors.at(e.part);
        check(c.advance(e)&&c.next_offset==e.offset+1,"invalid restored cursor");
        // The side effect is an idempotent PG inbox, not a promise of exactly-once network delivery.
        auto effect=db.sql("INSERT INTO inbox VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING op",
                           {e.identity,sha256(data)});
        if(effect.empty())check(db.sql("SELECT hash FROM inbox WHERE op=$1",{e.identity})==
                                  Rows{{ref.hash}},"consumer conflict");
    }
    check(db.sql("SELECT count(*) FROM inbox")==Rows{{to_string(limit)}},"inbox size");
    db.sql("COMMIT");
    return cursors;
}
void run(Pg& admin,const std::string& password,const std::string& lab,const std::filesystem::path& dir){
    Term initial{lab,"one",sha256("mock-profile-v1"),1,1,1,101};
    auto left=initial,right=initial;
    left.owner="two";left.epoch=2;left.lease=102;
    right.owner="three";right.epoch=2;right.lease=103;
    auto all=load(dir,initial);
    Objects objects;
    for(auto& [e,r]:all)objects.emplace(std::make_pair(r.key,r.version),e.payload);
    admin.sql("CREATE TABLE fence(authority text PRIMARY KEY)");
    admin.sql("INSERT INTO fence VALUES($1)",{binding(initial)});
    admin.sql("CREATE TABLE ledger(part int,ord int,op text UNIQUE,wire text,off_next bigint,"
              "key text,version text,hash text,size bigint,PRIMARY KEY(part,ord))");
    admin.sql("CREATE TABLE inbox(op text PRIMARY KEY,hash text)");
    Positions first;
    {
        Pg writer(password,lab);
        check(append(writer,initial,all,0,150),"first append");
        first=resume(writer,initial,all,objects,150);
        check(append(writer,initial,all,150,200),"commit before lost response");
        // Discard the application result after COMMIT. The next client starts at its last confirmed prefix.
    }
    Pg a(password,lab),b(password,lab);
    std::barrier gate(2);
    auto race=std::async(std::launch::async,[&]{gate.arrive_and_wait();return take(a,initial,left);});
    gate.arrive_and_wait();
    bool win_b=take(b,initial,right);
    bool win_a=race.get();
    check(win_a!=win_b,"duplicate or absent owner");
    const auto& current=win_a?left:right;
    check(!append(admin,initial,all,200,201)&&!append(admin,win_a?right:left,all,200,201),"stale writer accepted");
    check(append(admin,current,all,150,200),"retry rejected");
    auto conflict=all.at(150);
    conflict.event.payload+=" ";
    conflict.ref.hash=sha256(conflict.event.payload);++conflict.ref.size;
    bool rejected=false;
    try {append(admin,current,{conflict},0,1);}
    catch(const Conflict& ex){rejected=std::string(ex.what())=="operation conflict";}
    check(rejected,"same operation with new payload accepted");
    auto restored=resume(admin,current,all,objects,200);
    check(append(admin,current,all,200,300),"takeover append");
    Pg restart(password,lab);
    auto final=resume(restart,current,all,objects,300);
    auto again=resume(admin,current,all,objects,300);
    Json partitions=Json::array();
    for(int i=0;i<4;++i){
        check(first[i].ordinal<=restored[i].ordinal&&restored[i].ordinal<=final[i].ordinal&&
              final[i].last==again[i].last&&final[i].next_offset==again[i].next_offset,"consumer restart");
        partitions.push_back(final[i].next_offset);
    }
    std::cout<<Json{{"scope","loopback_pg_mock_stream"},{"symbols",100},{"books",300},{"winning_owners",1},
      {"replayed_after_response_loss",50},{"next_offsets",partitions},{"unique_inbox",300}}.dump()<<'\n';
}
}
int main(int argc,char** argv)try{
    check(argc==3,"usage: qmt-handoff-pg protected-native.json golden-directory");
    std::ifstream f(argv[1]);
    auto password=Json::parse(f).at("pg").get<std::string>();
    auto lab="as7_mock_"+to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    Pg admin(password,lab);
    admin.sql("CREATE SCHEMA "+lab);
    try {run(admin,password,lab,argv[2]);}
    catch(...){admin.sql("ROLLBACK");admin.sql("DROP SCHEMA "+lab+" CASCADE");throw;}
    admin.sql("DROP SCHEMA "+lab+" CASCADE");
    std::cout<<"PASS PostgreSQL ownership, reconciliation, replay and isolated schema cleanup\n";
    return 0;
}catch(const std::exception& ex){std::cerr<<ex.what()<<'\n';return 1;}

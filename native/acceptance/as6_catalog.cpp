// Read-only post-run audit of the local PG catalog. No credentials in arguments
// apart from a path to the restricted configuration.
#include <fstream>
#include <iostream>
#include <memory>
#include <libpq-fe.h>
#include <nlohmann/json.hpp>

int main(int argc,char** argv)try{
    using J=nlohmann::json;
    if(argc!=3)throw std::runtime_error("usage: qmt-catalog-audit SECRET MATRIX_SUMMARY");
    auto secret=J::parse(std::ifstream(argv[1])).at("pg").get<std::string>();
    auto series=J::parse(std::ifstream(argv[2]));
    if(series.at("status")!="PASS"||series.at("rounds").size()!=12)throw std::runtime_error("matrix not passed");
    const char* keys[]={"host","port","dbname","user","password","connect_timeout","sslmode","gssencmode","options",nullptr};
    const char* values[]={"127.0.0.1","25434","qmt_mock","qmtapp",secret.c_str(),"5","disable","disable",
        "-c default_transaction_read_only=on -c statement_timeout=5000",nullptr};
    std::unique_ptr<PGconn,decltype(&PQfinish)> db(PQconnectdbParams(keys,values,0),PQfinish);
    if(!db||PQstatus(db.get())!=CONNECTION_OK)throw std::runtime_error("PG unavailable");
    auto query=[&](const char* sql,const std::string& id){
        const char* args[]={id.c_str()};
        std::unique_ptr<PGresult,decltype(&PQclear)> result(
            PQexecParams(db.get(),sql,id.empty()?0:1,nullptr,args,nullptr,nullptr,0),PQclear);
        if(!result||PQresultStatus(result.get())!=PGRES_TUPLES_OK||PQntuples(result.get())!=1)
            throw std::runtime_error("catalog row or statistic unavailable");
        return J::parse(PQgetvalue(result.get(),0,0));
    };
    auto stats=query("SELECT json_build_object('catalog_bytes', pg_total_relation_size('qmt_cpp_mock.runs'),"
        "'lsn',pg_current_wal_lsn(),'sync',current_setting('synchronous_commit'),'fsync',current_setting('fsync'))::text","");
    if(stats.at("sync")!="on"||stats.at("fsync")!="on")throw std::runtime_error("durability settings");
    for(auto& row:series.at("rounds")){
        auto id=row.at("run").get<std::string>();
        auto result=query("SELECT row_to_json(r)::text FROM qmt_cpp_mock.runs r WHERE run=$1",id);
        if(result.at("state")!="RETIRED"||result.at("event_count")!=14052||result.at("raw_count")!=4950||
           result.at("event_sha")!=series.at("output_sha256")||result.at("raw_sha").get<std::string>().size()!=64)
            throw std::runtime_error("catalog differs");
        if(stats.contains("source_digest")&&stats.at("source_digest")!=result.at("raw_sha"))
            throw std::runtime_error("different source sequences");
        stats["source_digest"]=result.at("raw_sha");
    }
    stats["verified_runs"]=12;
    std::cout<<stats.dump()<<"\n";
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}

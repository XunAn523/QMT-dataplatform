#include "platform/records.hpp"
using namespace qmt::platform;
int main(int argc,char** argv)try{
    if(argc<6)throw std::invalid_argument("qmt-mock-check replay.jsonl profile.json golden-dir shards inproc|shm|external [channel]");
    const auto tape=load_tape(argv[1],read_json(argv[2]));
    const std::string mode=argv[5];
    require(mode=="inproc"||mode=="shm"||mode=="external","unknown backend");
    auto [one,output]=run_lanes(tape,std::stoul(argv[4]),mode!="inproc",argc>6?argv[6]:"cpp."+std::to_string(GetCurrentProcessId()),0,mode=="external");
    auto a=assemble(tape,output,one,mode=="external");
    compare(a,argv[3]);
    require(a.records.size()==302&&a.books.size()==600&&a.quotes.size()==100&&a.bars.size()==300,"incomplete replay");
    std::set<std::pair<std::string,Time>> bars;
    for(auto& b:a.bars){
        auto label=b.at("label_ns").get<Time>();
        auto ix=qmt::l1::local_minute(label)-570;
        require(ix>=0&&ix<=2&&bars.emplace(b.at("symbol").get<std::string>(),label).second,"minute key");
        require(b.at("quality")=="COMPLETE"&&qmt::l1::wire::decimal(b.at("volume"))==qmt::l1::Decimal(ix==0?"100":ix==1?"1.35":"0.65")&&
                qmt::l1::wire::decimal(b.at("close"))==qmt::l1::Decimal(ix==2?"11":"10"),"minute quality, volume or close");
    }
    for(auto& row:a.quotes)require(row.at("last_price")==12,"quote");
    std::cout<<a.report.dump()<<std::endl;
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}

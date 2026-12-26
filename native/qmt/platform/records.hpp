#pragma once
#include <iostream>
#include "platform/pipeline.hpp"
namespace qmt::platform {
struct Archive {
    J records=J::array(), books=J::array(), bars=J::array(), quotes=J::object();
    J report=J::object();
};
struct Projection {
    const Tape& tape;
    size_t seq{},books{},n{},published{};
    template<class Emit> void add(const J& request,const J& outputs,Emit emit){
        ++seq;
        J body={{"request",request},{"outputs",outputs}};
        const auto id=sha256(tape.digest+"|"+std::to_string(seq)+"|"+body.dump());
        emit(true,seq,J{{"seq",seq},{"record_id",id},{"body",std::move(body)}});
        size_t ordinal=0;
        for(auto x:outputs){
            x["record_id"]=id;x["output_ordinal"]=ordinal++;
            emit(false,++books,std::move(x));
        }
    }
    template<class Emit> void ingest(const Work& w,Emit emit){
        const auto& in=*w.input;
        J row=J::array();
        for(auto& x:w.internal){row.push_back({{"stage","internal"},{"book",l2::wire::snapshot(x)}});++n;}
        for(auto& x:w.result.outputs){row.push_back({{"stage","public"},{"book",l2::wire::public_book(x,true)}});++published;}
        add({{"op","ingest"},{"input",{{"symbol",in.symbol},{"feed_kind",l2::feed_name(in.feed)},
            {"event_id",in.event_id},{"source_sequence",in.sequence},{"payload_hash",in.payload_hash},
            {"original",J::parse(tape.raw.at(in.sequence.convert_to<size_t>()-1)).at("fact")}}}},row,emit);
    }
};
inline void project_l1(Archive& a,const Tape& tape,const L1Result& one){
    size_t seen=0;
    for(const auto& batch:one.pending){
        require(batch.through>seen&&batch.through<=one.processed,"invalid L1 pending prefix");
        seen=batch.through;
        for(const auto& bar:batch.bars){
            auto projected=l1::wire::bar(bar);
            projected["source_session_id"]=tape.session;
            a.bars.push_back(std::move(projected));
        }
    }
    for(const auto& [symbol,f]:one.latest)
        a.quotes[symbol]={{"symbol",symbol},{"feed_kind","l1_tick"},{"last_price",std::stod(f.price.str())},
            {"exact_decimal",f.price.str()},{"source_time_ns",f.time},{"source_generation",f.generation}};
}
inline Archive assemble(const Tape& tape,const Output& out,const L1Result& one,bool external=false,bool summary=false){
    Archive a;
    project_l1(a,tape,one);
    // In paced evidence runs the immutable rows already exist in the
    // journal stream. Preserve counts and the terminal fence without a
    // second DOM for tens of thousands of book levels.
    Projection projected{tape};
    auto save=[&](bool fit,size_t,J&& record){(fit?a.records:a.books).push_back(std::move(record));};
    if(summary){
        for(size_t i=0;i<out.count;++i){
            projected.n+=out.items[i].internal.size();
            projected.published+=out.items[i].result.outputs.size();
        }
    }else{
        projected.add(tape.configuration,J::array(),save);
        for(size_t i=0;i<out.count;++i)projected.ingest(out.items[i],save);
        projected.add({{"op","end"}},J::array(),save);
    }
    auto n=projected.n,published=projected.published;
    require(external||out.books==published,"consumer count mismatch");
    a.report={{"mode","native_mock"},{"tape_sha256",tape.digest},{"barriers",tape.barriers},
        {"l1_processed",one.processed},{"symbols",a.quotes.size()},{"bars",a.bars.size()},
        {"l2_processed",out.count},{"internal",n},{"public",published},{"records",out.count+2},
        {"workers",out.per_worker},{"latency_us",latency(out)},{"external",external}};
    return a;
}
inline void compare(const Archive& a,const fs::path& dir) {
    // Compare arithmetic as Decimal values. Ignore legacy ingest metadata
    // (physical write time, ClickHouse-specific keys and storage hashes).
    std::ifstream bars(dir/"bars.ndjson");
    require(bool(bars),"missing frozen minute rows");
    std::string line;size_t index=0;
    while(std::getline(bars,line)){
        auto old=J::parse(line);
        const auto& row=a.bars.at(index++);
        for(auto field:{"symbol","trading_date","source_session_id","quality","unit_contract","source","quality_scope"})
            require(old.at(field)==row.at(field),std::string("L1 mismatch: ")+field);
        for(auto field:{"label_ns","generation","revision"})
            require(old.at(field).get<std::string>()==row.at(field).dump(),std::string("L1 identity: ")+field);
        for(auto field:{"open","high","low","close","amount","volume"})
            require(l1::Decimal(old.at(field).dump())==l1::wire::decimal(row.at(field)),std::string("L1 value: ")+field);
    }
    require(bars.eof()&&index==a.bars.size()&&index==300,"incomplete L1 comparison");
    size_t next=0;
    for(unsigned page=0;next<a.records.size();++page){
        auto data=read_json(dir/("page-"+std::to_string(page)+".json"));
        require(!data.at("rows").empty(),"empty golden page");
        for(const auto& v:data.at("rows")){
            const auto& actual=a.records.at(next);
            require(v.at("seq")==actual.at("seq"),"record sequence");
            const auto& body=v.at("body");
            const auto& expected=body.at("outputs");
            const auto& observed=actual.at("body").at("outputs");
            if(expected!=observed)throw std::runtime_error("Book "+std::to_string(next+1)+" differs: "+J::diff(expected,observed).dump().substr(0,500));
            if(body.at("request").at("op")=="ingest"){
                const auto& req=actual.at("body").at("request").at("input");
                require(req.at("event_id")==body.at("request").at("input").at("event_id"),"source event identity");
            }
            ++next;
        }
        require((next==a.records.size())==data.at("after").is_null(),"history boundary");
    }
}
} // namespace

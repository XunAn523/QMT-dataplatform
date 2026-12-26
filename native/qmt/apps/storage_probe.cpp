// Verification/admin protocol. The business hot path uses Endpoint directly.
#include "storage/journal.hpp"
#include "build_identity.hpp"
#include <nlohmann/json.hpp>
#include <iostream>
using namespace qmt::storage;
using json=nlohmann::json;
static json completion(const Completion& c){
    return {{"id",c.id.lo},{"epoch",c.epoch},{"stream",c.stream},{"sequence",c.position.sequence},
            {"segment",c.position.segment},{"offset",c.position.offset},{"size",c.position.size},
            {"sha256",hex(c.position.payload_hash)},{"outcome",int(c.outcome)},{"error",int(c.error)}};
}
int main(int argc,char** argv){
    if(argc==2&&std::string_view(argv[1])=="--version"){
        std::cout<<json{{"schema","qmt.storage.v1"},{"source_hash",QMT_SOURCE_HASH},{"backend",storage_backend}}.dump()<<'\n';return 0;
    }
    std::unique_ptr<Journal> journal;std::string line;
    for(;;){
        line.clear();char next{};
        while(std::cin.get(next)&&next!='\n'){
            if(line.size()==1024*1024){std::cout<<json{{"result",nullptr},{"error","probe frame limit"}}.dump()<<std::endl;return 2;}
            line.push_back(next);
        }
        if(line.empty()&&!std::cin)break;
        json response;
        try{
            if(line.size()>1024*1024)throw std::invalid_argument("probe frame limit");
            auto v=json::parse(line);auto op=v.at("op").get<std::string>();
            if(op=="open"){
                if(journal)throw std::invalid_argument("already open");Options o;
                o.max_payload=v.value("max_payload",4096U);o.segment_bytes=v.value("segment_bytes",8192U);
                o.pool_bytes=2*1024*1024;o.queue_bytes=1024*1024;o.queue_items=16;o.control_reserve=4;
                o.max_log_bytes=v.value("max_log_bytes",65536U);o.max_records=v.value("max_records",65536U);
                o.epoch=v.value("epoch",1ULL);o.stream=v.value("stream",1ULL);o.recovery_only=v.value("recovery_only",false);
                o.write_chunk=v.value("write_chunk",ULONG_MAX);
                o.cancel_writes=v.value("cancel_writes",false);
                auto fault=v.value("fault",std::string{}),action=v.value("action",std::string("throw"));
                o.fault=[fault,action](const char* point){if(fault==point){if(action=="crash")std::_Exit(86);throw std::runtime_error("injected storage fault");}};
                auto name=v.at("root").get<std::string>();
                journal=std::make_unique<Journal>(std::filesystem::path(std::u8string(
                    reinterpret_cast<const char8_t*>(name.data()),name.size())),o);
                response={{"durable",journal->durable_sequence()},{"unknown_tail",journal->unknown_tail()}};
            }else{
                if(!journal)throw std::invalid_argument("not open");
                if(op=="append"){
                    auto payload=v.at("payload").get<std::string>();
                    auto result=journal->endpoint().try_append({0,v.at("id").get<std::uint64_t>()},
                        {reinterpret_cast<const std::byte*>(payload.data()),payload.size()},v.value("control",false));
                    response={{"admission",int(result)}};
                }else if(op=="poll"||op=="drain"){
                    bool ok=true;if(op=="drain")ok=journal->close();Completion c;auto rows=json::array();
                    while(journal->endpoint().try_poll(c))rows.push_back(completion(c));
                    response={{"ok",ok},{"completions",rows},{"durable",journal->durable_sequence()},{"failed",journal->failed()}};
                }else if(op=="inspect"){
                    auto id=RequestId{0,v.at("id").get<std::uint64_t>()};auto p=journal->inspect(id);
                    response={{"found",bool(p)}};
                    if(p){auto data=journal->read_verified(id);response["payload"]=std::string(reinterpret_cast<const char*>(data.data()),data.size());response["sequence"]=p->sequence;}
                }else throw std::invalid_argument("unknown operation");
            }
            std::cout<<json{{"result",response},{"error",nullptr}}.dump()<<std::endl;
        }catch(const std::exception& e){std::cout<<json{{"result",nullptr},{"error",e.what()}}.dump()<<std::endl;}
    }
    if(journal&&!journal->close())return 1;
}

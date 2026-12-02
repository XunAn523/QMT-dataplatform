#include "adapters/qmt/l2_json.hpp"
#include "build_identity.hpp"
#include <iostream>

using namespace qmt::l2;
namespace wire=qmt::l2::wire;
using wire::json;
// Bound the allocation before accepting the next byte, including a frame with
// no newline. This runner has no sockets, SDK callback or publishing capability.
static bool read_frame(std::istream& stream,std::string& line) {
    line.clear();char c;
    while(stream.get(c)) {
        if(c=='\n') return true;
        if(line.size()==16*1024*1024) throw std::invalid_argument("offline frame limit exceeded");
        line+=c;
    }
    if(stream.bad()) throw std::runtime_error("input failed");
    return !line.empty();
}
int main(int argc,char** argv) {
    if(argc==2&&std::string(argv[1])=="--version") {
        std::cout<<json{{"schema","qmt.l2.build.v1"},{"source_hash",QMT_SOURCE_HASH},{"compiler",QMT_COMPILER},{"baseline","9c3c6548c51f20b4a4bb97e730b0687c313955b2"},{"mode","offline_only"}}.dump()<<'\n';return 0;
    }
    const bool service_trace=argc==2&&std::string(argv[1])=="--fit-service-trace";
    const bool archive_trace=service_trace||(argc==2&&std::string(argv[1])=="--fit-archive-trace");
    if(argc!=1&&!archive_trace) { std::cerr<<"unknown argument\n";return 2; }
    std::unique_ptr<Engine> engine;std::unique_ptr<Lane> lane;json configuration;std::string line;
    try {
        auto step=[&](const json& request) {
            auto op=request.at("op").get<std::string>();json value=nullptr,public_value=nullptr,error=nullptr;
            std::vector<Snapshot> fitted;
            try {
                if(op=="configure"||op=="restart") {
                    if(op=="configure") configuration=request;
                    engine.reset();lane.reset();
                    if(configuration.at("schema")!="qmt.l2-replay.v1"||!configuration.at("allow_live").is_boolean()||configuration.at("allow_live")!=false)throw std::invalid_argument("explicit offline configuration required");
                    auto p=wire::policy(configuration.at("policy"));auto bounds=wire::limits(configuration.at("limits"));
                    if(configuration.at("mode")=="lane") { lane=std::make_unique<Lane>(p,bounds,wire::time(configuration.at("day_start_ns")),configuration.at("book_epoch"),configuration.value("quality_scope","")=="GENERATION_ONLY_V1",configuration.value("accept_all",false));engine.reset(); }
                    else if(configuration.at("mode")=="fitter") { engine=std::make_unique<Engine>(p,bounds);lane.reset(); }
                    else throw std::invalid_argument("unknown replay mode");
                    value=true;
                } else {
                    auto* core=lane?&lane->engine():engine.get();if(!core)throw std::invalid_argument("configure first");
                    if(op=="apply") {
                        auto in=wire::input(request.at("input"));auto output=core->apply(in);
                        if(output) { value=wire::snapshot(*output);if(archive_trace) fitted.push_back(*output);public_value=wire::public_book(project(*output,core->policy().quantity_compatible,configuration.value("quality_scope","")=="GENERATION_ONLY_V1")); }
                    } else if(op=="ingest") { if(!lane)throw std::invalid_argument("lane required");value=wire::result(lane->ingest(wire::input(request.at("input")),wire::time(request.at("now")),request.value("mapping","ok"),archive_trace?&fitted:nullptr)); }
                    else if(op=="cluster_plan" && service_trace && lane) {
                        const auto kind=request.at("kind").get<std::string>();
                        LaneResult planned;
                        AdmissionPlan plan;
                        if(kind=="ingest") planned=lane->ingest(wire::input(request.at("input")),wire::time(request.at("now")),request.value("mapping","ok"),nullptr,&plan);
                        else if(kind=="gap") {
                            planned.outcome="gap";
                            plan.gaps.push_back({wire::optional<std::string>(request,"symbol"),request.at("reason"),wire::time(request.at("now")),!lane->unavailable()});
                        } else if(kind=="clear") lane->clear();
                        else throw std::invalid_argument("unknown planning operation");
                        auto gaps=json::array();
                        for(const auto& gap:plan.gaps) gaps.push_back({{"symbol",wire::optional(gap.symbol)},{"reason",gap.reason},{"now",gap.now},{"publish",gap.publish}});
                        value={{"decision",kind=="clear"?json(nullptr):wire::result(planned)},{"gaps",gaps},{"fit",plan.fit},{"excluded",plan.excluded}};
                    } else if(op=="cluster_execute" && service_trace && lane) {
                        const auto kind=request.at("kind").get<std::string>();
                        if(kind=="fit") {
                            auto input=wire::input(request.at("input"));LaneResult applied;
                            if(!core->policy().scope.contains(input.symbol)||input.feed==Feed::L1) throw std::invalid_argument("invalid routed input");
                            lane->finish_fit(input,applied,&fitted);value=wire::result(applied);
                        } else if(kind=="excluded") core->observe_excluded(wire::input(request.at("input")));
                        else if(kind=="gap") value=wire::result(lane->gap(wire::optional<std::string>(request,"symbol"),request.at("reason"),wire::time(request.at("now")),request.at("publish").get<bool>()));
                        else if(kind=="clear") lane->clear();
                        else throw std::invalid_argument("unknown routed operation");
                    }
                    else if(op=="invalidate")core->invalidate(request.at("symbols").get<std::vector<std::string>>(),request.at("reason"));
                    else if(op=="excluded")core->observe_excluded(wire::input(request.at("input")));
                    else if(op=="seed")value=core->seed_sequence(request.at("symbol"),request.at("session"),request.at("generation").get<Sequence>(),request.at("sequence").get<Sequence>());
                    else if(op=="gap") { if(lane) value=wire::result(lane->gap(wire::optional<std::string>(request,"symbol"),request.at("reason"),wire::time(request.at("now"))));
                        else { value=json::array();for(auto& s:core->gap(wire::input(request.at("input")),request.at("end").get<Sequence>(),request.at("reason"),request.value("all_symbols",false))) { value.push_back(wire::snapshot(s));if(archive_trace) fitted.push_back(std::move(s)); } } }
                    else if(op=="clear") { if(lane)lane->clear();else core->reset(); }
                    else if(op=="recover")value=nullptr; // Historical Book DTOs never activate live state.
                    else if(op=="current") { value=json::array();for(const auto& [key,s]:core->states()){(void)key;value.push_back(wire::snapshot(core->snapshot(s)));} }
                    else throw std::invalid_argument("unknown replay operation");
                }
            } catch(const std::exception& e) { if(op=="configure"||op=="restart") throw;error=e.what(); }
            json state;
            if(service_trace) {
                // Service archive evidence summarizes the step, rather than serializing
                // every outstanding order in every symbol on every ingress.
                state=lane?json{{"scope","lane_progress.v1"},{"source_progress",lane->source_progress()},
                                {"closed",lane->unavailable()},{"cleaned",lane->cleaned()},
                                {"live_books",lane->books().size()}}:json::object();
            } else state=lane?wire::state(*lane):engine?wire::state(*engine):json::object();
            json response={{"result",value},{"public",public_value},{"error",error},{"state",std::move(state)}};
            if(archive_trace) {
                response["fitted"]=json::array();
                for(const auto& snapshot:fitted) response["fitted"].push_back(wire::snapshot(snapshot));
            }
            return response;
        };
        while(read_frame(std::cin,line)) {
            const auto request=json::parse(line,[](int depth,json::parse_event_t,json&){
                if(depth>64)throw std::invalid_argument("offline JSON depth exceeded");return true;
            });
            std::string output;
            if(service_trace && request.is_object() && request.value("op","")=="batch") {
                const auto& items=request.at("requests");
                if(!lane||!items.is_array()||items.empty()||items.size()>16||line.size()>4*1024*1024)
                    throw std::invalid_argument("invalid service batch");
                const auto& first=items[0].at("input");
                for(const auto& item:items) {
                    if(item.at("op")!="ingest"||
                       item.at("input").at("source_session_id")!=first.at("source_session_id")||
                       item.at("input").at("source_generation")!=first.at("source_generation"))
                        throw std::invalid_argument("service batch crosses a control or source epoch");
                }
                output="{\"batch\":[";
                for(const auto& item:items) {
                    auto body=step(item).dump(-1,' ',true);
                    if(output.size()+body.size()+4>=16*1024*1024)
                        throw std::runtime_error("service batch response exceeds its bound");
                    if(output.back()!='[') output+=',';
                    output+=body;
                }
                output+="]}";
            } else {
                output=step(request).dump(-1,' ',true);
            }
            std::cout<<output<<'\n';
            if(service_trace) std::cout.flush();
            if(!std::cout)throw std::runtime_error("output failed");
        }
        return 0;
    } catch(const std::exception& e) { std::cerr<<e.what()<<'\n';return 2; }
}

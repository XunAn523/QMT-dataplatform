#pragma once
#include "adapters/qmt/l2_json.hpp"
#include "delivery/clock.hpp"
#include <memory>

namespace qmt::runtime {
namespace wire=qmt::l2::wire;
struct L2Step {
    std::optional<qmt::l2::LaneResult> result;
    std::vector<qmt::l2::Snapshot> fitted;
    std::optional<std::string> error;
    bool configured{},closed{},cleaned{};
    std::optional<qmt::l2::Time> progress;
    std::size_t live_books{};
    std::uint64_t ordinal{},ready{},first_delivery{},last_delivery{};
    wire::json response()const {
        wire::json out={{"result",configured?wire::json(true):result?wire::result(*result):wire::json(nullptr)},
          {"public",nullptr},{"error",wire::optional(error)},
          {"state",{{"scope","lane_progress.v1"},{"source_progress",wire::optional(progress)},
                    {"closed",closed},{"cleaned",cleaned},{"live_books",live_books}}},
          {"fitted",wire::json::array()},
          {"delivery",{{"input_ordinal",ordinal},{"first",first_delivery},{"last",last_delivery}}}};
        for(const auto& s:fitted)out["fitted"].push_back(wire::snapshot(s));
        return out;
    }
};
class L2Service {
    struct Observer: qmt::l2::PublicOutputObserver {
        std::uint64_t now()noexcept override{return delivery::ticks();}
        void candidate(const qmt::l2::PublicBook&)noexcept override{}
    } observer_;
    std::unique_ptr<qmt::l2::Lane> lane_;
    wire::json configuration_;
    std::uint64_t ordinal_{};
public:
    const qmt::l2::Lane* lane()const{return lane_.get();}
    L2Step step(const wire::json& request) {
        if(ordinal_==UINT64_MAX)throw std::overflow_error("input ordinal exhausted");
        L2Step out;out.ordinal=++ordinal_;auto op=request.at("op").get<std::string>();
        try {
            if(op=="configure"||op=="restart") {
                if(op=="configure")configuration_=request;
                lane_.reset();
                const auto& c=configuration_;
                if(c.at("schema")!="qmt.l2-replay.v1"||!c.at("allow_live").is_boolean()||c.at("allow_live")!=false||c.at("mode")!="lane")
                    throw std::invalid_argument("standalone lane configuration required");
                auto policy=wire::policy(c.at("policy"));auto bounds=wire::limits(c.at("limits"));
                if(policy.symbols.size()>10000)throw std::invalid_argument("local symbol resource budget");
                lane_=std::make_unique<qmt::l2::Lane>(policy,bounds,wire::time(c.at("day_start_ns")),c.at("book_epoch"),
                    c.value("quality_scope","")=="GENERATION_ONLY_V1",c.value("accept_all",false));
                lane_->set_observer(&observer_);out.configured=true;
            }else{
                if(!lane_)throw std::invalid_argument("configure first");
                if(op=="ingest")out.result=lane_->ingest(wire::input(request.at("input")),wire::time(request.at("now")),request.value("mapping","ok"),&out.fitted);
                else if(op=="gap")out.result=lane_->gap(wire::optional<std::string>(request,"symbol"),request.at("reason"),wire::time(request.at("now")));
                else if(op=="clear")lane_->clear();
                else if(op!="recover"&&op!="end")throw std::invalid_argument("unsupported standalone lane operation");
            }
        }catch(const std::exception& e){if(op=="configure"||op=="restart")throw;out.error=e.what();out.result.reset();}
        out.ready=delivery::ticks();
        if(lane_){out.progress=lane_->source_progress();out.closed=lane_->unavailable();out.cleaned=lane_->cleaned();out.live_books=lane_->books().size();}
        // Observer candidates never escape a failed domain call.
        return out;
    }
};
}

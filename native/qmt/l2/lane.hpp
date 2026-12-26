#pragma once
#include "l2/engine.hpp"
#include <iterator>

namespace qmt::l2 {
struct PublicBook {
    Snapshot book;
    bool generation_only{};
    std::string quality, epoch;
    std::set<std::string> reasons, diagnostics;
    bool share_units{};
    std::string policy_hash;
    // Transport-only observation; excluded from all business/wire projections.
    std::uint64_t formed_ticks{};
};
struct PublicOutputObserver {
    bool detailed{};
    std::uint64_t applied{},cached{};
    virtual ~PublicOutputObserver()=default;
    virtual std::uint64_t now() noexcept=0;
    virtual void candidate(const PublicBook&) noexcept=0;
};
inline PublicBook project(const Snapshot& source,bool units_verified,bool generation_only) {
    if(source.generation<=0||source.book_sequence<=0||source.trigger_time<=0||source.trigger_received<=0||source.symbol.empty()||source.session.empty())
        throw std::invalid_argument("invalid public Book identity/time");
    PublicBook out;out.book=source;out.generation_only=generation_only;out.reasons=source.reasons;
    if(!units_verified) out.reasons.insert("UNIT_UNVERIFIED");
    if(!source.applied_time) out.reasons.insert("BOOK_SOURCE_TIME_UNVERIFIED");
    if(!source.applied_received) out.reasons.insert("BOOK_RECEIPT_TIME_UNVERIFIED");
    out.quality=source.quality=="COMPLETE"&&out.reasons.empty()?"COMPLETE":"PARTIAL";
    for(auto* rows:{&out.book.bids,&out.book.asks}) {
        if(rows->size()>10) throw std::invalid_argument("invalid public depth");
        auto end=rows->end();bool padding=false;const Number* previous=nullptr;
        for(auto i=rows->begin();i!=rows->end();++i) {
            if(i->price==Number(0)&&i->quantity==Number(0)) { if(!padding) end=i;padding=true;continue; }
            if(padding||i->price.boolean()||i->quantity.boolean()||!i->price.finite()||!i->quantity.finite()||i->price<=Number(0)||i->quantity<=Number(0))
                throw std::invalid_argument("invalid public level");
            if(generation_only && previous && (rows==&out.book.bids?*previous<=i->price:*previous>=i->price)) throw std::invalid_argument("public price order");
            previous=&i->price;
        }
        rows->erase(end,rows->end());
    }
    if(generation_only) { out.diagnostics.swap(out.reasons);out.quality="COMPLETE"; }
    return out;
}
inline void diagnose(PublicBook& book,const std::string& reason) {
    if(book.generation_only) book.diagnostics.insert(reason);
    else { book.reasons.insert(reason);book.quality="PARTIAL"; }
}
struct Incident { std::string reason,symbol;Time processing{}; };
struct LaneResult {
    std::string outcome;
    std::optional<std::string> admission;
    std::vector<PublicBook> outputs;
    std::vector<Incident> incidents;
};
struct PlannedGap { std::optional<std::string> symbol; std::string reason; Time now; bool publish; };
struct AdmissionPlan { std::vector<PlannedGap> gaps; bool fit{}, excluded{}; };
class Lane {
    Engine engine_;
    Time day_start_,max_source_{};
    std::string epoch_label_;
    bool generation_only_,accept_all_,cleaned_{};
    std::optional<std::pair<std::string,Sequence>> epoch_;
    std::map<std::pair<std::string,Feed>,std::pair<Sequence,std::string>> seen_;
    std::map<std::string,PublicBook> books_;
    std::map<std::string,std::int64_t> stats_;
    PublicOutputObserver* observer_{};
    void observe(PublicBook& output) noexcept {
        if(observer_){output.formed_ticks=observer_->now();observer_->candidate(output);}
    }
public:
    void set_observer(PublicOutputObserver* observer) noexcept {observer_=observer;}
    Lane(Policy policy,Limits limits,Time day_start,std::string epoch,bool generation_only=true,bool accept_all=false)
        :engine_(std::move(policy),limits),day_start_(day_start),epoch_label_(std::move(epoch)),generation_only_(generation_only),accept_all_(accept_all) {
        if(day_start<0||day_start>INT64_MAX-86400LL*1000000000)throw std::invalid_argument("trading day outside int64 envelope");
    }
    bool unavailable() const { return cleaned_||max_source_>=day_start_+54003LL*1000000000; }
    Time source_progress() const { return max_source_; }
    bool cleaned() const { return cleaned_; }
    const auto& epoch() const { return epoch_; }
    const auto& seen() const { return seen_; }
    const auto& books() const { return books_; }
    const auto& stats() const { return stats_; }
    Engine& engine() { return engine_; }
    const Engine& engine() const { return engine_; }
    void clear() { books_.clear();seen_.clear();engine_.reset();cleaned_=true; }
    LaneResult gap(const std::optional<std::string>& symbol,const std::string& reason,Time now, std::optional<bool> publish={}) {
        LaneResult result;result.outcome="gap";
        const auto targets=symbol?std::vector<std::string>{*symbol}:engine_.policy().symbols;
        for(const auto& target:targets) {
            if(auto previous=books_.find(target);previous!=books_.end()) { diagnose(previous->second,reason);if(publish.value_or(!unavailable())) {observe(previous->second);result.outputs.push_back(previous->second);} }
            result.incidents.push_back({reason,target,now});
        }
        engine_.invalidate(targets,reason);return result;
    }
    LaneResult ingest(const Input& in,Time now,const std::string& mapping="ok",std::vector<Snapshot>* fitted=nullptr, AdmissionPlan* plan=nullptr) {
        LaneResult result;++stats_["input"];
        if(!engine_.policy().scope.contains(in.symbol)||in.feed==Feed::L1) throw std::invalid_argument("not a configured L2 input");
        auto merge=[&](LaneResult extra) {
            result.outputs.insert(result.outputs.end(),std::make_move_iterator(extra.outputs.begin()),std::make_move_iterator(extra.outputs.end()));
            result.incidents.insert(result.incidents.end(),std::make_move_iterator(extra.incidents.begin()),std::make_move_iterator(extra.incidents.end()));
        };
        auto on_gap=[&](const std::optional<std::string>& symbol,const std::string& reason) {
            if(plan) plan->gaps.push_back({symbol,reason,now,!unavailable()});
            else merge(gap(symbol,reason,now));
        };
        const auto epoch=std::pair{in.session,in.generation};
        if(epoch_!=epoch) {
            if(epoch_&&in.generation<=epoch_->second) throw std::invalid_argument("L2 epoch regression");
            on_gap({},"SOURCE_RESTART");seen_.clear();epoch_=epoch;
        }
        const auto key=std::pair{in.symbol,in.feed};const auto identity=std::pair{in.feed_sequence,in.payload_hash};
        auto previous=seen_.find(key);
        if(previous!=seen_.end()&&identity.first<=previous->second.first) {
            if(identity==previous->second) { ++stats_["duplicate"];result.outcome="duplicate";return result; }
            on_gap(in.symbol,"L2_IDENTITY_CONFLICT_OR_REORDER");result.outcome="identity_rejected";return result;
        }
        if(previous!=seen_.end()&&identity.first!=previous->second.first+1) on_gap(in.symbol,"L2_FEED_SEQUENCE_GAP");
        seen_[key]=identity;
        if(mapping=="failed") { ++stats_["normalization_rejected"];on_gap(in.symbol,"callback_decode_failure");result.outcome="normalization_rejected";return result; }
        if(!in.event&&!in.legacy_update_time) { result.outcome="mapping_missing";result.incidents.push_back({"NO_L2_MAPPING",in.symbol,now});return result; }
        const auto time=in.event?in.event->time:*in.legacy_update_time;
        const bool same_day=time>=day_start_ && time-day_start_<86400LL*1000000000;
        if(time>0&&same_day) max_source_=std::max(max_source_,time);
        std::string decision;
        if(accept_all_) decision="LEGACY_ACCEPTED";
        else if(time<=0) decision="INVALID_TIMESTAMP";
        else if(!same_day) decision="WRONG_TRADING_DAY";
        else {
            const auto local=time-day_start_;
            decision=local>=34200LL*1000000000&&local<=41400LL*1000000000?"AM_ACCEPTED":
                local>=46800LL*1000000000&&local<53820LL*1000000000?"PM_ACCEPTED":"PLANNED_NONTRADING";
        }
        if(unavailable()) decision="SESSION_CLOSED";
        result.admission=decision;
        if(decision!="AM_ACCEPTED"&&decision!="PM_ACCEPTED"&&decision!="LEGACY_ACCEPTED") {
            bool planned=decision=="PLANNED_NONTRADING"||decision=="SESSION_CLOSED";
            result.outcome=planned?"planned_excluded":"valid_rejected";
            if(!unavailable()&&!planned) { ++stats_["valid_input_rejected"];on_gap(in.symbol,"L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED"); }
            if(plan) plan->excluded=true;else engine_.observe_excluded(in);++stats_["excluded"];return result;
        }
        if(plan) { plan->fit=true;return result; }
        finish_fit(in,result,fitted);
        return result;
    }
    void finish_fit(const Input& in,LaneResult& result,std::vector<Snapshot>* fitted) {
        auto value=engine_.apply(in);
        if(observer_&&observer_->detailed)observer_->applied=observer_->now();
        if(!value) { result.outcome="valid_no_output";return; }
        // Internal output is unconditional, including the case where a new
        // epoch has no live baseline. No more insertions into fitted while
        // using this reference. The public copy independently trims padding.
        const Snapshot& snapshot=fitted?fitted->emplace_back(std::move(*value)):*value;
        if(!engine_.live_baseline(in)) {
            auto known=books_.find(in.symbol);
            if(known==books_.end()||known->second.book.session!=in.session||known->second.book.generation!=in.generation) {
                result.outcome="valid_no_output";return;
            }
        }
        ++stats_["fitted"];
        auto public_book=project(snapshot,engine_.policy().quantity_compatible,generation_only_);public_book.epoch=epoch_label_;
        public_book.share_units=engine_.policy().v2;public_book.policy_hash=engine_.policy().sha256;
        observe(public_book);
        // gap() may mutate this cache long after the output was published.
        books_.insert_or_assign(in.symbol,public_book);
        if(observer_&&observer_->detailed)observer_->cached=observer_->now();
        result.outputs.push_back(std::move(public_book));++stats_["emitted"];result.outcome="fitted";
    }
};
} // namespace qmt::l2

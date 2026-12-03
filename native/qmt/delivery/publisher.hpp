#pragma once
#include "delivery/book_encoder.hpp"
#include "delivery/clock.hpp"
#include "delivery/trace.hpp"
#include <functional>

namespace qmt::delivery {
class Publisher {
public:
    struct Target {
        std::function<bool(std::span<const std::byte>,bool)> push;
        std::function<bool()> alive;
    };
private:
    std::vector<Target> targets_;
    std::vector<std::byte> storage_;
    std::function<unsigned()> gate_;
    std::uint64_t sequence_{},stream_,waits_{};
    std::uint64_t timeout_;
    std::function<void(PublishTrace)> trace_;
public:
    Publisher(std::vector<Target> targets,std::function<unsigned()> gate,std::uint64_t stream,unsigned timeout_ms=5000):
        targets_(std::move(targets)),storage_(max_frame_bytes),gate_(std::move(gate)),stream_(stream),timeout_(frequency()*timeout_ms/1000) {
        if(targets_.empty()||targets_.size()>4||!timeout_ms||timeout_ms>10000)throw std::invalid_argument("publisher resource bounds");
    }
    std::uint64_t sequence()const{return sequence_;}
    std::uint64_t waits()const{return waits_;}
    void set_trace(std::function<void(PublishTrace)> trace){trace_=std::move(trace);}
    bool publish(const l2::PublicBook& book,std::uint64_t input,std::uint64_t output,std::uint64_t ready,Kind kind=Kind::Book) {
        const bool control=kind!=Kind::Book&&kind!=Kind::Baseline;
        if(gate_()==2)throw std::runtime_error("source revoked");
        if(!control&&gate_()!=1)return false;
        if(sequence_==UINT64_MAX)throw std::overflow_error("delivery sequence exhausted");
        Stamp stamp{++sequence_,input,output,book.formed_ticks,ready,frequency(),stream_,0};
        auto bytes=Encoder(storage_).encode(book,stamp,kind);
        auto encoded=trace_?ticks():0;
        auto deadline=ticks()+timeout_;
        // Earlier accepted targets are never retried when a later required target stalls.
        for(std::size_t target=0;target<targets_.size();++target) {
            auto attempt=trace_?ticks():0;
            put(std::span<std::byte>(storage_),84,static_cast<std::uint32_t>(target));
            for(;;) {
                if(gate_()==2)throw std::runtime_error("source revoked during publication");
                if(!targets_[target].alive())throw std::runtime_error("required consumer exited");
                if(targets_[target].push(bytes,control))break;
                ++waits_;if(ticks()>deadline)throw std::runtime_error("required consumer deadline");pause();
            }
            if(trace_)trace_({sequence_,ready,encoded,attempt,ticks(),static_cast<unsigned>(target)});
        }
        return true;
    }
    void control(Kind kind,std::uint64_t input,const std::string& epoch="",const std::string& reason="") {
        l2::PublicBook value;value.epoch=epoch;value.quality="PARTIAL";
        if(!reason.empty())value.reasons.insert(reason);
        publish(value,input,0,ticks(),kind);
    }
};
}

#pragma once
#include "delivery/placement.hpp"
#include <string>
namespace qmt::delivery {
// Opt-in current-host placement; never raises a thread to real-time priority.
class TimingProfile {
    std::vector<Cpu> cpus_;
    bool pinned_{};
    bool elevated_{};
public:
    explicit TimingProfile(const std::string& name):pinned_(name=="pinned_above_normal"),elevated_(name!="normal") {
        if(name!="normal"&&name!="unbound_above_normal"&&!pinned_)throw std::invalid_argument("timing profile");
        if(pinned_){
            cpus_=physical_cpus();
            if(cpus_.empty())throw std::runtime_error("CPU topology unavailable");
            auto efficiency=cpus_.front().efficiency;
            cpus_.erase(std::remove_if(cpus_.begin(),cpus_.end(),[&](auto cpu){return cpu.efficiency!=efficiency;}),cpus_.end());
            std::reverse(cpus_.begin(),cpus_.end());
            if(cpus_.size()<3)throw std::runtime_error("three fast physical cores required");
            cpus_.resize(3);
        }
    }
    const auto& cpus()const{return cpus_;}
    bool pinned()const{return pinned_;}
    void apply(unsigned role)const {
        if(!elevated_)return;
        if(pinned_)pin(cpus_.at(role));
#ifdef _WIN32
        if(!SetThreadPriority(GetCurrentThread(),THREAD_PRIORITY_ABOVE_NORMAL))throw std::runtime_error("thread priority failed");
#endif
    }
};
}

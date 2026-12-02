#pragma once
#include "delivery/clock.hpp"
#include <algorithm>
#include <vector>
#include <stdexcept>
namespace qmt::delivery {
struct Cpu {unsigned group,index,efficiency;};
inline std::vector<Cpu> physical_cpus() {
    std::vector<Cpu> cpus;
#ifdef _WIN32
    DWORD size=0;GetLogicalProcessorInformationEx(RelationProcessorCore,nullptr,&size);
    std::vector<std::byte> buffer(size);
    if(!GetLogicalProcessorInformationEx(RelationProcessorCore,reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buffer.data()),&size))throw std::runtime_error("CPU topology failed");
    for(std::size_t at=0;at<size;){auto* item=reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buffer.data()+at);
        if(!item->Size||item->Size>size-at)throw std::runtime_error("CPU topology invalid");
        auto& p=item->Processor;
        if(p.GroupCount){auto mask=p.GroupMask[0].Mask;for(unsigned i=0;i<64;++i)if(mask&(KAFFINITY(1)<<i)){cpus.push_back({p.GroupMask[0].Group,i,p.EfficiencyClass});break;}}
        at+=item->Size;
    }
    std::stable_sort(cpus.begin(),cpus.end(),[](auto a,auto b){return a.efficiency>b.efficiency;});
#endif
    return cpus;
}
inline void pin(Cpu cpu) {
#ifdef _WIN32
    GROUP_AFFINITY affinity{};affinity.Group=static_cast<WORD>(cpu.group);affinity.Mask=KAFFINITY(1)<<cpu.index;
    if(!SetThreadGroupAffinity(GetCurrentThread(),&affinity,nullptr))throw std::runtime_error("CPU pin failed");
#else
    (void)cpu;throw std::runtime_error("CPU pin not implemented on this platform");
#endif
}
} // namespace qmt::delivery

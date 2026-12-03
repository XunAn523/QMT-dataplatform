#pragma once
#include "delivery/clock.hpp"
#include <fstream>
#include <string>
#include <vector>
#include <stdexcept>
namespace qmt::delivery {
// Optional bounded sidecars; BookFrame ABI and old receipt CSV remain unchanged.
struct QueueTrace {std::uint64_t copied{},commit_begin{},commit_end{};};
struct PublishTrace {std::uint64_t sequence{},ready{},encoded{},attempt{},completed{};unsigned target{};};
struct ProducerSample {PublishTrace publish;QueueTrace queue;};
struct ReceiverSample {std::uint64_t sequence{},observed{},view{},usable{};};
template<class Row> class TraceBuffer {
    std::string path_;std::vector<Row> rows_;std::size_t used_{};
public:
    explicit TraceBuffer(std::string path):path_(std::move(path)){if(!path_.empty())rows_.resize(65536);}
    bool enabled()const{return !path_.empty();}
    void add(Row row){if(used_==rows_.size())throw std::runtime_error("trace capacity exceeded");rows_[used_++]=row;}
    template<class Write> void save(const char* header,Write write)const{
        if(!enabled())return;std::ofstream file(path_);file<<header<<'\n';
        for(std::size_t i=0;i<used_;++i)write(file,rows_[i]);
        file.close();if(!file)throw std::runtime_error("trace output failed");
    }
};
inline void save_producer(const TraceBuffer<ProducerSample>& rows){
    rows.save("sequence,ready_ticks,encoded_ticks,attempt_ticks,copied_ticks,commit_begin_ticks,commit_end_ticks,completed_ticks",
        [](auto& f,const auto& s){auto& p=s.publish;auto& q=s.queue;f<<p.sequence<<','<<p.ready<<','<<p.encoded<<','<<p.attempt<<','<<q.copied<<','<<q.commit_begin<<','<<q.commit_end<<','<<p.completed<<'\n';});
}
inline void save_receiver(const TraceBuffer<ReceiverSample>& rows){
    rows.save("sequence,observed_ticks,view_ticks,usable_ticks",[](auto& f,const auto& s){f<<s.sequence<<','<<s.observed<<','<<s.view<<','<<s.usable<<'\n';});
}
}

#pragma once
#include "delivery/clock.hpp"
#include "platform/store.hpp"
#include "storage/journal.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <fstream>
#include <stdexcept>
#include <string_view>

// Windows Mock storage instrumentation only. No change to the shared Journal,
// its on-disk format, completion payload, or data/checkpoint durability rules.
namespace qmt::platform::opt4 {
using delivery::ticks;
using Tick=std::uint64_t;
constexpr size_t max_rows=65536, max_pending=512;
constexpr size_t block_bytes=4*1024*1024;
inline void expect(bool ok,const char* message){if(!ok)throw std::runtime_error(message);}
struct Span {
    size_t begin{},end{},bytes{};
    Tick project_start{},project_end{},first{},admit{},ack{},prefix{};
    size_t retries{};
};
struct Flush {
    Tick write{},written{},data{},checkpoint{},copied{},flushed{},before_ack{};
    size_t last{};
};
struct Column {
    size_t begin{},end{},bytes{};
    Tick queued{},started{},encoded{},finished{};
};
struct Trace {
    // The packet vector belongs to the endpoint owner. The group vector is
    // appended only by the backend worker. The flusher's callback is ordered
    // by Flusher::commit, which handshakes with the worker under a mutex.
    std::vector<Span> packets;
    std::vector<Flush> groups;
    std::vector<Column> columns;
    Flush current;
    std::atomic<storage::Journal*> backend{};
    size_t live{},bytes{},max_live{},max_bytes{},blocked{};
    size_t queued_rows{},queued_bytes{},retained{},max_column_rows{},max_column_bytes{};
    Tick throttle{},queue_wait{};
    struct ProjectTime {Tick begin,end;};
    std::vector<ProjectTime> projections;
    Trace(){
        packets.reserve(max_rows);
        groups.reserve(max_rows);
        columns.reserve(256);
    }
    storage::Options track(storage::Options o){
        o.fault=[this](const char* name){
            const std::string_view key(name);
            auto& c=current;
            if(key=="before_write")c.write=ticks();
            else if(key=="after_write")c.written=ticks();
            else if(key=="after_data_flush")c.data=ticks();
            else if(key=="before_checkpoint_write")c.checkpoint=ticks();
            else if(key=="after_checkpoint_write")c.copied=ticks();
            else if(key=="after_checkpoint_flush")c.flushed=ticks();
            else if(key=="before_ack"){
                auto* journal=backend.load(std::memory_order_acquire);
                expect(journal&&groups.size()<max_rows,"storage diagnostic capacity");
                c.last=static_cast<size_t>(journal->durable_sequence());
                c.before_ack=ticks();
                groups.push_back(c);c={};
            }
        };
        return o;
    }
    void submitted(Span p){
        expect(packets.size()<max_rows&&p.begin<p.end&&p.end<=max_rows,"diagnostic row bounds");
        max_live=std::max(max_live,++live);
        bytes+=p.bytes;max_bytes=std::max(max_bytes,bytes);
        blocked+=p.retries;
        packets.push_back(p);
    }
    void complete(size_t index,Tick stamp){
        auto& p=packets.at(index);
        expect(!p.ack&&live&&bytes>=p.bytes,"invalid completion accounting");
        p.ack=stamp;--live;bytes-=p.bytes;
    }
    // Both row offsets are inclusive and 1-based on disk. These are offsets
    // before canonical sorting. For results the companion map links each
    // physical ID to the exact part/idx pair, including multi-output Books.
    nlohmann::json save(const std::filesystem::path& root,const Rows& rows,bool source=false)const{
        expect(!live&&!bytes&&!packets.empty()&&!groups.empty()&&
               groups.back().last==packets.size()&&packets.back().end==rows.size(),"incomplete diagnostic cut");
        std::string label=source?"source-":"journal-";
        std::ofstream physical(root/(label+"physical.csv")),flush(root/(label+"groups.csv"));
        std::ofstream map;
        if(!source){
            map.open(root/"journal-logical.csv");
            map<<"logical,physical,part,idx,project_start,project_end,ack,continuous\n";
        }
        physical<<"physical,logical_first,logical_last,payload_bytes,first_attempt,admitted,retries,group,before_ack,polled\n";
        flush<<"group,first_physical,last_physical,before_write,after_write,after_data_flush,before_checkpoint_write,after_checkpoint_write,after_checkpoint_flush,before_ack\n";
        Tick longest=0,oldest=0,first_ack=0,last_ack=0;
        size_t next=0;
        for(size_t i=0;i<groups.size();++i){
            const auto& c=groups[i];
            expect(next<c.last&&c.last<=packets.size()&&c.write&&c.write<=c.written&&c.written<=c.data&&
                   c.data<=c.checkpoint&&c.checkpoint<=c.copied&&c.copied<=c.flushed&&c.flushed<=c.before_ack,
                   "invalid write/flush sequence");
            flush<<i+1<<','<<next+1<<','<<c.last<<','<<c.write<<','<<c.written<<','<<c.data<<','
                 <<c.checkpoint<<','<<c.copied<<','<<c.flushed<<','<<c.before_ack<<'\n';
            for(;next<c.last;++next){
                const auto& p=packets[next];
                expect(p.first&&p.first<=p.admit&&p.admit<=c.write&&c.before_ack<=p.ack,
                       "invalid physical request timeline");
                if(!first_ack||p.ack<first_ack)first_ack=p.ack;
                last_ack=std::max(last_ack,p.ack);
                longest=std::max(longest,p.ack-c.before_ack);
                oldest=std::max(oldest,p.ack-p.first);
                physical<<next+1<<','<<p.begin+1<<','<<p.end<<','<<p.bytes<<','<<p.first<<','
                        <<p.admit<<','<<p.retries<<','<<i+1<<','<<c.before_ack<<','<<p.ack<<'\n';
                if(!source)for(auto j=p.begin;j<p.end;++j){
                    const auto& r=rows[j];
                    const auto t=projections.at(j);
                    expect(t.begin&&t.begin<=t.end&&t.end<=p.first&&p.ack<=p.prefix,
                           "invalid projection or contiguous prefix clock");
                    map<<j+1<<','<<next+1<<','<<r.part<<','<<r.idx<<','<<t.begin<<','<<t.end<<','
                       <<p.ack<<','<<p.prefix<<'\n';
                }
            }
        }
        physical.close();flush.close();
        expect(bool(physical)&&bool(flush),"journal trace write failed");
        if(!source){
            map.close();expect(bool(map),"row map write failed");
            std::ofstream column(root/"column-chunks.csv");
            column<<"chunk,logical_first,logical_last,body_bytes,queued,started,parquet_return,ch_return\n";
            size_t at=0,id=0;
            for(const auto& c:columns){
                expect(c.begin==at&&c.end>at&&c.end-at<=max_pending&&c.queued<=c.started&&
                       c.started<=c.encoded&&c.encoded<=c.finished,"column clock or gap");
                column<<++id<<','<<c.begin+1<<','<<c.end<<','<<c.bytes<<','<<c.queued<<','
                      <<c.started<<','<<c.encoded<<','<<c.finished<<'\n';
                at=c.end;
            }
            column.close();
            expect(bool(column)&&at==rows.size(),"incomplete column trace");
        }
        auto to_us=[](Tick t){return t*1e6/delivery::frequency();};
        return {{"clock_frequency",delivery::frequency()},{"physical_peak",max_live},
            {"payload_bytes_peak",max_bytes},{"retries",blocked},{"groups",groups.size()},
            {"first_ack",first_ack},{"last_ack",last_ack},{"before_ack_to_poll_max_us",to_us(longest)},
            {"first_attempt_to_poll_max_us",to_us(oldest)},{"projection_pending_rows_peak",queued_rows},
            {"projection_pending_bytes_peak",queued_bytes},{"retained_row_bytes",retained},
            {"column_pending_rows_peak",max_column_rows},{"column_pending_bytes_peak",max_column_bytes},
            {"projection_blocked_us",to_us(throttle)},{"column_backpressure_us",to_us(queue_wait)}};
    }
};
} // namespace qmt::platform::opt4

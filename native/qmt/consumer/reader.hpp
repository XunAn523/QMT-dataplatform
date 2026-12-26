#pragma once
#include "delivery/book_encoder.hpp"
#include "delivery/source_gate.hpp"
#include "delivery/win_shm_spsc.hpp"
#include <atomic>
#include <set>

namespace qmt::consumer {
struct Message {
    uint64_t sequence{},ready{},usable{};
    delivery::Kind kind{};
    std::optional<l2::PublicBook> book;
};
class Reader {
    delivery::SourceGate gate_;
    delivery::WinShmSpsc queue_;
    const std::set<std::string> symbols_;
    std::atomic<bool> closed_{false},ended_{false};
    std::atomic<uint64_t> last_{0},books_{0};
    std::atomic_flag reading_=ATOMIC_FLAG_INIT;
public:
    explicit Reader(const std::string& channel,std::set<std::string> symbols={}):
        gate_(channel+".gate",false),queue_(channel,false),symbols_(std::move(symbols)){}
    Reader(const Reader&)=delete;
    Reader& operator=(const Reader&)=delete;
    void close()noexcept{closed_=true;}
    bool closed()const noexcept{return closed_;}
    bool ended()const noexcept{return ended_;}
    uint64_t sequence()const noexcept{return last_;}
    uint64_t books()const noexcept{return books_;}
    // Each result owns all strings/levels. No lease escapes the reader thread.
    std::vector<Message> read_batch(size_t limit,uint64_t timeout_us){
        if(!limit||limit>4096||timeout_us>30000000)throw std::invalid_argument("read limits");
        if(reading_.test_and_set())throw std::logic_error("reader already active");
        struct Reset{std::atomic_flag& flag;~Reset(){flag.clear();}} guard{reading_};
        std::vector<Message> batch;
        auto deadline=delivery::ticks()+timeout_us*delivery::frequency()/1000000;
        while(!closed_&&!ended_&&batch.size()<limit){
            if(gate_.state()==2||!gate_.owner_alive()||queue_.aborted())throw std::runtime_error("source revoked");
            auto lease=queue_.try_acquire();
            if(!lease){
                if(queue_.drained())throw std::runtime_error("unconfirmed stream tail");
                if(!batch.empty()||delivery::ticks()>=deadline)break;
                if(deadline-delivery::ticks()>delivery::frequency()/500)Sleep(1);
                else delivery::pause();
                continue;
            }
            const auto& v=lease->view();
            if(v.sequence()!=last_+1||gate_.state()!=1||!gate_.owner_alive())throw std::runtime_error("stream identity or source changed");
            Message m{v.sequence(),v.ready(),delivery::ticks(),v.kind(),{}};
            last_=m.sequence;
            if(m.kind==delivery::Kind::Book){
                auto value=delivery::decode(v);
                if(!symbols_.empty()&&!symbols_.contains(value.book.symbol))continue;
                m.book.emplace(std::move(value));++books_;
            }
            if(m.kind==delivery::Kind::End)ended_=true;
            batch.push_back(std::move(m));
        }
        return batch;
    }
};
}

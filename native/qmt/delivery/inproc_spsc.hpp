#pragma once
#include "contracts/book_frame.hpp"
#include "delivery/trace.hpp"
#include <rigtorp/SPSCQueue.h>
#include <atomic>
#include <optional>
#include <vector>
#include <utility>

namespace qmt::delivery {
// Each endpoint has one owner. Descriptors and a variable-size byte arena have
// the same FIFO lifetime. A leased descriptor is not popped until release().
class InprocSpsc {
    struct Descriptor {std::uint64_t begin,end;std::size_t size;};
    rigtorp::SPSCQueue<Descriptor> queue_;
    std::vector<std::byte> arena_;
    std::size_t capacity_,reserve_;
    alignas(64) std::atomic<std::uint64_t> consumed_bytes_{0},consumed_{0};
    alignas(64) std::uint64_t written_bytes_{},written_{};
    std::atomic<bool> closed_{false};
    std::atomic<std::uint64_t> producer_{0},consumer_{0};
    bool leased_{};
    static std::uint64_t token(){static std::atomic<std::uint64_t> next{1};thread_local auto id=next.fetch_add(1);return id;}
    static void own(std::atomic<std::uint64_t>& owner){auto id=token(),zero=std::uint64_t(0);owner.compare_exchange_strong(zero,id,std::memory_order_relaxed);if(owner.load(std::memory_order_relaxed)!=id)throw std::logic_error("SPSC owner changed");}
    static std::size_t bytes(std::size_t capacity,std::size_t slot) {
        if(!capacity||capacity>1048576||slot<fixed_bytes||slot>max_frame_bytes||capacity>(std::numeric_limits<std::size_t>::max()-max_frame_bytes)/slot)
            throw std::invalid_argument("SPSC allocation bounds");
        return capacity*slot+max_frame_bytes;
    }
public:
    class Lease {
        InprocSpsc* owner_;
        BookView view_;
    public:
        Lease(InprocSpsc* owner,BookView view):owner_(owner),view_(view){}
        Lease(const Lease&)=delete;Lease& operator=(const Lease&)=delete;
        Lease(Lease&& other) noexcept:owner_(std::exchange(other.owner_,nullptr)),view_(other.view_){}
        ~Lease(){release();}
        const BookView& view() const {if(!owner_)throw std::logic_error("released Book lease");return view_;}
        void release() noexcept {
            if(!owner_)return;auto& q=*owner_;auto end=q.queue_.front()->end;
            q.queue_.pop();q.consumed_bytes_.store(end,std::memory_order_release);q.consumed_.fetch_add(1,std::memory_order_release);
            q.leased_=false;owner_=nullptr;
        }
    };
    InprocSpsc(std::size_t capacity,std::size_t slot=4096,std::size_t reserve=8)
        :queue_(checked_count(capacity,reserve)),arena_(bytes(capacity+reserve,slot)),capacity_(capacity),reserve_(reserve){}
    static std::size_t checked_count(std::size_t n,std::size_t reserve) {
        if(!n||!reserve||n>1048576||reserve>65536)throw std::invalid_argument("SPSC capacity");return n+reserve;
    }
    bool try_push(std::span<const std::byte> frame,bool control=false,QueueTrace* trace=nullptr) {
        own(producer_);if(closed_.load(std::memory_order_acquire))return false;
        if(frame.size()<fixed_bytes||frame.size()>max_frame_bytes)throw std::length_error("SPSC frame bounds");
        if(written_-consumed_.load(std::memory_order_acquire)>=(control?capacity_+reserve_:capacity_))return false;
        auto offset=written_bytes_%arena_.size();auto padding=offset+frame.size()>arena_.size()?arena_.size()-offset:0;
        if(written_bytes_>UINT64_MAX-padding-frame.size()||written_==UINT64_MAX)throw std::overflow_error("SPSC sequence exhausted");
        auto end=written_bytes_+padding+frame.size();if(end-consumed_bytes_.load(std::memory_order_acquire)>arena_.size())return false;
        auto begin=(written_bytes_+padding)%arena_.size();std::memcpy(arena_.data()+begin,frame.data(),frame.size());
        if(trace){trace->copied=ticks();trace->commit_begin=ticks();}
        if(!queue_.try_push(Descriptor{begin,end,frame.size()}))throw std::logic_error("SPSC descriptor accounting");
        if(trace)trace->commit_end=ticks();
        written_bytes_=end;++written_;return true;
    }
    std::optional<Lease> try_acquire(std::uint64_t* observed=nullptr) {
        own(consumer_);if(leased_)throw std::logic_error("nested Book lease");
        auto* p=queue_.front();if(!p)return std::nullopt;
        if(observed)*observed=ticks();
        BookView view(std::span<const std::byte>(arena_).subspan(static_cast<std::size_t>(p->begin),p->size));
        leased_=true;return Lease(this,view);
    }
    bool try_copy(std::span<std::byte> destination,std::size_t& size) {
        own(consumer_);if(leased_)throw std::logic_error("nested Book lease");
        if(auto* p=queue_.front();p&&destination.size()<p->size)throw std::length_error("consumer copy capacity");
        auto lease=try_acquire();if(!lease)return false;auto data=lease->view().bytes();
        if(destination.size()<data.size())throw std::length_error("consumer copy capacity");
        std::memcpy(destination.data(),data.data(),data.size());size=data.size();return true;
    }
    void close(){own(producer_);closed_.store(true,std::memory_order_release);}
    bool closed()const{return closed_.load(std::memory_order_acquire);}
    bool drained()const{return closed()&&consumed_.load(std::memory_order_acquire)==written_;}
    std::size_t memory_bytes()const{return arena_.size();}
};
} // namespace qmt::delivery

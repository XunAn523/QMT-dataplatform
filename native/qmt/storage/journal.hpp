#pragma once
#include "storage/platform_io.hpp"
#include <rigtorp/SPSCQueue.h>
#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <unordered_map>
#include <limits>
#include <cstdio>

namespace qmt::storage {
struct Options {
    std::uint64_t epoch{1},stream{1};
    std::size_t max_payload{16*1024*1024},segment_bytes{32*1024*1024};
    std::size_t pool_bytes{64*1024*1024},queue_bytes{32*1024*1024},queue_items{4096},control_reserve{64};
    std::size_t producers{1},max_records{65536},max_log_bytes{256*1024*1024};
    std::chrono::microseconds group_window{1000};
    std::size_t write_chunk{ULONG_MAX}; // Test short completions without altering the file protocol.
    // Only the split Windows result writer opts in. The deadline and maximum
    // group size remain authoritative. An idle journal still sleeps.
    bool poll_active_batch{false};
    bool recovery_only{false}; // Administrative inspection, never a live writer.
    bool cancel_writes{false}; // Verification-only cancellation; never reports durable.
    std::function<void(const char*)> fault=[](const char*){};
#ifdef QMT_STORAGE_TEST_HOOKS
    // Native test executable only. Pause between scanning the queues and
    // deciding whether shutdown may finish, with the next lane identified.
    std::function<void(std::size_t,const std::atomic<bool>&)> after_empty_scan;
#endif
};
enum class Operation:std::uint8_t { Append,Read };
struct Request {
    RequestId id{};Operation kind{Operation::Append};
    std::size_t allocation{},pages{},size{};
    std::span<std::byte> destination{};
};
class Endpoint {
    friend class Journal;
    static constexpr std::size_t page=65536;
    std::vector<std::byte> arena_;
    std::vector<bool> used_;
    rigtorp::SPSCQueue<Request> requests_;
    rigtorp::SPSCQueue<Completion> completions_;
    std::size_t items_,reserve_,byte_limit_,max_payload_,outstanding_{},bytes_{};
    std::atomic<std::uint64_t> owner_{0};
    std::atomic<bool>& accepting_;
    std::atomic<unsigned>& admissions_;
    std::condition_variable& wake_;
    void own(){auto id=endpoint_owner_token(),old=std::uint64_t{};owner_.compare_exchange_strong(old,id);
        if(owner_.load()!=id)throw std::logic_error("storage endpoint requires one producer/poller thread");}
    std::optional<std::size_t> allocate(std::size_t pages,bool control){
        const auto limit=used_.size()-(control?0:std::min(reserve_,used_.size()/4));
        std::size_t run=0;for(std::size_t i=0;i<limit;++i){run=used_[i]?0:run+1;
            if(run==pages){auto first=i+1-pages;for(auto j=first;j<=i;++j)used_[j]=true;return first;}}
        return std::nullopt;
    }
    std::span<std::byte> frame(const Request& r){return {arena_.data()+r.allocation*page,header_bytes+r.size+trailer_bytes};}
    Admission offer(Request request,Bytes payload,bool control){
        // Keep registration, gate checks and close in a single total order.
        // A closing thread must see each offer that observed an open gate.
        own();admissions_.fetch_add(1);
        struct Guard{std::atomic<unsigned>& count;~Guard(){count.fetch_sub(1);}} guard{admissions_};
        if(!accepting_.load())return Admission::Rejected;
        if((!request.id.hi&&!request.id.lo)||request.size>max_payload_)return Admission::Rejected;
        const auto budget=byte_limit_-(control?0:std::min(std::size_t(65536),byte_limit_/4));
        if(outstanding_>=(control?items_:items_-reserve_)||bytes_>budget||request.size>budget-bytes_)return Admission::Backpressure;
        if(request.kind==Operation::Append){
            request.pages=(header_bytes+request.size+trailer_bytes+page-1)/page;
            auto first=allocate(request.pages,control);if(!first)return Admission::Backpressure;
            request.allocation=*first;
            if(!payload.empty())std::memcpy(frame(request).data()+header_bytes,payload.data(),payload.size());
        }
        if(!requests_.try_push(request)){
            for(std::size_t n=0;n<request.pages;++n)used_[request.allocation+n]=false;
            return Admission::Backpressure;
        }
        ++outstanding_;bytes_+=request.size;wake_.notify_one();return Admission::Accepted;
    }
public:
    Endpoint(const Options& o,std::atomic<bool>& accepting,std::atomic<unsigned>& admissions,std::condition_variable& wake)
        :arena_(o.pool_bytes/o.producers),used_(arena_.size()/page,false),requests_(o.queue_items/o.producers),completions_(o.queue_items/o.producers),
         items_(o.queue_items/o.producers),reserve_(o.control_reserve/o.producers),byte_limit_(o.queue_bytes/o.producers),max_payload_(o.max_payload),
         accepting_(accepting),admissions_(admissions),wake_(wake){
        if((used_.size()-std::min(reserve_,used_.size()/4))*page<o.max_payload+header_bytes+trailer_bytes)
            throw std::invalid_argument("endpoint data pool too small after control reserve");
        // The vector value-initializes/touches memory before source readiness.
    }
    Admission try_append(RequestId id,Bytes bytes,bool control=false){
        Request r;r.id=id;r.size=bytes.size();return offer(r,bytes,control);
    }
    // The caller owns destination until completion; use a stable buffer, never a stack temporary.
    Admission try_read(RequestId id,std::span<std::byte> destination){
        Request r;r.id=id;r.kind=Operation::Read;r.size=destination.size();r.destination=destination;return offer(r,{},false);
    }
    bool try_poll(Completion& c){
        own();auto* next=completions_.front();if(!next)return false;c=*next;completions_.pop();
        if(!outstanding_||c.payload_bytes>bytes_||c.allocation+c.pages>used_.size())throw std::logic_error("completion ownership");
        for(std::size_t n=0;n<c.pages;++n){if(!used_[c.allocation+n])throw std::logic_error("double buffer release");used_[c.allocation+n]=false;}
        --outstanding_;bytes_-=c.payload_bytes;return true;
    }
    std::size_t outstanding()const{return outstanding_;}
};

class Journal {
    struct Pending{Endpoint* endpoint{};Request request{};Position position{};};
    Options options_;std::filesystem::path root_;
    Handle owner_,data_;
    std::optional<JournalIo> io_;
    std::optional<Flusher> flusher_;
    Checkpoint checkpoint_{};
    std::unordered_map<RequestId,Position,RequestHash> index_;
    std::vector<std::unique_ptr<Endpoint>> endpoints_;
    std::atomic<bool> accepting_{false},stop_{false},failed_{false};
    std::atomic<unsigned> admissions_{0};
    std::atomic<std::uint64_t> durable_{0};
    std::mutex wake_mutex_;std::condition_variable wake_;
    std::thread worker_;
    bool unknown_tail_{};
    std::size_t allocated_bytes_{};
    std::uint64_t active_segment_{};
    std::uint64_t active_offset_{};
    std::filesystem::path segment(std::uint64_t n)const{char name[48];std::snprintf(name,sizeof(name),"segment-%020llu.qjl",static_cast<unsigned long long>(n));return root_/name;}
    std::filesystem::path slot(std::uint64_t n)const{return root_/(n%2?"checkpoint-b.bin":"checkpoint-a.bin");}
    static std::optional<std::uint64_t> segment_number(const std::filesystem::path& p){
        auto s=p.filename().string();
        if(s.size()!=32||s.substr(0,8)!="segment-"||s.substr(28)!=".qjl")return std::nullopt;
        if(!std::all_of(s.begin()+8,s.begin()+28,[](char c){return c>='0'&&c<='9';}))return std::nullopt;
        try{return std::stoull(s.substr(8,20));}catch(...){return std::nullopt;}
    }
    void recover(){
        std::vector<Checkpoint> slots;
        for(unsigned n=0;n<2;++n)if(std::filesystem::exists(slot(n))){
            auto c=decode_checkpoint(read_at(slot(n),0,checkpoint_bytes));
            if(std::filesystem::file_size(slot(n))!=checkpoint_bytes||c.epoch!=options_.epoch||c.stream!=options_.stream||
               c.generation%2!=n)throw std::runtime_error("checkpoint identity");slots.push_back(c);
        }
        std::vector<std::uint64_t> segments;
        for(auto& entry:std::filesystem::directory_iterator(root_)){
            if(entry.is_symlink())throw std::runtime_error("storage symlink");
            if(auto n=segment_number(entry.path())){segments.push_back(*n);allocated_bytes_+=std::filesystem::file_size(entry.path());}
        }
        if(allocated_bytes_>options_.max_log_bytes)throw std::runtime_error("existing log budget exceeded");
        if(slots.empty()){
            if(!segments.empty())throw std::runtime_error("journal has no checkpoint");
            checkpoint_.epoch=options_.epoch;checkpoint_.stream=options_.stream;
            auto h=create_slot(slot(0));sync_write(h.get(),encode(checkpoint_));flush(h.get());
            sync_entries(root_);
        }else checkpoint_=*std::max_element(slots.begin(),slots.end(),[](auto a,auto b){return a.generation<b.generation;});
        if(checkpoint_.offset>options_.segment_bytes||(!checkpoint_.sequence&&(checkpoint_.segment||checkpoint_.offset||!zero(checkpoint_.record_hash))))
            throw std::runtime_error("checkpoint extent");
        std::sort(segments.begin(),segments.end());
        std::uint64_t sequence=0;Digest last{};
        for(auto seg:segments){
            if(seg>checkpoint_.segment){unknown_tail_=true;continue;}
            auto path=segment(seg);auto size=std::filesystem::file_size(path);
            auto limit=seg==checkpoint_.segment?checkpoint_.offset:size;
            std::uint64_t at=0;
            while(at<limit){
                if(limit-at<header_bytes){
                    if(seg<checkpoint_.segment&&zero(read_at(path,at,static_cast<std::size_t>(limit-at))))break;
                    throw std::runtime_error("truncated committed header");
                }
                auto header=read_at(path,at,header_bytes);
                if(zero(header)){
                    if(seg==checkpoint_.segment)throw std::runtime_error("missing committed record");
                    break;
                }
                auto bytes=get64(header,56);
                if(bytes>options_.max_payload||bytes+header_bytes+trailer_bytes>limit-at)throw std::runtime_error("committed record extent");
                auto record=read_at(path,at,static_cast<std::size_t>(bytes)+header_bytes+trailer_bytes);
                auto p=validate_record(record,options_.epoch,options_.stream,options_.max_payload);
                if(p.sequence!=++sequence)throw std::runtime_error("journal prefix gap");
                p.segment=seg;p.offset=at;last=p.record_hash;
                RequestId id{get64(record,40),get64(record,48)};
                if((!id.hi&&!id.lo)||index_.size()>=options_.max_records||!index_.emplace(id,p).second)throw std::runtime_error("journal identity/index bounds");
                at+=p.size;
            }
            if(seg==checkpoint_.segment){
                if(at!=checkpoint_.offset)throw std::runtime_error("checkpoint not on record boundary");
                // Preallocation is zero-filled. Any nonzero byte after the cut is unconfirmed evidence.
                for(auto off=at;off<size;){auto n=static_cast<std::size_t>(std::min<std::uint64_t>(65536,size-off));
                    if(!zero(read_at(path,off,n))){unknown_tail_=true;break;}off+=n;}
            }
        }
        if(sequence!=checkpoint_.sequence||last!=checkpoint_.record_hash)throw std::runtime_error("checkpoint does not cover the verified prefix");
        // A process crash may leave a complete checkpoint only in the OS cache.
        // Re-confirm its data-before-checkpoint barriers before reporting it as
        // durable after reopen. A valid cut can include a lost-ACK operation.
        for(auto seg:segments)if(seg<=checkpoint_.segment){auto h=open_sync(segment(seg));flush(h.get());}
        sync_entries(root_);
        {auto h=open_sync(slot(checkpoint_.generation));flush(h.get());}
        sync_entries(root_);
        durable_.store(sequence);active_segment_=checkpoint_.segment;active_offset_=checkpoint_.offset;
    }
    void open_segment(){
        auto path=segment(active_segment_);
        const auto size=std::filesystem::exists(path)?std::filesystem::file_size(path):0;
        // A reopened active segment can be smaller than the new reservation.
        const auto growth=options_.segment_bytes>size?options_.segment_bytes-size:0;
        if(growth>options_.max_log_bytes-allocated_bytes_)throw std::runtime_error("journal disk quota");
        data_=io_->open(path,options_.segment_bytes);
        allocated_bytes_+=growth;
    }
    void complete(Endpoint& endpoint,const Request& request,Position p,Outcome outcome,Error error){
        Completion c{request.id,p,options_.epoch,options_.stream,outcome,error,request.allocation,request.pages,request.size};
        if(!endpoint.completions_.try_push(c))std::terminate(); // Admission reserves every completion slot.
    }
    void process(std::vector<Pending>& batch){
        if(batch.empty())return;
        // A read can discover corruption while earlier appends are waiting
        // for this group. Never extend a prefix that has just failed validation.
        if(failed_.load()){
            for(auto& item:batch)complete(*item.endpoint,item.request,{},Outcome::Failed,Error::Io);
            batch.clear();
            return;
        }
        try{
            if(unopened(data_))open_segment();
            std::vector<IoWrite> writes;writes.reserve(batch.size());
            auto sequence=checkpoint_.sequence;
            for(auto& item:batch){
                item.position=encode_record(item.endpoint->frame(item.request),item.request.size,item.request.id,++sequence,options_.epoch,options_.stream);
                item.position.segment=active_segment_;item.position.offset=active_offset_;
                IoWrite w;w.bytes=item.endpoint->frame(item.request);w.offset=active_offset_;writes.push_back(w);active_offset_+=item.position.size;
            }
            options_.fault("before_write");io_->write_all(data_.get(),writes);options_.fault("after_write");
            auto next=checkpoint_;++next.generation;next.segment=active_segment_;next.offset=active_offset_;
            next.sequence=sequence;next.record_hash=batch.back().position.record_hash;
            flusher_->commit(data_.get(),slot(next.generation),encode(next));
            checkpoint_=next;durable_.store(sequence,std::memory_order_release);
            for(auto& item:batch)index_.emplace(item.request.id,item.position);
            options_.fault("before_ack");
            for(auto& item:batch)complete(*item.endpoint,item.request,item.position,Outcome::Durable,Error::None);
        }catch(...){
            failed_.store(true);accepting_.store(false);
            for(auto& item:batch)complete(*item.endpoint,item.request,item.position,Outcome::Unknown,Error::Io);
        }
        batch.clear();
    }
    void loop(){
        std::vector<Pending> batch;batch.reserve(64);
        auto deadline=std::chrono::steady_clock::now()+options_.group_window;
        std::size_t round=0;
        for(;;){
            // Only an empty scan started after close finished draining offers
            // can prove there is no final accepted request left to process.
            const bool final_scan=stop_.load(std::memory_order_acquire);
            bool seen=false;
            for(std::size_t n=0;n<endpoints_.size();++n){
                auto& ep=*endpoints_[(n+round)%endpoints_.size()];auto* front=ep.requests_.front();if(!front)continue;
                Request r=*front;ep.requests_.pop();seen=true;
                if(failed_.load()){complete(ep,r,{},Outcome::Failed,Error::Io);continue;}
                if(auto it=index_.find(r.id);it!=index_.end()){
                    if(r.kind==Operation::Read){
                        try{
                            auto bytes=it->second.size-header_bytes-trailer_bytes;
                            if(bytes>r.destination.size()){complete(ep,r,{},Outcome::Rejected,Error::Bounds);continue;}
                            auto value=read_at(segment(it->second.segment),it->second.offset+header_bytes,bytes);
                            if(hash(value)!=it->second.payload_hash)throw std::runtime_error("read checksum");
                            std::memcpy(r.destination.data(),value.data(),bytes);complete(ep,r,it->second,Outcome::Durable,Error::None);
                        }catch(...){failed_.store(true);accepting_.store(false);complete(ep,r,{},Outcome::Failed,Error::Corrupt);}
                    }else if(hash(ep.frame(r).subspan(header_bytes,r.size))==it->second.payload_hash)
                        complete(ep,r,it->second,Outcome::Durable,Error::None);
                    else complete(ep,r,{},Outcome::Rejected,Error::Conflict);
                    continue;
                }
                if(r.kind==Operation::Read){complete(ep,r,{},Outcome::Rejected,Error::Bounds);continue;}
                if(index_.size()+batch.size()>=options_.max_records){complete(ep,r,{},Outcome::Rejected,Error::Capacity);continue;}
                if(std::any_of(batch.begin(),batch.end(),[&](auto& p){return p.request.id==r.id;})){
                    auto pending=std::find_if(batch.begin(),batch.end(),[&](auto& p){return p.request.id==r.id;});
                    const bool same=pending->request.size==r.size&&std::equal(ep.frame(r).begin()+header_bytes,
                        ep.frame(r).begin()+header_bytes+r.size,pending->endpoint->frame(pending->request).begin()+header_bytes);
                    complete(ep,r,{},same?Outcome::Unknown:Outcome::Rejected,same?Error::None:Error::Conflict);continue;
                }
                auto needed=header_bytes+r.size+trailer_bytes;
                auto reserved=std::size_t{};for(auto& p:batch)reserved+=header_bytes+p.request.size+trailer_bytes;
                if(active_offset_+reserved+needed>options_.segment_bytes){
                    process(batch);
                    if(failed_.load()){complete(ep,r,{},Outcome::Failed,Error::Io);continue;}
                    data_=Handle{};++active_segment_;active_offset_=0;
                }
                batch.push_back(Pending{&ep,r,{}});
                if(batch.size()==1)deadline=std::chrono::steady_clock::now()+options_.group_window;
                if(batch.size()==64)process(batch);
            }
            round=(round+1)%endpoints_.size();
#ifdef QMT_STORAGE_TEST_HOOKS
            if(!seen&&options_.after_empty_scan)options_.after_empty_scan(round,stop_);
#endif
            if(!batch.empty()&&(std::chrono::steady_clock::now()>=deadline||stop_.load()))process(batch);
            if(final_scan&&!seen){process(batch);return;}
            if(stop_.load())continue;
#ifdef _WIN32
            if(!seen&&options_.poll_active_batch&&!batch.empty()){
                // A condition-variable timeout can overshoot a sub-ms window.
                // Re-scan offers and stop on every pass until the existing deadline.
                YieldProcessor();
                continue;
            }
#endif
            if(!seen){std::unique_lock lock(wake_mutex_);wake_.wait_for(lock,std::chrono::microseconds(100));}
        }
    }
public:
    Journal(std::filesystem::path root,Options options={}):options_(std::move(options)){
        if(!options_.epoch||!options_.stream||options_.epoch>INT64_MAX||options_.stream>INT64_MAX||
           !options_.producers||options_.producers>8||(options_.producers&(options_.producers-1))||!options_.max_payload||options_.max_payload>16*1024*1024||
           options_.segment_bytes<options_.max_payload+header_bytes+trailer_bytes||options_.segment_bytes>std::numeric_limits<std::uint32_t>::max()||
           options_.queue_items>4096||options_.queue_items<=options_.control_reserve||options_.control_reserve<options_.producers||
           options_.queue_items%options_.producers||options_.control_reserve%options_.producers||options_.pool_bytes>64*1024*1024||
           options_.queue_bytes>options_.pool_bytes||options_.queue_bytes/options_.producers<options_.max_payload||
           options_.max_log_bytes<options_.segment_bytes||!options_.max_records||options_.max_records>1000000||
           options_.group_window.count()<0||options_.group_window.count()>2000)throw std::invalid_argument("journal configuration bounds");
        const auto per_endpoint=options_.queue_bytes/options_.producers;
        if(options_.max_payload>per_endpoint-std::min(std::size_t(65536),per_endpoint/4))
            throw std::invalid_argument("largest data request cannot fit after control reserve");
        // Offline inspection never opens a live I/O queue. A missing backend
        // must reject a live open before creating the journal directory.
        if(!options_.recovery_only){
            io_.emplace(options_.write_chunk,options_.cancel_writes);
            flusher_.emplace(options_.fault);
        }
        root_=journal_directory(std::move(root));
        owner_=journal_owner(root_/"owner.lock");
        recover();
        if(options_.recovery_only)return;
        if(unknown_tail_)throw std::runtime_error("unconfirmed tail retained; explicit offline reconciliation required");
        for(std::size_t i=0;i<options_.producers;++i)endpoints_.push_back(std::make_unique<Endpoint>(options_,accepting_,admissions_,wake_));
        accepting_.store(true);worker_=std::thread([this]{try{loop();}catch(...){failed_.store(true);accepting_.store(false);}});
    }
    ~Journal(){close();}
    Journal(const Journal&)=delete;Journal& operator=(const Journal&)=delete;
    Endpoint& endpoint(std::size_t n=0){return *endpoints_.at(n);}
    std::uint64_t durable_sequence()const{return durable_.load(std::memory_order_acquire);}
    bool failed()const{return failed_.load();}
    bool unknown_tail()const{return unknown_tail_;}
    std::optional<Position> inspect(RequestId id)const{
        if(!options_.recovery_only)throw std::logic_error("inspect requires offline recovery owner");
        auto it=index_.find(id);if(it==index_.end())return std::nullopt;return it->second;
    }
    std::vector<std::byte> read_verified(RequestId id)const{
        auto p=inspect(id);if(!p)throw std::out_of_range("no committed request");
        auto value=read_at(segment(p->segment),p->offset+header_bytes,p->size-header_bytes-trailer_bytes);
        if(hash(value)!=p->payload_hash)throw std::runtime_error("read checksum");return value;
    }
    bool close(){
        accepting_.store(false);
        while(admissions_.load())std::this_thread::yield();
        stop_.store(true);wake_.notify_all();if(worker_.joinable())worker_.join();return !failed_.load();
    }
};
} // namespace qmt::storage

#pragma once
#include "storage/format.hpp"
#if defined(__linux__)
#include <atomic>
#include <cerrno>
#include <climits>
#include <condition_variable>
#include <exception>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>

#include <fcntl.h>
#include <linux/io_uring.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

namespace qmt::storage {
class UringUnsupported : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
namespace linux_detail {
[[noreturn]] inline void failure(const char* operation,int code=errno){
    throw std::system_error(code,std::generic_category(),operation);
}
[[noreturn]] inline void unavailable(const char* operation,int code=errno){
    if(code==ENOSYS||code==EPERM||code==EACCES||code==EINVAL||code==EOPNOTSUPP)
        throw UringUnsupported(std::string(operation)+": "+std::generic_category().message(code));
    failure(operation,code);
}
inline void extent(std::uint64_t offset,std::size_t length){
    auto limit=static_cast<std::uint64_t>(std::numeric_limits<off_t>::max());
    if(offset>limit||length>limit-offset)throw std::length_error("file extent");
}
}

class Handle {
    int fd_{-1};
public:
    Handle()=default;
    explicit Handle(int fd):fd_(fd){if(fd<0)linux_detail::failure("open");}
    Handle(const Handle&)=delete;
    Handle& operator=(const Handle&)=delete;
    Handle(Handle&& other)noexcept:fd_(std::exchange(other.fd_,-1)){}
    Handle& operator=(Handle&& other)noexcept{std::swap(fd_,other.fd_);return *this;}
    ~Handle(){if(fd_>=0)::close(fd_);}
    int get()const noexcept{return fd_;}
};

inline Handle open_sync(const std::filesystem::path& path,int flags=0){
    Handle h(::open(path.c_str(),O_RDWR|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK|flags,0600));
    struct stat st{};
    if(::fstat(h.get(),&st)<0)linux_detail::failure("fstat");
    if(!S_ISREG(st.st_mode))throw std::runtime_error("expected regular storage file");
    return h;
}
inline Handle open_owner_file(const std::filesystem::path& path){
    auto owner=open_sync(path,O_CREAT);
    if(::flock(owner.get(),LOCK_EX|LOCK_NB)<0)linux_detail::failure("journal owner lock");
    return owner;
}
// Administrative initialization/recovery and the storage worker are the only
// callers of the synchronous helpers. A rejected ring never falls back to them.
inline void flush(int fd){
    while(::fsync(fd)<0)if(errno!=EINTR)linux_detail::failure("fsync");
}
inline void flush_directory(const std::filesystem::path& path){
    Handle dir(::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC|O_NOFOLLOW));
    flush(dir.get());
}
inline void sync_write(int fd,Bytes b){
    linux_detail::extent(0,b.size());
    std::size_t at=0;
    while(at<b.size()){
        const auto n=::pwrite(fd,b.data()+at,b.size()-at,static_cast<off_t>(at));
        if(n<0){if(errno==EINTR)continue;linux_detail::failure("checkpoint initialization");}
        if(!n)throw std::runtime_error("zero checkpoint write");
        at+=static_cast<std::size_t>(n);
    }
    if(::ftruncate(fd,static_cast<off_t>(at))<0)linux_detail::failure("checkpoint size");
}
inline std::vector<std::byte> read_at(const std::filesystem::path& path,std::uint64_t offset,std::size_t count){
    linux_detail::extent(offset,count);
    Handle h(::open(path.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK));
    std::vector<std::byte> bytes(count);
    std::size_t at=0;
    while(at<count){
        const auto n=::pread(h.get(),bytes.data()+at,count-at,static_cast<off_t>(offset+at));
        if(n<0){if(errno==EINTR)continue;linux_detail::failure("journal read");}
        if(!n)throw std::runtime_error("short read");
        at+=static_cast<std::size_t>(n);
    }
    return bytes;
}
struct IoWrite {
    Bytes bytes{};
    std::uint64_t offset{};
    std::size_t completed{};
    bool submitted{},done{};
};

namespace linux_detail {
class Mapping {
    void* base_{MAP_FAILED};
    std::size_t bytes_{};
public:
    Mapping()=default;
    Mapping(const Mapping&)=delete;
    Mapping& operator=(const Mapping&)=delete;
    ~Mapping(){if(base_!=MAP_FAILED)::munmap(base_,bytes_);}
    void create(int fd,std::size_t size,off_t offset){
        bytes_=size;
        base_=::mmap(nullptr,bytes_,PROT_READ|PROT_WRITE,MAP_SHARED,fd,offset);
        if(base_==MAP_FAILED)unavailable("io_uring mmap");
    }
    template<class T> T* at(std::size_t offset,std::size_t count=1)const{
        if(offset>bytes_||count>(bytes_-offset)/sizeof(T)||offset%alignof(T))
            throw std::runtime_error("unexpected ring layout");
        return reinterpret_cast<T*>(static_cast<std::byte*>(base_)+offset);
    }
};

// The Journal worker and the flusher each own a separate, ordinary ring.
// No SQPOLL, deferred task work or fixed buffers. At most 64 writes plus
// 64 cancel requests can exist before the owner consumes the CQEs.
class Ring {
    using U32=std::uint32_t;
    static_assert(std::atomic_ref<U32>::is_always_lock_free);
    Handle fd_;
    Mapping sq_,cq_,entries_;
    U32 *sq_head_{},*sq_tail_{},*sq_index_{},*cq_head_{},*cq_tail_{};
    U32 sq_mask_{},cq_mask_{};
    io_uring_sqe* sqes_{};
    io_uring_cqe* cqes_{};
    unsigned pending_{};
    bool bad_{};
    static U32 load(U32* p){return std::atomic_ref<U32>(*p).load(std::memory_order_acquire);}
    static void publish(U32* p,U32 n){std::atomic_ref<U32>(*p).store(n,std::memory_order_release);}
    void probe(){
        alignas(io_uring_probe) std::array<std::byte,sizeof(io_uring_probe)+256*sizeof(io_uring_probe_op)> data{};
        auto* p=reinterpret_cast<io_uring_probe*>(data.data());
        if(::syscall(SYS_io_uring_register,fd_.get(),IORING_REGISTER_PROBE,p,256u)<0)
            unavailable("io_uring opcode probe");
        for(auto opcode:{IORING_OP_WRITE,IORING_OP_FSYNC,IORING_OP_ASYNC_CANCEL}){
            if(opcode>=p->ops_len||p->ops[opcode].op!=opcode||!(p->ops[opcode].flags&IO_URING_OP_SUPPORTED))
                throw UringUnsupported("io_uring lacks write, fsync or async cancel");
        }
    }
    bool pop(io_uring_cqe& out)noexcept{
        const auto head=load(cq_head_);
        if(head==load(cq_tail_))return false;
        out=cqes_[head&cq_mask_];
        publish(cq_head_,head+1);
        --pending_;
        return true;
    }
public:
    Ring(){
        io_uring_params p{};
        const auto fd=::syscall(SYS_io_uring_setup,128u,&p);
        if(fd<0)unavailable("io_uring_setup");
        fd_=Handle(static_cast<int>(fd));
        probe();
        if(p.sq_entries<128||p.cq_entries<128)throw UringUnsupported("io_uring capacity");
        const auto sq_size=p.sq_off.array+p.sq_entries*sizeof(U32);
        const auto cq_size=p.cq_off.cqes+p.cq_entries*sizeof(io_uring_cqe);
        const bool single=(p.features&IORING_FEAT_SINGLE_MMAP)!=0;
        sq_.create(fd_.get(),single?std::max(sq_size,cq_size):sq_size,IORING_OFF_SQ_RING);
        if(!single)cq_.create(fd_.get(),cq_size,IORING_OFF_CQ_RING);
        auto& completion=single?sq_:cq_;
        entries_.create(fd_.get(),p.sq_entries*sizeof(io_uring_sqe),IORING_OFF_SQES);
        sqes_=entries_.at<io_uring_sqe>(0,p.sq_entries);
        sq_head_=sq_.at<U32>(p.sq_off.head);
        sq_tail_=sq_.at<U32>(p.sq_off.tail);
        sq_index_=sq_.at<U32>(p.sq_off.array,p.sq_entries);
        sq_mask_=*sq_.at<U32>(p.sq_off.ring_mask);
        cq_head_=completion.at<U32>(p.cq_off.head);
        cq_tail_=completion.at<U32>(p.cq_off.tail);
        cq_mask_=*completion.at<U32>(p.cq_off.ring_mask);
        cqes_=completion.at<io_uring_cqe>(p.cq_off.cqes,p.cq_entries);
        if(sq_mask_+1!=p.sq_entries||cq_mask_+1!=p.cq_entries)
            throw std::runtime_error("invalid io_uring masks");
    }
    unsigned pending()const noexcept{return pending_;}
    template<class Prepare> void submit(unsigned count,Prepare prepare){
        if(bad_||count>64||pending_+count>128)throw std::logic_error("io_uring admission");
        const auto tail=load(sq_tail_);
        if(tail-load(sq_head_)+count>sq_mask_+1)throw std::logic_error("io_uring SQ bound");
        for(unsigned i=0;i<count;++i){
            const auto slot=(tail+i)&sq_mask_;
            auto& entry=sqes_[slot];
            std::memset(&entry,0,sizeof(entry));
            prepare(entry,i);
            sq_index_[slot]=slot;
        }
        publish(sq_tail_,tail+count);
        while(count){
            const auto n=::syscall(SYS_io_uring_enter,fd_.get(),count,0u,0u,nullptr,0u);
            if(n<0&&errno==EINTR)continue;
            if(n<=0||static_cast<unsigned long>(n)>count){
                bad_=true;
                failure("io_uring submit",n<0?errno:EIO);
            }
            count-=static_cast<unsigned>(n);
            pending_+=static_cast<unsigned>(n);
        }
    }
    io_uring_cqe wait(){
        if(!pending_)throw std::logic_error("unexpected empty CQ");
        io_uring_cqe out{};
        while(!pop(out)){
            if(::syscall(SYS_io_uring_enter,fd_.get(),0u,1u,IORING_ENTER_GETEVENTS,nullptr,0u)<0&&errno!=EINTR)
                failure("io_uring completion wait");
        }
        return out;
    }
    // Do not return ownership of submitted buffers on an error or after a
    // cancel CQE alone. The original write still has its own terminal CQE.
    void drain()noexcept{
        bad_=true;
        io_uring_cqe ignored{};
        while(pending_){
            if(pop(ignored))continue;
            pollfd pfd{fd_.get(),POLLIN,0};
            ::poll(&pfd,1,100);
        }
    }
};
} // namespace linux_detail

class LinuxIo {
    static constexpr std::uint64_t cancel_bit=std::uint64_t{1}<<63;
    std::unique_ptr<linux_detail::Ring> ring_;
    std::size_t max_write_;
    bool cancel_after_submit_;
    std::uint64_t sequence_{};
    linux_detail::Ring& ring(){
        if(!ring_)throw std::logic_error("offline journal has no submission ring");
        return *ring_;
    }
    std::uint64_t reserve(unsigned n){
        if(sequence_>=cancel_bit-n)throw std::overflow_error("io_uring token exhaustion");
        auto first=sequence_+1;
        sequence_+=n;
        return first;
    }
public:
    explicit LinuxIo(std::size_t max_write=ULONG_MAX,bool cancel_after_submit=false,bool enabled=true)
        :max_write_(std::min<std::size_t>(max_write,1u<<30)),cancel_after_submit_(cancel_after_submit){
        if(!max_write_)throw std::invalid_argument("write chunk");
        if(enabled)ring_=std::make_unique<linux_detail::Ring>();
    }
    Handle open(const std::filesystem::path& path,std::uint64_t size){
        ring();
        if(!size||size>static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()))
            throw std::length_error("segment extent");
        auto file=open_sync(path,O_CREAT);
        // Refuse unavailable native preallocation instead of emulating a
        // disk reservation by synchronous zero writes or sparse extension.
        while(::fallocate(file.get(),0,0,static_cast<off_t>(size))<0){
            if(errno==EINTR)continue;
            linux_detail::unavailable("segment fallocate");
        }
        return file;
    }
    void write_all(int fd,std::span<IoWrite> ops){
        auto& q=ring();
        if(ops.size()>64)throw std::length_error("Journal batch exceeds 64");
        for(const auto& op:ops){
            if(op.bytes.empty()||op.submitted||op.done||op.completed)
                throw std::invalid_argument("invalid write operation");
            linux_detail::extent(op.offset,op.bytes.size());
        }
        std::array<IoWrite*,64> active{};
        std::array<unsigned,64> lengths{};
        for(;;){
            unsigned count=0;
            for(auto& op:ops)if(!op.done){
                active[count]=&op;
                lengths[count]=static_cast<unsigned>(std::min(max_write_,op.bytes.size()-op.completed));
                ++count;
            }
            if(!count)return;
            auto first=reserve(count);
            try{
                q.submit(count,[&](io_uring_sqe& sqe,unsigned i){
                    auto& op=*active[i];
                    sqe.opcode=IORING_OP_WRITE;
                    sqe.fd=fd;
                    sqe.off=op.offset+op.completed;
                    sqe.addr=reinterpret_cast<std::uintptr_t>(op.bytes.data()+op.completed);
                    sqe.len=lengths[i];
                    sqe.user_data=first+i;
                    op.submitted=true;
                });
                std::array<bool,64> cancelled{};
                if(cancel_after_submit_)q.submit(count,[&](io_uring_sqe& sqe,unsigned i){
                    sqe.opcode=IORING_OP_ASYNC_CANCEL;
                    sqe.fd=-1;
                    sqe.addr=first+i;
                    sqe.user_data=cancel_bit|(first+i);
                });
                while(q.pending()){
                    const auto c=q.wait();
                    const auto tag=c.user_data&~cancel_bit;
                    if(tag<first||tag>=first+count)throw std::runtime_error("stale io_uring completion");
                    const auto i=static_cast<unsigned>(tag-first);
                    if(c.user_data&cancel_bit){
                        // The target can finish or start running before cancellation.
                        if(!cancel_after_submit_||cancelled[i])throw std::runtime_error("unexpected cancel CQE");
                        cancelled[i]=true;
                        if(c.res!=0&&c.res!=-ENOENT&&c.res!=-EALREADY)
                            linux_detail::failure("io_uring cancel",c.res<0?-c.res:EIO);
                        continue;
                    }
                    auto& op=*active[i];
                    if(!op.submitted)throw std::runtime_error("duplicate io_uring completion");
                    op.submitted=false;
                    if(cancel_after_submit_&&c.res==-ECANCELED)continue;
                    if(c.res<=0||static_cast<unsigned>(c.res)>lengths[i])
                        linux_detail::failure("io_uring write",c.res<0?-c.res:EIO);
                    op.completed+=static_cast<unsigned>(c.res);
                    op.done=op.completed==op.bytes.size();
                }
                for(unsigned i=0;i<count;++i)if(active[i]->submitted||cancelled[i]!=cancel_after_submit_)
                    throw std::runtime_error("missing io_uring completion");
                if(cancel_after_submit_)throw std::runtime_error("write cancelled; persistence unknown");
                // Only a fully drained wave can resubmit the unwritten suffix.
            }catch(...){
                q.drain();
                for(auto& op:ops)op.submitted=false;
                throw;
            }
        }
    }
    void sync(int fd){
        auto& q=ring();
        const auto token=reserve(1);
        try{
            q.submit(1,[&](io_uring_sqe& sqe,unsigned){
                sqe.opcode=IORING_OP_FSYNC;
                sqe.fd=fd;
                sqe.user_data=token;
            });
            const auto result=q.wait();
            if(result.user_data!=token)throw std::runtime_error("incorrect fsync receipt");
            if(result.res!=0)linux_detail::failure("io_uring fsync",result.res<0?-result.res:EIO);
        }catch(...){q.drain();throw;}
    }
};

// The storage worker has already consumed every data-write CQE before
// handing off this segment. The flusher owns a different submission ring.
class Flusher {
    LinuxIo io_;
    std::function<void(const char*)> fault_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool stop_{},pending_{},done_{};
    int data_{-1};
    std::filesystem::path checkpoint_;
    std::array<std::byte,checkpoint_bytes> bytes_{};
    std::exception_ptr error_;
    std::thread thread_;
    void barrier(){
        const auto dir=checkpoint_.parent_path();
        io_.sync(data_);
        fault_("after_data_flush");
        flush_directory(dir);
        fault_("after_data_dir_flush");
        auto target=open_sync(checkpoint_,O_CREAT);
        fault_("before_checkpoint_write");
        IoWrite op{};
        op.bytes=bytes_;
        io_.write_all(target.get(),std::span<IoWrite>(&op,1));
        fault_("after_checkpoint_write");
        io_.sync(target.get());
        fault_("after_checkpoint_file_flush");
        flush_directory(dir);
        fault_("after_checkpoint_flush");
    }
    void loop(){
        std::unique_lock lock(mutex_);
        for(;;){
            cv_.wait(lock,[&]{return stop_||pending_;});
            if(stop_)return;
            lock.unlock();
            std::exception_ptr error;
            try{barrier();}catch(...){error=std::current_exception();}
            lock.lock();
            error_=error;
            pending_=false;
            done_=true;
            cv_.notify_all();
        }
    }
public:
    explicit Flusher(std::function<void(const char*)> fault,bool enabled=true)
        :io_(ULONG_MAX,false,enabled),fault_(std::move(fault)){
        if(enabled)thread_=std::thread([this]{loop();});
    }
    ~Flusher(){
        if(!thread_.joinable())return;
        {std::lock_guard lock(mutex_);stop_=true;cv_.notify_all();}
        thread_.join();
    }
    void commit(int data,const std::filesystem::path& path,const std::array<std::byte,checkpoint_bytes>& bytes){
        std::unique_lock lock(mutex_);
        if(!thread_.joinable()||pending_||done_)throw std::logic_error("invalid durability handoff");
        data_=data;
        checkpoint_=path;
        bytes_=bytes;
        pending_=true;
        cv_.notify_all();
        cv_.wait(lock,[&]{return done_;});
        done_=false;
        if(error_)std::rethrow_exception(error_);
    }
};
} // namespace qmt::storage
#endif

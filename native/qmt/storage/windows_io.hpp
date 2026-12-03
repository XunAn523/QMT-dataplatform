#pragma once
#include "storage/format.hpp"
#include <filesystem>
#include <functional>
#include <condition_variable>
#include <mutex>
#include <thread>
#ifdef _WIN32
namespace qmt::storage {
class Handle {
    HANDLE h_{INVALID_HANDLE_VALUE};
public:
    Handle()=default;
    explicit Handle(HANDLE h):h_(h){if(h_==INVALID_HANDLE_VALUE||h_==nullptr)throw std::runtime_error("Windows file/port open failed");}
    ~Handle(){if(h_!=INVALID_HANDLE_VALUE&&h_!=nullptr)CloseHandle(h_);}
    Handle(const Handle&)=delete;Handle& operator=(const Handle&)=delete;
    Handle(Handle&& other)noexcept:h_(std::exchange(other.h_,INVALID_HANDLE_VALUE)){}
    Handle& operator=(Handle&& other)noexcept{std::swap(h_,other.h_);return *this;}
    HANDLE get()const{return h_;}
};
inline Handle open_sync(const std::filesystem::path& p,DWORD disposition=OPEN_EXISTING){
    return Handle(CreateFileW(p.c_str(),GENERIC_READ|GENERIC_WRITE,FILE_SHARE_READ|FILE_SHARE_WRITE,nullptr,disposition,FILE_ATTRIBUTE_NORMAL,nullptr));
}
inline void sync_write(HANDLE h,Bytes b){
    LARGE_INTEGER pos{};if(!SetFilePointerEx(h,pos,nullptr,FILE_BEGIN))throw std::runtime_error("seek failed");
    std::size_t at=0;while(at<b.size()){
        DWORD n=0;if(!WriteFile(h,b.data()+at,static_cast<DWORD>(b.size()-at),&n,nullptr)||!n)throw std::runtime_error("write failed");at+=n;
    }
    if(!SetEndOfFile(h))throw std::runtime_error("truncate failed");
}
inline void flush(HANDLE h){if(!FlushFileBuffers(h))throw std::runtime_error("flush failed");}
inline std::vector<std::byte> read_at(const std::filesystem::path& p,std::uint64_t offset,std::size_t count){
    Handle h(CreateFileW(p.c_str(),GENERIC_READ,FILE_SHARE_READ|FILE_SHARE_WRITE,nullptr,OPEN_EXISTING,FILE_ATTRIBUTE_NORMAL,nullptr));
    LARGE_INTEGER pos;pos.QuadPart=static_cast<LONGLONG>(offset);
    if(!SetFilePointerEx(h.get(),pos,nullptr,FILE_BEGIN))throw std::runtime_error("read seek");
    std::vector<std::byte> data(count);std::size_t at=0;
    while(at<count){DWORD n=0;if(!ReadFile(h.get(),data.data()+at,static_cast<DWORD>(count-at),&n,nullptr)||!n)throw std::runtime_error("short read");at+=n;}
    return data;
}
struct IoWrite {
    OVERLAPPED overlapped{};
    Bytes bytes{};std::uint64_t offset{};std::size_t completed{};
    bool submitted{},done{};
};
class WindowsIo {
    Handle port_{CreateIoCompletionPort(INVALID_HANDLE_VALUE,nullptr,0,1)};
    std::size_t max_write_{};
    bool cancel_after_submit_{};
public:
    explicit WindowsIo(std::size_t max_write=ULONG_MAX,bool cancel_after_submit=false)
        :max_write_(max_write),cancel_after_submit_(cancel_after_submit){if(!max_write_)throw std::invalid_argument("write chunk");}
    Handle open(const std::filesystem::path& p,std::uint64_t size){
        Handle h(CreateFileW(p.c_str(),GENERIC_READ|GENERIC_WRITE,FILE_SHARE_READ|FILE_SHARE_WRITE,nullptr,OPEN_ALWAYS,
                            FILE_FLAG_OVERLAPPED|FILE_FLAG_SEQUENTIAL_SCAN,nullptr));
        LARGE_INTEGER pos;pos.QuadPart=static_cast<LONGLONG>(size);
        if(!SetFilePointerEx(h.get(),pos,nullptr,FILE_BEGIN)||!SetEndOfFile(h.get()))throw std::runtime_error("preallocation failed");
        if(!CreateIoCompletionPort(h.get(),port_.get(),1,1))throw std::runtime_error("IOCP association");
        return h;
    }
    void submit(HANDLE h,IoWrite& op){
        auto off=op.offset+op.completed;op.overlapped={};op.overlapped.Offset=static_cast<DWORD>(off);
        op.overlapped.OffsetHigh=static_cast<DWORD>(off>>32);
        auto count=static_cast<DWORD>(std::min(max_write_,op.bytes.size()-op.completed));
        DWORD immediate=0;
        const auto ok=WriteFile(h,op.bytes.data()+op.completed,count,&immediate,&op.overlapped);
        if(!ok&&GetLastError()!=ERROR_IO_PENDING)throw std::runtime_error("overlapped write submit");
        // A synchronous success still posts an IOCP packet. Never count it twice.
        op.submitted=true;
    }
    void write_all(HANDLE h,std::span<IoWrite> ops){
        std::size_t pending=0;bool error=false;
        try{for(auto& op:ops){submit(h,op);++pending;}}catch(...){error=true;}
        if(cancel_after_submit_)error=true; // Verification exercises CancelIoEx plus completion draining.
        if(error)CancelIoEx(h,nullptr);
        while(pending){
            DWORD bytes=0;ULONG_PTR key=0;OVERLAPPED* ov=nullptr;
            const auto ok=GetQueuedCompletionStatus(port_.get(),&bytes,&key,&ov,INFINITE);
            if(!ov){error=true;CancelIoEx(h,nullptr);continue;}
            IoWrite* found=nullptr;for(auto& op:ops)if(&op.overlapped==ov){found=&op;break;}
            if(!found||!found->submitted||found->done){error=true;CancelIoEx(h,nullptr);continue;}
            auto& op=*found;op.submitted=false;--pending;
            if(!ok||!bytes||bytes>op.bytes.size()-op.completed){error=true;CancelIoEx(h,nullptr);continue;}
            op.completed+=bytes;
            if(op.completed==op.bytes.size())op.done=true;
            else if(!error){try{submit(h,op);++pending;}catch(...){error=true;CancelIoEx(h,nullptr);}}
        }
        if(error||std::any_of(ops.begin(),ops.end(),[](auto& op){return !op.done;}))throw std::runtime_error("overlapped write completion");
    }
};

// Only this dedicated worker invokes blocking durability operations. The
// submitting storage worker may wait; application endpoints never wait here.
class Flusher {
    std::mutex mutex_;std::condition_variable cv_;std::thread thread_;
    bool stop_{},pending_{},done_{},ok_{};
    HANDLE data_{INVALID_HANDLE_VALUE};std::filesystem::path checkpoint_;
    std::array<std::byte,checkpoint_bytes> bytes_{};
    std::function<void(const char*)> fault_;
    void loop(){
        for(;;){
            std::unique_lock lock(mutex_);cv_.wait(lock,[&]{return stop_||pending_;});if(stop_)return;
            lock.unlock();bool ok=false;
            try{
                flush(data_);fault_("after_data_flush");
                auto target=open_sync(checkpoint_,OPEN_ALWAYS);
                fault_("before_checkpoint_write");sync_write(target.get(),bytes_);fault_("after_checkpoint_write");
                flush(target.get());fault_("after_checkpoint_flush");ok=true;
            }catch(...){ok=false;}
            lock.lock();ok_=ok;pending_=false;done_=true;cv_.notify_all();
        }
    }
public:
    explicit Flusher(std::function<void(const char*)> fault):fault_(std::move(fault)){thread_=std::thread([this]{loop();});}
    ~Flusher(){{std::lock_guard lock(mutex_);stop_=true;cv_.notify_all();}thread_.join();}
    void commit(HANDLE data,const std::filesystem::path& path,const std::array<std::byte,checkpoint_bytes>& bytes){
        std::unique_lock lock(mutex_);data_=data;checkpoint_=path;bytes_=bytes;done_=false;pending_=true;cv_.notify_all();
        cv_.wait(lock,[&]{return done_;});if(!ok_)throw std::runtime_error("durability barrier failed");
    }
};
} // namespace qmt::storage
#endif

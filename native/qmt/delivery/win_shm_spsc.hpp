#pragma once
#include "contracts/book_frame.hpp"
#include "delivery/clock.hpp"
#include "delivery/trace.hpp"
#include <optional>
#include <utility>
#include <string>
#include <atomic>
#ifdef _WIN32
namespace qmt::delivery {
class WinShmSpsc {
    HANDLE mapping_{};
    std::byte* memory_{};
    std::size_t mapped_{},count_{},capacity_{},reserve_{},arena_size_{},arena_at_{};
    bool producer_{},leased_{};
    void (*fault_hook_)(const char*){};
    std::atomic<DWORD> thread_{0};
    std::uint64_t written_{},written_bytes_{};
    static constexpr std::size_t header=4096,descriptor_bytes=32;
    static constexpr std::size_t write_count=64,read_count=128,read_bytes=256,status=320,producer_pid=384,consumer_pid=448;
    volatile LONG64* atom(std::size_t at)const{return reinterpret_cast<volatile LONG64*>(memory_+at);}
    std::uint64_t load(std::size_t at)const{return std::bit_cast<std::uint64_t>(InterlockedCompareExchange64(atom(at),0,0));}
    void store(std::size_t at,std::uint64_t n){InterlockedExchange64(atom(at),std::bit_cast<LONG64>(n));}
    std::span<std::byte> bytes()const{return {memory_,mapped_};}
    void own(){auto id=GetCurrentThreadId(),zero=DWORD(0);thread_.compare_exchange_strong(zero,id,std::memory_order_relaxed);if(thread_.load(std::memory_order_relaxed)!=id)throw std::logic_error("shared endpoint owner changed");}
    static std::wstring wide(const std::string& name){
        if(name.empty()||name.size()>180||name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_")!=std::string::npos)
            throw std::invalid_argument("shared channel name");
        return L"Local\\"+std::wstring(name.begin(),name.end());
    }
    static std::size_t allocation(std::size_t capacity,std::size_t slot,std::size_t reserve){
        if(!capacity||capacity>1048576||!reserve||reserve>65536||slot<fixed_bytes||slot>max_frame_bytes)
            throw std::invalid_argument("shared channel capacity");
        auto count=capacity+reserve;
        if(count>(SIZE_MAX-header-max_frame_bytes)/(slot+descriptor_bytes))throw std::length_error("shared allocation overflow");
        return header+count*descriptor_bytes+count*slot+max_frame_bytes;
    }
    void dispose()noexcept{if(memory_)UnmapViewOfFile(memory_);if(mapping_)CloseHandle(mapping_);memory_=nullptr;mapping_=nullptr;}
public:
    class Lease {
        WinShmSpsc* owner_;
        BookView view_;
        std::uint64_t next_,end_;
    public:
        Lease(WinShmSpsc* owner,BookView view,std::uint64_t next,std::uint64_t end):owner_(owner),view_(view),next_(next),end_(end){}
        Lease(const Lease&)=delete;Lease& operator=(const Lease&)=delete;
        Lease(Lease&& other)noexcept:owner_(std::exchange(other.owner_,nullptr)),view_(other.view_),next_(other.next_),end_(other.end_){}
        ~Lease(){release();}
        const BookView& view()const{if(!owner_)throw std::logic_error("released shared lease");return view_;}
        void release()noexcept{if(owner_){owner_->store(read_bytes,end_);owner_->store(read_count,next_);owner_->leased_=false;owner_=nullptr;}}
    };
    WinShmSpsc(const std::string& name,bool producer,std::size_t capacity=1024,std::size_t slot=4096,std::size_t reserve=8,void* address=nullptr)
        :producer_(producer) {
        static_assert(sizeof(void*)==8,"Windows x64 is required");
        auto key=wide(name);
        try{
            if(producer){
                mapped_=allocation(capacity,slot,reserve);
                mapping_=CreateFileMappingW(INVALID_HANDLE_VALUE,nullptr,PAGE_READWRITE,static_cast<DWORD>(std::uint64_t(mapped_)>>32),static_cast<DWORD>(mapped_),key.c_str());
                auto error=GetLastError();
                if(!mapping_||error==ERROR_ALREADY_EXISTS)throw std::runtime_error("shared mapping creation failed or name already exists");
            }else{
                mapping_=OpenFileMappingW(FILE_MAP_ALL_ACCESS,FALSE,key.c_str());
                if(!mapping_)throw std::runtime_error("shared mapping unavailable");
            }
            memory_=static_cast<std::byte*>(MapViewOfFileEx(mapping_,FILE_MAP_ALL_ACCESS,0,0,0,address));
            if(!memory_)throw std::runtime_error("shared mapping view failed");
            MEMORY_BASIC_INFORMATION info{};
            if(!VirtualQuery(memory_,&info,sizeof(info)))throw std::runtime_error("shared mapping extent failed");
            if(producer){
                if(info.RegionSize<mapped_)throw std::runtime_error("shared extent truncated");
                capacity_=capacity;reserve_=reserve;count_=capacity+reserve;arena_at_=header+count_*descriptor_bytes;
                arena_size_=mapped_-arena_at_;
                // Commit/touch all pages before readiness or timed data transfer.
                std::memset(memory_,0,mapped_);
                std::memcpy(memory_,"QSM1",4);
                put(bytes(),4,std::uint32_t(1));put(bytes(),8,std::uint64_t(mapped_));
                put(bytes(),16,std::uint64_t(capacity_));put(bytes(),24,std::uint64_t(reserve_));
                put(bytes(),32,std::uint64_t(arena_at_));put(bytes(),40,std::uint64_t(arena_size_));
                store(producer_pid,GetCurrentProcessId());store(status,1);
            }else{
                mapped_=info.RegionSize;
                auto deadline=ticks()+frequency()*5;
                while(load(status)==0){if(ticks()>deadline)throw std::runtime_error("shared initialization timeout");Sleep(1);}
                if(load(status)!=1||std::memcmp(memory_,"QSM1",4)||get<std::uint32_t>(bytes(),4)!=1)throw std::runtime_error("shared ABI/state mismatch");
                auto declared=get<std::uint64_t>(bytes(),8);
                if(declared<header||declared>mapped_)throw std::runtime_error("shared extent mismatch");
                mapped_=static_cast<std::size_t>(declared);
                capacity_=static_cast<std::size_t>(get<std::uint64_t>(bytes(),16));reserve_=static_cast<std::size_t>(get<std::uint64_t>(bytes(),24));
                if(!capacity_||capacity_>1048576||!reserve_||reserve_>65536)throw std::runtime_error("shared counts");
                count_=capacity_+reserve_;arena_at_=static_cast<std::size_t>(get<std::uint64_t>(bytes(),32));arena_size_=static_cast<std::size_t>(get<std::uint64_t>(bytes(),40));
                if(arena_at_!=header+count_*descriptor_bytes||arena_at_>mapped_||arena_size_!=mapped_-arena_at_||arena_size_<max_frame_bytes)throw std::runtime_error("shared layout");
                if(InterlockedCompareExchange64(atom(consumer_pid),GetCurrentProcessId(),0)!=0)throw std::runtime_error("shared consumer already claimed");
            }
        }catch(...){dispose();throw;}
    }
    WinShmSpsc(const WinShmSpsc&)=delete;WinShmSpsc& operator=(const WinShmSpsc&)=delete;
    ~WinShmSpsc(){dispose();}
    void set_fault_hook(void (*hook)(const char*)){fault_hook_=hook;}
    bool consumer_attached()const{return load(consumer_pid)!=0;}
    std::uint64_t address()const{return reinterpret_cast<std::uint64_t>(memory_);}
    std::uint64_t peer_pid()const{return load(producer_?consumer_pid:producer_pid);}
    bool aborted()const{return load(status)==3;}
    void abort()noexcept{store(status,3);}
    bool try_push(std::span<const std::byte> frame,bool control=false,QueueTrace* trace=nullptr){
        own();if(!producer_)throw std::logic_error("shared consumer cannot write");
        auto state=load(status);if(state==3)throw std::runtime_error("shared stream revoked");if(state!=1)return false;
        if(frame.size()<fixed_bytes||frame.size()>max_frame_bytes)throw std::length_error("shared frame size");
        auto consumed=load(read_count);if(consumed>written_)throw std::runtime_error("shared read cursor invalid");
        if(written_-consumed>=(control?count_:capacity_))return false;
        auto offset=written_bytes_%arena_size_;auto pad=offset+frame.size()>arena_size_?arena_size_-offset:0;
        if(written_==UINT64_MAX||written_bytes_>UINT64_MAX-pad-frame.size())throw std::overflow_error("shared sequence exhausted");
        auto end=written_bytes_+pad+frame.size(),read=load(read_bytes);
        if(read>written_bytes_)throw std::runtime_error("shared byte cursor invalid");
        if(end-read>arena_size_)return false;
        auto begin=(written_bytes_+pad)%arena_size_;
        std::memcpy(memory_+arena_at_+begin,frame.data(),frame.size());
        if(trace)trace->copied=ticks();
        if(fault_hook_)fault_hook_("payload_written");
        auto desc=header+(written_%count_)*descriptor_bytes;
        put(bytes(),desc,begin);put(bytes(),desc+8,end);put(bytes(),desc+16,std::uint64_t(frame.size()));
        written_bytes_=end;if(trace)trace->commit_begin=ticks();store(write_count,++written_);
        if(trace)trace->commit_end=ticks();if(fault_hook_)fault_hook_("published");return true;
    }
    std::optional<Lease> try_acquire(std::uint64_t* observed=nullptr){
        own();if(producer_)throw std::logic_error("shared producer cannot read");
        if(leased_)throw std::logic_error("nested shared lease");
        auto state=load(status);if(state==3)throw std::runtime_error("shared stream revoked");
        if(state!=1&&state!=2)throw std::runtime_error("shared stream state invalid");
        auto read=load(read_count),write=load(write_count);
        if(write<read||write-read>count_)throw std::runtime_error("shared descriptor cursor invalid");
        if(read==write)return std::nullopt;
        if(observed)*observed=ticks();
        auto desc=header+(read%count_)*descriptor_bytes;
        auto begin=get<std::uint64_t>(bytes(),desc),end=get<std::uint64_t>(bytes(),desc+8),size=get<std::uint64_t>(bytes(),desc+16);
        auto prior=load(read_bytes);
        if(size<fixed_bytes||size>max_frame_bytes||begin>arena_size_||size>arena_size_-begin||end<prior||end-prior>arena_size_||end<size||(end-size)%arena_size_!=begin)
            throw std::runtime_error("shared descriptor bounds");
        BookView view(std::span<const std::byte>(memory_+arena_at_+begin,static_cast<std::size_t>(size)));
        leased_=true;return Lease(this,view,read+1,end);
    }
    bool try_copy(std::span<std::byte> destination,std::size_t& size){
        own();if(producer_||leased_)throw std::logic_error("shared copy owner or nested lease");
        auto read=load(read_count);
        if(read!=load(write_count)){
            auto desc=header+(read%count_)*descriptor_bytes;
            if(get<std::uint64_t>(bytes(),desc+16)>destination.size())throw std::length_error("shared consumer copy capacity");
        }
        auto lease=try_acquire();if(!lease)return false;auto data=lease->view().bytes();
        std::memcpy(destination.data(),data.data(),data.size());size=data.size();return true;
    }
    void close(){own();if(!producer_)throw std::logic_error("shared close owner");if(!aborted())store(status,2);}
    bool drained()const{return load(status)==2&&load(read_count)==load(write_count);}
};
} // namespace qmt::delivery
#endif


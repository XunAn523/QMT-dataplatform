#pragma once
#include "delivery/clock.hpp"
#include <stdexcept>
#include <string>

namespace qmt::delivery {
// Terminal revocation is a separate atomic signal: no queued Book can restore readiness.
// Cross-process release/acquire is provided by Windows Interlocked, not std::atomic.
class SourceGate {
    HANDLE mapping_{};
    HANDLE owner_{};
    std::byte* memory_{};
    volatile LONG64* word(std::size_t offset)const{return reinterpret_cast<volatile LONG64*>(memory_+offset);}
public:
    SourceGate(const std::string& name,bool create) {
        if(name.empty()||name.size()>180||name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_")!=std::string::npos)
            throw std::invalid_argument("source gate name");
        auto key=L"Local\\"+std::wstring(name.begin(),name.end());
        if(create){
            mapping_=CreateFileMappingW(INVALID_HANDLE_VALUE,nullptr,PAGE_READWRITE,0,4096,key.c_str());
            if(GetLastError()==ERROR_ALREADY_EXISTS){if(mapping_)CloseHandle(mapping_);throw std::runtime_error("source gate name already exists");}
        }else mapping_=OpenFileMappingW(FILE_MAP_ALL_ACCESS,FALSE,key.c_str());
        if(!mapping_)throw std::runtime_error("source gate unavailable");
        memory_=static_cast<std::byte*>(MapViewOfFile(mapping_,FILE_MAP_ALL_ACCESS,0,0,4096));
        if(!memory_){CloseHandle(mapping_);throw std::runtime_error("source gate mapping failed");}
        if(create){std::memset(memory_,0,4096);InterlockedExchange64(word(128),GetCurrentProcessId());InterlockedExchange64(word(64),0x51475431);}
        else if(InterlockedCompareExchange64(word(64),0,0)!=0x51475431){UnmapViewOfFile(memory_);CloseHandle(mapping_);throw std::runtime_error("source gate ABI");}
        if(!create){owner_=OpenProcess(SYNCHRONIZE,FALSE,static_cast<DWORD>(InterlockedCompareExchange64(word(128),0,0)));
            if(!owner_){UnmapViewOfFile(memory_);CloseHandle(mapping_);throw std::runtime_error("source owner unavailable");}}
    }
    ~SourceGate(){if(owner_)CloseHandle(owner_);UnmapViewOfFile(memory_);CloseHandle(mapping_);}
    SourceGate(const SourceGate&)=delete;SourceGate& operator=(const SourceGate&)=delete;
    unsigned state()const noexcept{return static_cast<unsigned>(InterlockedCompareExchange64(word(0),0,0));}
    bool owner_alive()const noexcept{return !owner_||WaitForSingleObject(owner_,0)==WAIT_TIMEOUT;}
    void ready(){auto old=InterlockedCompareExchange64(word(0),1,0);if(old!=0&&old!=1)throw std::runtime_error("revoked source cannot reopen");}
    void revoke()noexcept{InterlockedExchange64(word(0),2);}
};
}

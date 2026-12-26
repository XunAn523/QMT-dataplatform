#pragma once
#include <atomic>
#include <climits>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <thread>
#include <condition_variable>
#include <mutex>
#ifdef _WIN32
#include "storage/windows_io.hpp"
#elif defined(__linux__)
#include "storage/linux_io.hpp"
#else
#error "QMT storage requires Windows IOCP or Linux io_uring"
#endif

namespace qmt::storage {
// The shared journal owns framing, sequence, admission, quota and ACK policy.
// No application endpoint invokes these filesystem helpers.
#ifdef _WIN32
using JournalIo=WindowsIo;
inline constexpr const char* storage_backend="windows_iocp";
inline bool unopened(const Handle& handle){return handle.get()==INVALID_HANDLE_VALUE;}
inline Handle journal_owner(const std::filesystem::path& path){
    return Handle(CreateFileW(path.c_str(),GENERIC_READ|GENERIC_WRITE,FILE_SHARE_READ,
        nullptr,OPEN_ALWAYS,FILE_ATTRIBUTE_NORMAL,nullptr));
}
inline Handle create_slot(const std::filesystem::path& path){return open_sync(path,CREATE_NEW);}
inline void sync_entries(const std::filesystem::path&){ /* IOCP keeps the original FlushFileBuffers contract. */ }
#else
using JournalIo=LinuxIo;
inline constexpr const char* storage_backend="linux_io_uring";
inline bool unopened(const Handle& handle){return handle.get()<0;}
inline Handle journal_owner(const std::filesystem::path& path){return open_owner_file(path);}
inline Handle create_slot(const std::filesystem::path& path){return open_sync(path,O_CREAT|O_EXCL);}
inline void sync_entries(const std::filesystem::path& directory){flush_directory(directory);}
#endif

inline std::filesystem::path journal_directory(std::filesystem::path root){
    namespace fs=std::filesystem;
    root=fs::absolute(root).lexically_normal();
#ifdef _WIN32
    for(auto p=root;!p.empty();){
        auto attrs=GetFileAttributesW(p.c_str());
        if(attrs!=INVALID_FILE_ATTRIBUTES&&(attrs&FILE_ATTRIBUTE_REPARSE_POINT))
            throw std::invalid_argument("storage reparse path rejected");
        auto parent=p.parent_path();if(parent==p)break;p=parent;
    }
    fs::create_directories(root);
#else
    // Persist the parent entry of every new directory before using its children.
    // O_NOFOLLOW on the individual files also rejects symbolic link leaves.
    auto dir=root.root_path();
    for(const auto& part:root.relative_path()){
        if(part.empty())continue;
        auto child=dir/part;
        if(fs::is_symlink(fs::symlink_status(child)))
            throw std::invalid_argument("storage symlink rejected");
        if(fs::create_directory(child))sync_entries(dir);
        if(!fs::is_directory(fs::symlink_status(child)))
            throw std::invalid_argument("invalid storage directory");
        dir=child;
    }
#endif
    return root;
}

// The token stays unique across thread exits even if the OS recycles a TID.
inline std::uint64_t endpoint_owner_token(){
    static std::atomic<std::uint64_t> next{1};
    thread_local const auto value=next.fetch_add(1,std::memory_order_relaxed);
    return value;
}
} // namespace qmt::storage

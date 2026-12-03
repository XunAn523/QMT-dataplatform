#pragma once
#include <array>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>
#include <utility>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <bcrypt.h>
#ifdef small
#undef small
#endif
#else
#include <openssl/sha.h>
#endif

namespace qmt::storage {
using Bytes=std::span<const std::byte>;
using Digest=std::array<std::byte,32>;
constexpr std::size_t header_bytes=128, trailer_bytes=48, checkpoint_bytes=4096;
inline void put64(std::span<std::byte> b,std::size_t at,std::uint64_t n){
    if(at+8>b.size())throw std::invalid_argument("integer extent");
    for(unsigned i=0;i<8;++i)b[at+i]=std::byte((n>>(i*8))&255);
}
inline std::uint64_t get64(Bytes b,std::size_t at){
    if(at+8>b.size())throw std::invalid_argument("integer extent");
    std::uint64_t n=0;for(unsigned i=0;i<8;++i)n|=std::uint64_t(std::to_integer<unsigned>(b[at+i]))<<(i*8);return n;
}
inline bool magic(Bytes b,std::size_t at,const char* s){return at+8<=b.size()&&std::memcmp(b.data()+at,s,8)==0;}
inline bool zero(Bytes b){for(auto c:b)if(c!=std::byte{})return false;return true;}
inline Digest hash(Bytes b){
    Digest d{};
#ifdef _WIN32
    if(b.size()>ULONG_MAX||BCryptHash(BCRYPT_SHA256_ALG_HANDLE,nullptr,0,
        reinterpret_cast<PUCHAR>(const_cast<std::byte*>(b.data())),static_cast<ULONG>(b.size()),
        reinterpret_cast<PUCHAR>(d.data()),32)<0)throw std::runtime_error("storage hash failed");
#else
    if(!SHA256(reinterpret_cast<const unsigned char*>(b.data()),b.size(),reinterpret_cast<unsigned char*>(d.data())))
        throw std::runtime_error("storage hash failed");
#endif
    return d;
}
inline std::string hex(Bytes b){
    const char* h="0123456789abcdef";std::string s;s.reserve(b.size()*2);
    for(auto c:b){auto n=std::to_integer<unsigned>(c);s+=h[n>>4];s+=h[n&15];}return s;
}
struct RequestId {
    std::uint64_t hi{},lo{};
    bool operator==(const RequestId&)const=default;
};
struct RequestHash {std::size_t operator()(RequestId v)const noexcept{return std::size_t(v.hi^(v.lo*0x9e3779b97f4a7c15ULL));}};
struct Position {
    std::uint64_t sequence{},segment{},offset{},size{};
    Digest payload_hash{},record_hash{};
};
enum class Outcome:std::uint8_t { Durable,Backpressure,Rejected,Unknown,Failed };
enum class Admission:std::uint8_t { Accepted,Backpressure,Rejected };
enum class Error:std::uint8_t { None,Bounds,Closed,Conflict,Io,Corrupt,Capacity,ReconcileRequired };
struct Completion {
    RequestId id{};Position position{};
    std::uint64_t epoch{},stream{};
    Outcome outcome{Outcome::Unknown};Error error{Error::None};
    std::size_t allocation{},pages{},payload_bytes{};
};
struct Checkpoint {
    std::uint64_t generation{},segment{},offset{},sequence{},epoch{},stream{};
    Digest record_hash{};
};
inline std::array<std::byte,checkpoint_bytes> encode(const Checkpoint& c){
    std::array<std::byte,checkpoint_bytes> b{};std::memcpy(b.data(),"QMTCKP01",8);b[8]=std::byte{1};
    put64(b,16,c.generation);put64(b,24,c.segment);put64(b,32,c.offset);put64(b,40,c.sequence);
    put64(b,48,c.epoch);put64(b,56,c.stream);std::memcpy(b.data()+64,c.record_hash.data(),32);
    // Digest excludes its own field, and includes every reserved padding byte.
    std::array<std::byte,checkpoint_bytes-32> input{};
    std::memcpy(input.data(),b.data(),96);std::memcpy(input.data()+96,b.data()+128,checkpoint_bytes-128);
    auto d=hash(input);std::memcpy(b.data()+96,d.data(),32);return b;
}
inline Checkpoint decode_checkpoint(Bytes b){
    if(b.size()!=checkpoint_bytes||!magic(b,0,"QMTCKP01")||get64(b,8)!=1||!zero(b.subspan(128)))
        throw std::runtime_error("invalid checkpoint format");
    Checkpoint c{get64(b,16),get64(b,24),get64(b,32),get64(b,40),get64(b,48),get64(b,56)};
    std::memcpy(c.record_hash.data(),b.data()+64,32);
    auto expected=encode(c);if(!std::equal(expected.begin(),expected.end(),b.begin()))throw std::runtime_error("checkpoint checksum");
    return c;
}
inline Position encode_record(std::span<std::byte> frame,std::size_t payload_size,RequestId id,
                              std::uint64_t sequence,std::uint64_t epoch,std::uint64_t stream){
    if(frame.size()!=header_bytes+payload_size+trailer_bytes)throw std::invalid_argument("record extent");
    std::fill(frame.begin(),frame.begin()+header_bytes,std::byte{});
    std::memcpy(frame.data(),"QMTJNL01",8);frame[8]=std::byte{1};frame[12]=std::byte{128};
    put64(frame,16,sequence);put64(frame,24,epoch);put64(frame,32,stream);
    put64(frame,40,id.hi);put64(frame,48,id.lo);put64(frame,56,payload_size);
    auto d=hash(frame.subspan(header_bytes,payload_size));std::memcpy(frame.data()+64,d.data(),32);
    auto all=hash(frame.first(header_bytes+payload_size));auto tail=header_bytes+payload_size;
    std::memcpy(frame.data()+tail,"QMTEND01",8);put64(frame,tail+8,sequence);
    std::memcpy(frame.data()+tail+16,all.data(),32);
    Position p{};p.sequence=sequence;p.size=frame.size();p.payload_hash=d;p.record_hash=all;return p;
}
inline Position validate_record(Bytes b,std::uint64_t epoch,std::uint64_t stream,std::size_t max_payload){
    if(b.size()<header_bytes+trailer_bytes||!magic(b,0,"QMTJNL01")||get64(b,8)!=(128ULL<<32|1)||
       get64(b,24)!=epoch||get64(b,32)!=stream||!zero(b.subspan(96,32)))throw std::runtime_error("record header");
    auto n=get64(b,56),seq=get64(b,16);
    if(!seq||n>max_payload||n!=b.size()-header_bytes-trailer_bytes)throw std::runtime_error("record bounds");
    const auto tail=header_bytes+std::size_t(n);auto d=hash(b.subspan(header_bytes,std::size_t(n)));
    auto all=hash(b.first(tail));
    if(std::memcmp(d.data(),b.data()+64,32)||!magic(b,tail,"QMTEND01")||get64(b,tail+8)!=seq||
       std::memcmp(all.data(),b.data()+tail+16,32))throw std::runtime_error("record checksum");
    Position p{};p.sequence=seq;p.size=b.size();p.payload_hash=d;p.record_hash=all;return p;
}
} // namespace qmt::storage

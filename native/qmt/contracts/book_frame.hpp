#pragma once
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <stdexcept>
#include <string_view>
#include <type_traits>

namespace qmt::delivery {
inline constexpr std::size_t fixed_bytes=896, max_frame_bytes=16*1024*1024;
enum class Kind:std::uint16_t {Book=1,Start,Unavailable,Epoch,Clear,End,Baseline};
struct Stamp {
    std::uint64_t sequence{},input{},output{},formed{},ready{},frequency{},stream_low{},stream_high{};
    std::uint32_t shard{},channel{};
};
template<class T> inline T get(std::span<const std::byte> bytes,std::size_t at) {
    static_assert(std::is_integral_v<T>);
    if(at>bytes.size()||sizeof(T)>bytes.size()-at)throw std::invalid_argument("Book field bounds");
    using U=std::make_unsigned_t<T>; U value=0;
    for(std::size_t i=0;i<sizeof(T);++i)value|=U(std::to_integer<unsigned char>(bytes[at+i]))<<(8*i);
    return std::bit_cast<T>(value);
}
template<class T> inline void put(std::span<std::byte> bytes,std::size_t at,T value) {
    static_assert(std::is_integral_v<T>);
    if(at>bytes.size()||sizeof(T)>bytes.size()-at)throw std::length_error("Book field capacity");
    auto bits=std::bit_cast<std::make_unsigned_t<T>>(value);
    for(std::size_t i=0;i<sizeof(T);++i)bytes[at+i]=std::byte((bits>>(8*i))&255);
}
class BookView {
    std::span<const std::byte> bytes_;
    void extension(std::uint64_t at,std::uint64_t size) const {
        if(at<fixed_bytes||at>bytes_.size()||size>bytes_.size()-at)throw std::invalid_argument("Book extension bounds");
    }
    void reasons(std::size_t off) const {
        const auto part=slice(off);auto n=get<std::uint32_t>(part,0);std::size_t at=4;
        if(n>(part.size()-4)/4)throw std::invalid_argument("Book reasons count");
        std::string_view previous;
        for(std::uint32_t i=0;i<n;++i) {
            auto size=get<std::uint32_t>(part,at);at+=4;
            if(size>part.size()-at)throw std::invalid_argument("Book reason bounds");
            std::string_view value(reinterpret_cast<const char*>(part.data()+at),size);
            if(i&&value<=previous)throw std::invalid_argument("Book reasons order");
            previous=value;at+=size;
        }
        if(at!=part.size())throw std::invalid_argument("Book reasons trailing data");
    }
public:
    explicit BookView(std::span<const std::byte> bytes):bytes_(bytes) {
        if(bytes.size()<fixed_bytes||bytes.size()>max_frame_bytes||std::memcmp(bytes.data(),"QBK1",4)||
           get<std::uint16_t>(bytes,4)!=1||get<std::uint32_t>(bytes,8)!=bytes.size())throw std::invalid_argument("Book ABI");
        auto k=get<std::uint16_t>(bytes,6);if(k<1||k>7)throw std::invalid_argument("Book kind");
        if(flags()&~15U)throw std::invalid_argument("Book flags");
        for(std::size_t i=864;i<fixed_bytes;++i)if(bytes[i]!=std::byte{0})throw std::invalid_argument("Book reserved bytes");
        for(auto off:{160,168,176,184,192})slice(off);
        reasons(200);reasons(208);
        for(unsigned side=0;side<2;++side) {
            auto count=depth(side);if(count>10)throw std::invalid_argument("Book depth");
            for(unsigned i=0;i<count*2;++i) {
                auto at=224+side*320+i*16;auto tag=get<std::uint32_t>(bytes,at);auto size=get<std::uint32_t>(bytes,at+4);
                if(tag>3||(tag<2&&size))throw std::invalid_argument("Book number tag");
                if(tag>=2) {auto offset=get<std::uint64_t>(bytes,at+8);extension(offset,size);
                    if(!size||bytes[static_cast<std::size_t>(offset)+size-1]==std::byte{0})throw std::invalid_argument("Book integer magnitude");}
            }
        }
        if(kind()==Kind::Book||kind()==Kind::Baseline) {
            if(text(160).empty()||text(168).empty()||text(176).empty()||
               !(get<std::uint64_t>(bytes,88)|get<std::uint64_t>(bytes,96))||
               !(get<std::uint64_t>(bytes,104)|get<std::uint64_t>(bytes,112)))throw std::invalid_argument("Book identity");
            if(text(184)!="COMPLETE"&&text(184)!="PARTIAL")throw std::invalid_argument("Book quality");
        }
    }
    std::span<const std::byte> bytes() const {return bytes_;}
    std::span<const std::byte> slice(std::size_t off) const {
        auto at=get<std::uint32_t>(bytes_,off),size=get<std::uint32_t>(bytes_,off+4);extension(at,size);return bytes_.subspan(at,size);
    }
    std::string_view text(std::size_t off) const {auto s=slice(off);return {reinterpret_cast<const char*>(s.data()),s.size()};}
    Kind kind() const {return static_cast<Kind>(get<std::uint16_t>(bytes_,6));}
    std::uint32_t flags() const {return get<std::uint32_t>(bytes_,12);}
    unsigned depth(unsigned side) const {if(side>1)throw std::out_of_range("Book side");return get<std::uint32_t>(bytes_,152+side*4);}
    std::uint64_t sequence() const {return get<std::uint64_t>(bytes_,16);}
    std::uint64_t formed() const {return get<std::uint64_t>(bytes_,40);}
    std::uint64_t ready() const {return get<std::uint64_t>(bytes_,48);}
};
} // namespace qmt::delivery

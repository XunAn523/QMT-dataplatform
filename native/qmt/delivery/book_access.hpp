#pragma once
#include "contracts/book_frame.hpp"
#include <optional>

namespace qmt::delivery {
// Borrowed accessors only. Every returned string/span dies with the frame lease.
// No JSON, domain reconstruction, allocation or numeric coercion is required.
struct Sequence128 {std::uint64_t low,high;};
class BookAccess;
class NumberView {
    std::span<const std::byte> bytes_;
    std::size_t at_;
    NumberView(std::span<const std::byte> bytes,std::size_t at):bytes_(bytes),at_(at){}
    friend class BookAccess;
public:
    enum class Type:unsigned {Integer=0,Float64=1,PositiveWide=2,NegativeWide=3};
    Type type()const{return static_cast<Type>(get<std::uint32_t>(bytes_,at_));}
    std::int64_t integer()const{
        if(type()!=Type::Integer)throw std::invalid_argument("Book number is not int64");
        return get<std::int64_t>(bytes_,at_+8);
    }
    std::uint64_t float_bits()const{
        if(type()!=Type::Float64)throw std::invalid_argument("Book number is not float64");
        return get<std::uint64_t>(bytes_,at_+8);
    }
    double floating()const{return std::bit_cast<double>(float_bits());}
    std::span<const std::byte> magnitude()const{
        if(type()!=Type::PositiveWide&&type()!=Type::NegativeWide)throw std::invalid_argument("Book number is not wide");
        return bytes_.subspan(static_cast<std::size_t>(get<std::uint64_t>(bytes_,at_+8)),get<std::uint32_t>(bytes_,at_+4));
    }
};
struct LevelView {NumberView price,quantity;};
class BookAccess {
    BookView view_;
    Sequence128 sequence_at(std::size_t at)const{
        return {get<std::uint64_t>(view_.bytes(),at),get<std::uint64_t>(view_.bytes(),at+8)};
    }
public:
    explicit BookAccess(BookView view):view_(view){}
    const BookView& frame()const{return view_;}
    std::string_view symbol()const{return view_.text(160);}
    std::string_view source_session()const{return view_.text(168);}
    std::string_view book_epoch()const{return view_.text(176);}
    std::string_view quality()const{return view_.text(184);}
    std::string_view policy_hash()const{return view_.text(192);}
    bool generation_only()const{return (view_.flags()&1)!=0;}
    bool share_units()const{return (view_.flags()&2)!=0;}
    Sequence128 source_generation()const{return sequence_at(88);}
    Sequence128 book_sequence()const{return sequence_at(104);}
    Sequence128 delivery_stream()const{return sequence_at(64);}
    std::uint32_t shard()const{return get<std::uint32_t>(view_.bytes(),80);}
    std::uint32_t channel()const{return get<std::uint32_t>(view_.bytes(),84);}
    std::uint64_t input_ordinal()const{return get<std::uint64_t>(view_.bytes(),24);}
    std::uint64_t output_ordinal()const{return get<std::uint64_t>(view_.bytes(),32);}
    std::uint64_t clock_frequency()const{return get<std::uint64_t>(view_.bytes(),56);}
    std::optional<std::int64_t> source_time_ns()const{
        if(!(view_.flags()&4))return {};return get<std::int64_t>(view_.bytes(),120);
    }
    std::optional<std::int64_t> source_received_at_ns()const{
        if(!(view_.flags()&8))return {};return get<std::int64_t>(view_.bytes(),136);
    }
    std::int64_t trigger_source_time_ns()const{return get<std::int64_t>(view_.bytes(),128);}
    std::int64_t trigger_received_at_ns()const{return get<std::int64_t>(view_.bytes(),144);}
    LevelView level(unsigned side,unsigned index)const{
        if(index>=view_.depth(side))throw std::out_of_range("Book level");
        auto at=224+side*320+index*32;
        return {NumberView(view_.bytes(),at),NumberView(view_.bytes(),at+16)};
    }
    template<class Callback> void reasons(bool diagnostics,Callback callback)const{
        auto bytes=view_.slice(diagnostics?208:200);auto count=get<std::uint32_t>(bytes,0);std::size_t at=4;
        for(std::uint32_t i=0;i<count;++i){auto size=get<std::uint32_t>(bytes,at);at+=4;
            callback(std::string_view(reinterpret_cast<const char*>(bytes.data()+at),size));at+=size;}
    }
};
}

#pragma once
#include "contracts/book_frame.hpp"
#include "l2/lane.hpp"
#include <algorithm>
#include <iterator>

namespace qmt::delivery {
class Encoder {
    std::span<std::byte> out_;
    std::size_t used_=fixed_bytes;
    void append(std::span<const std::byte> value) {
        if(value.size()>out_.size()-used_)throw std::length_error("Book payload capacity");
        std::memcpy(out_.data()+used_,value.data(),value.size());used_+=value.size();
    }
    void text_bytes(std::string_view value) {append(std::as_bytes(std::span(value.data(),value.size())));}
    void text(std::size_t at,std::string_view value) {
        put(out_,at,static_cast<std::uint32_t>(used_));put(out_,at+4,static_cast<std::uint32_t>(value.size()));text_bytes(value);
    }
    void reasons(std::size_t at,const std::set<std::string>& values) {
        auto begin=used_;put(out_,used_,static_cast<std::uint32_t>(values.size()));used_+=4;
        for(const auto& value:values){put(out_,used_,static_cast<std::uint32_t>(value.size()));used_+=4;text_bytes(value);}
        put(out_,at,static_cast<std::uint32_t>(begin));put(out_,at+4,static_cast<std::uint32_t>(used_-begin));
    }
    void sequence(std::size_t at,const l2::Sequence& value) {
        if(value<0)throw std::invalid_argument("negative business identity");
        put(out_,at,(value&l2::Sequence(UINT64_MAX)).convert_to<std::uint64_t>());
        put(out_,at+8,(value>>64).convert_to<std::uint64_t>());
    }
    struct ByteSink {
        Encoder* encoder;
        using difference_type=std::ptrdiff_t;using iterator_category=std::output_iterator_tag;
        ByteSink& operator*(){return *this;}ByteSink& operator++(){return *this;}ByteSink operator++(int){return *this;}
        template<class T> ByteSink& operator=(T value){if(encoder->used_==encoder->out_.size())throw std::length_error("Book integer capacity");encoder->out_[encoder->used_++]=std::byte(static_cast<unsigned char>(value));return *this;}
    };
    void number(std::size_t at,const l2::Number& n) {
        if(n.boolean())throw std::invalid_argument("boolean Book level");
        if(n.small())put(out_,at+8,n.small_value());
        else if(n.floating()){put(out_,at,std::uint32_t(1));put(out_,at+8,std::bit_cast<std::uint64_t>(n.real()));}
        else {
            auto begin=used_;const auto& value=n.wide_value();
            put(out_,at,std::uint32_t(value<0?3:2));
            boost::multiprecision::export_bits(value,ByteSink{this},8,false);
            put(out_,at+4,static_cast<std::uint32_t>(used_-begin));put(out_,at+8,static_cast<std::uint64_t>(begin));
        }
    }
public:
    explicit Encoder(std::span<std::byte> destination):out_(destination) {
        if(out_.size()<fixed_bytes||out_.size()>max_frame_bytes)throw std::length_error("Book storage size");
        std::fill_n(out_.begin(),fixed_bytes,std::byte{0});std::memcpy(out_.data(),"QBK1",4);put(out_,4,std::uint16_t(1));
    }
    std::span<const std::byte> encode(const l2::PublicBook& p,Stamp stamp={},Kind kind=Kind::Book) {
        const auto& b=p.book;put(out_,6,static_cast<std::uint16_t>(kind));
        put(out_,12,std::uint32_t((p.generation_only?1:0)|(p.share_units?2:0)|(b.applied_time?4:0)|(b.applied_received?8:0)));
        auto at=std::size_t(16);for(auto v:{stamp.sequence,stamp.input,stamp.output,stamp.formed,stamp.ready,stamp.frequency,stamp.stream_low,stamp.stream_high}){put(out_,at,v);at+=8;}
        put(out_,80,stamp.shard);put(out_,84,stamp.channel);sequence(88,b.generation);sequence(104,b.book_sequence);
        put(out_,120,b.applied_time);put(out_,128,b.trigger_time);put(out_,136,b.applied_received);put(out_,144,b.trigger_received);
        text(160,b.symbol);text(168,b.session);text(176,p.epoch);text(184,p.quality);text(192,p.share_units?p.policy_hash:"");
        static const std::set<std::string> empty_reasons;
        reasons(200,p.reasons);reasons(208,p.generation_only?p.diagnostics:empty_reasons);
        unsigned side=0;for(const auto* rows:{&b.bids,&b.asks}) {
            if(rows->size()>10)throw std::invalid_argument("Book depth");put(out_,152+side*4,static_cast<std::uint32_t>(rows->size()));
            for(std::size_t i=0;i<rows->size();++i){number(224+side*320+i*32,(*rows)[i].price);number(240+side*320+i*32,(*rows)[i].quantity);}++side;
        }
        put(out_,8,static_cast<std::uint32_t>(used_));return out_.first(used_);
    }
};
inline l2::Number number(const BookView& view,std::size_t at) {
    auto bytes=view.bytes();auto tag=get<std::uint32_t>(bytes,at);auto value=get<std::uint64_t>(bytes,at+8);
    if(tag==0)return l2::Number(std::bit_cast<std::int64_t>(value));
    if(tag==1)return l2::Number(std::bit_cast<double>(value));
    l2::Big big;auto start=reinterpret_cast<const unsigned char*>(bytes.data()+value);
    boost::multiprecision::import_bits(big,start,start+get<std::uint32_t>(bytes,at+4),8,false);
    return l2::Number::integer(tag==3?-big:big);
}
inline l2::PublicBook decode(const BookView& v) {
    l2::PublicBook p;auto& b=p.book;auto bytes=v.bytes();
    b.symbol=v.text(160);b.session=v.text(168);p.epoch=v.text(176);p.quality=v.text(184);p.policy_hash=v.text(192);
    p.generation_only=(v.flags()&1)!=0;p.share_units=(v.flags()&2)!=0;
    b.generation=(l2::Sequence(get<std::uint64_t>(bytes,96))<<64)+get<std::uint64_t>(bytes,88);
    b.book_sequence=(l2::Sequence(get<std::uint64_t>(bytes,112))<<64)+get<std::uint64_t>(bytes,104);
    b.applied_time=(v.flags()&4)?get<std::int64_t>(bytes,120):0;b.trigger_time=get<std::int64_t>(bytes,128);
    b.applied_received=(v.flags()&8)?get<std::int64_t>(bytes,136):0;b.trigger_received=get<std::int64_t>(bytes,144);
    auto read_reasons=[&](std::size_t off,std::set<std::string>& target){auto s=v.slice(off);auto count=get<std::uint32_t>(s,0);std::size_t at=4;
        for(std::uint32_t i=0;i<count;++i){auto n=get<std::uint32_t>(s,at);at+=4;target.emplace(reinterpret_cast<const char*>(s.data()+at),n);at+=n;}};
    read_reasons(200,p.reasons);read_reasons(208,p.diagnostics);
    unsigned side=0;for(auto* rows:{&b.bids,&b.asks}){for(unsigned i=0;i<v.depth(side);++i)rows->push_back({number(v,224+side*320+i*32),number(v,240+side*320+i*32)});++side;}
    return p;
}
} // namespace qmt::delivery

#pragma once
#include "l2/lane.hpp"
#include "delivery/clock.hpp"
#include <array>

namespace qmt::delivery {
struct TimingObserver:l2::PublicOutputObserver {
    std::uint64_t count{};
    std::uint64_t now() noexcept override{return ticks();}
    void candidate(const l2::PublicBook&) noexcept override{++count;}
};
inline l2::Policy mock_policy(std::size_t count,bool verified) {
    l2::Policy p;p.v2=true;p.units_verified=verified;p.quantity_compatible=verified;
    p.semantics_verified=verified;p.snapshot_verified=verified;
    if(verified)p.snapshot_profile=l2::aligned_profile;
    p.origin="SYNTHETIC_ONLY";p.sha256=std::string(64,verified?'a':'b');
    for(std::size_t i=0;i<count;++i){auto symbol=std::to_string((i%2?0:600000)+i/2);if(i%2)symbol=std::string(6-symbol.size(),'0')+symbol;
        symbol+=i%2?".SZ":".SH";p.symbols.push_back(symbol);if(verified)p.grids.emplace(symbol,l2::PriceGrid("0.01"));}
    p.scales={{l2::Feed::Quote,1},{l2::Feed::Order,1},{l2::Feed::Transaction,1}};return p;
}
inline l2::Input mock_input(const l2::Policy& p,std::uint64_t n) {
    auto round=n/p.symbols.size(),kind=round%3,cycle=round/3;
    l2::Input in;in.source="qmt";in.session="local-mock";in.symbol=p.symbols[n%p.symbols.size()];in.exchange=in.symbol.ends_with(".SH")?"SSE":"SZSE";
    in.revision="qmt-callback-envelope-v1";in.generation=1;in.sequence=n+1;in.feed_sequence=cycle+1;
    in.received=34201000000000LL+static_cast<std::int64_t>(n)*1000000+1;in.event_id=std::to_string(n+1);in.payload_hash=in.event_id;
    l2::Event e;e.time=in.received-1;
    if(kind==0){in.feed=l2::Feed::Quote;e.kind="quote";for(int i=0;i<10;++i){e.bids.push_back({l2::Number(100.0-i*.01),l2::Number(200+i)});e.asks.push_back({l2::Number(100.02+i*.01),l2::Number(300+i)});}}
    else if(kind==1){in.feed=l2::Feed::Order;e.kind="order";e.order_id="o"+std::to_string(cycle);e.direction=1;e.order_type=1;e.price=l2::Number(100.0);e.quantity=l2::Number(10);}
    else{in.feed=l2::Feed::Transaction;e.kind="transaction";e.buy_id="o"+std::to_string(cycle);e.sell_id="missing";e.trade_flag=2;e.trade_type=0;e.price=l2::Number(100.0);e.quantity=l2::Number(5);}
    in.event=std::move(e);return in;
}
} // namespace qmt::delivery

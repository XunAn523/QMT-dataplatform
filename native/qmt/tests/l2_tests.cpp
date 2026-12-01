#include "l2/lane.hpp"
#include <iostream>
#include <stdexcept>

using namespace qmt::l2;
static void require(bool ok,const char* message) { if(!ok) throw std::runtime_error(message); }
static Policy policy(std::size_t count=1) {
    Policy p;p.v2=true;p.units_verified=true;p.quantity_compatible=true;p.semantics_verified=true;p.snapshot_verified=true;
    p.snapshot_profile=aligned_profile;
    for(std::size_t i=0;i<count;++i) { auto symbol=std::to_string(600000+i)+".SH";p.symbols.push_back(symbol);p.grids.emplace(symbol,PriceGrid("0.01")); }
    return p;
}
static Input fact(Event event,Feed feed,int seq,int cursor) {
    Input in;in.source="qmt";in.session="session";in.symbol="600000.SH";in.exchange="SSE";in.revision="fixture";
    in.generation=1;in.sequence=seq;in.feed_sequence=cursor;in.received=1000+seq;in.feed=feed;in.event=std::move(event);return in;
}
int main() {
    try {
        Engine engine(policy());
        Event q;q.kind="quote";q.time=100;q.bids={{10,100}};q.asks={{11,100}};
        auto result=engine.apply(fact(q,Feed::Quote,1,1));require(result&&result->bids[0].quantity==Number(100),"baseline");
        Event o;o.kind="order";o.time=300;o.order_id="B";o.direction=1;o.order_type=1;o.price=10;o.quantity=20;
        result=engine.apply(fact(o,Feed::Order,2,1));require(result->bids[0].quantity==Number(120),"add");
        q.time=200;q.bids[0].quantity=80;
        result=engine.apply(fact(q,Feed::Quote,3,2));require(result->bids[0].quantity==Number(100),"rewind/replay once");
        require(engine.states().begin()->second.orders.get("B")->remaining==Number(20),"order reference after replay");
        o.time=400;o.direction=3;o.quantity=5;
        result=engine.apply(fact(o,Feed::Order,4,2));require(result->bids[0].quantity==Number(95),"cancel after replay");
        Event t;t.kind="transaction";t.time=500;t.buy_id="B";t.sell_id="missing";t.trade_flag=2;t.trade_type=0;t.price=10;t.quantity=5;
        result=engine.apply(fact(t,Feed::Transaction,5,1));require(result->bids[0].quantity==Number(90)&&result->reasons.contains("unmatched_trade_reference"),"known side still consumes");
        t.time=600;t.quantity=11;
        result=engine.apply(fact(t,Feed::Transaction,6,2));require(result->bids[0].quantity==Number(90)&&result->reasons.contains("order_remaining_underflow"),"underflow is atomic");
        engine.reset();o.time=700;o.direction=1;
        auto input=fact(o,Feed::Order,7,3);result=engine.apply(input);
        require(!engine.live_baseline(input)&&result->bids[0].quantity==Number(0),"restart requires quote");
        require(shares(Number(0.29),100)==Number(29),"decimal shares");
        require(Number::integer(Big("9007199254740993"))>Number(9007199254740992.0),"integer/float comparison");
        require(float_repr(-0.0)=="-0.0", "signed zero");
        // All symbols retain independent ownership. This is capacity proof, not
        // a claim of SDK throughput for a full market or a 9995WX machine.
        Engine universe(policy(5501));q.time=100;
        for(std::size_t i=0;i<5501;++i) { auto in=fact(q,Feed::Quote,1,1);in.symbol=universe.policy().symbols[i];require(universe.apply(in).has_value(),"universe baseline"); }
        require(universe.states().size()==5501,"universe state count");
        std::cout<<"PASS: hand goldens, rewind, partial reference, underflow, restart, numeric, 5501 symbols\n";
        return 0;
    } catch(const std::exception& e) { std::cerr<<e.what()<<'\n';return 1; }
}

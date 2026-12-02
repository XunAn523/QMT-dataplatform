#include "adapters/qmt/l2_json.hpp"
#include "delivery/book_encoder.hpp"
#include "delivery/book_access.hpp"
#include "delivery/inproc_spsc.hpp"
#include "delivery/clock.hpp"
#include <fstream>
#include <thread>
#include <iostream>

using namespace qmt::delivery;
namespace l2=qmt::l2;
static unsigned assertions{};
static void require(bool good,const char* reason){++assertions;if(!good)throw std::runtime_error(reason);}
template<class F> static void rejects(F f){bool failed=false;try{f();}catch(const std::exception&){failed=true;}require(failed,"invalid operation accepted");}
static l2::PublicBook golden() {
    l2::PublicBook p;auto& b=p.book;b.symbol="600000.SH";b.session="mock-session";p.epoch="mock-epoch";
    b.generation=UINT64_MAX;b.book_sequence=(l2::Sequence(1)<<65)+3;b.trigger_time=100;b.trigger_received=101;
    p.quality="COMPLETE";p.generation_only=true;p.diagnostics={"UNIT_UNVERIFIED","来源切换"};
    b.bids={{10.25,l2::Number::integer((l2::Big(1)<<90)+7)}};b.asks={{11,123}};return p;
}
struct Observer:l2::PublicOutputObserver {
    std::uint64_t count{};
    std::uint64_t now() noexcept override{return ticks();}
    void candidate(const l2::PublicBook& p) noexcept override{if(p.formed_ticks)++count;}
};
static void domain() {
    l2::Policy policy;policy.symbols={"600000.SH"};policy.v2=true;policy.units_verified=true;policy.quantity_compatible=true;
    policy.semantics_verified=true;policy.snapshot_verified=true;policy.snapshot_profile=l2::aligned_profile;policy.grids.emplace("600000.SH",l2::PriceGrid("0.01"));
    l2::Lane reference(policy,{},0,"epoch",true,true),observed(policy,{},0,"epoch",true,true);Observer observer;observed.set_observer(&observer);
    l2::Input in;in.source="qmt";in.symbol="600000.SH";in.session="session";in.generation=1;in.sequence=1;in.feed_sequence=1;
    in.feed=l2::Feed::Quote;in.received=101;in.payload_hash="one";in.event=l2::Event{};in.event->time=100;in.event->kind="quote";
    in.event->bids={{10,100}};in.event->asks={{11,100}};
    auto a=reference.ingest(in,101),b=observed.ingest(in,101);
    require(l2::wire::result(a)==l2::wire::result(b),"observer changed output");require(b.outputs.size()==1&&observer.count==1,"observation count");
    require(b.outputs[0].formed_ticks>0,"formed timestamp");
    auto old=b.outputs[0].book.book_sequence;
    a=reference.gap({},"gap",102);b=observed.gap({},"gap",102);
    require(l2::wire::result(a)==l2::wire::result(b)&&b.outputs[0].book.book_sequence==old,"gap same business sequence");
    require(observer.count==2,"gap observer missing");
    require(l2::wire::state(reference)==l2::wire::state(observed),"observer changed state");
}
int main(int argc,char** argv) {
 try {
    std::vector<std::byte> buffer(65536);auto original=golden();auto encoded=Encoder(buffer).encode(original);BookView view(encoded);
    require(l2::wire::public_book(original,true)==l2::wire::public_book(decode(view),true),"full public roundtrip");
    BookAccess access(view);
    require(access.symbol()=="600000.SH"&&access.source_session()=="mock-session"&&access.book_epoch()=="mock-epoch","borrowed identity");
    require(access.book_sequence().high==2&&access.book_sequence().low==3&&access.source_generation().low==UINT64_MAX,"wide sequence access");
    require(!access.source_time_ns()&&!access.source_received_at_ns()&&access.trigger_source_time_ns()==100&&access.trigger_received_at_ns()==101,"nullable timestamps");
    auto bid=access.level(0,0);auto ask=access.level(1,0);
    require(bid.price.float_bits()==std::bit_cast<std::uint64_t>(10.25)&&bid.price.floating()==10.25&&ask.price.integer()==11,"typed number access");
    auto magnitude=bid.quantity.magnitude();
    require(bid.quantity.type()==NumberView::Type::PositiveWide&&magnitude.size()==12&&magnitude[0]==std::byte{7}&&magnitude[11]==std::byte{4},"borrowed wide magnitude");
    require(access.quality()=="COMPLETE"&&access.generation_only()&&!access.share_units()&&access.policy_hash().empty(),"quality access");
    unsigned reason_count=0;access.reasons(true,[&](auto text){require(!text.empty(),"diagnostic access");++reason_count;});
    require(reason_count==2,"diagnostic count");
    rejects([&]{access.level(2,0);});rejects([&]{access.level(0,1);});
    rejects([&]{bid.quantity.integer();});rejects([&]{ask.quantity.float_bits();});rejects([&]{ask.price.magnitude();});
    if(argc==3&&std::string(argv[1])=="--golden") {std::ofstream output(argv[2],std::ios::binary);output.write(reinterpret_cast<const char*>(encoded.data()),encoded.size());if(!output)throw std::runtime_error("golden write");}
    for(auto field:{0,4,6,8,12,152,160,200,224}) {
        auto copy=std::vector<std::byte>(encoded.begin(),encoded.end());put(copy,field,UINT32_MAX);rejects([&]{BookView bad(copy);});
    }
    for(auto n:{std::size_t(0),fixed_bytes-1,encoded.size()-1})rejects([&]{BookView bad(encoded.first(n));});
    for(int bits:{63,64,90,120,512})for(int sign:{-1,1}) {
        auto p=golden();p.book.bids[0].quantity=l2::Number::integer(sign*((l2::Big(1)<<bits)+7));
        auto frame=Encoder(buffer).encode(p);require(l2::wire::public_book(p,true)==l2::wire::public_book(decode(BookView(frame)),true),"wide numeric roundtrip");
    }
    original=golden();original.share_units=true;original.policy_hash=std::string(64,'a');original.generation_only=false;original.quality="PARTIAL";
    original.reasons={std::string(10000,'x'),"GAP"};original.book.applied_time=10;original.book.applied_received=20;
    auto big=Encoder(buffer).encode(original);require(big.size()>4096,"extension fixture");
    require(l2::wire::public_book(original,true)==l2::wire::public_book(decode(BookView(big)),true),"extended reasons");
    rejects([&]{std::vector<std::byte> tiny(900);Encoder(tiny).encode(original);});
    encoded=Encoder(buffer).encode(golden(),Stamp{1});
    {
        InprocSpsc q(2,1024,1);require(q.try_push(encoded),"first push");auto held=q.try_acquire();require(bool(held),"first view");
        require(q.try_push(encoded),"second push");require(!q.try_push(encoded),"leased slot was overwritten");
        require(held->view().sequence()==1,"leased bytes changed");rejects([&]{q.try_acquire();});
        held->release();require(q.try_push(encoded),"released space not available");
        std::size_t n{};rejects([&]{q.try_copy(std::span<std::byte>(buffer).first(1),n);});
        require(q.try_copy(buffer,n)&&n==encoded.size(),"copy lost record on short buffer");
        q.close();require(!q.try_push(encoded),"closed push accepted");require(bool(q.try_acquire()),"close did not drain");require(!q.try_acquire(),"queue should be empty");
    }
    {
        InprocSpsc q(7,1024,2);std::exception_ptr consumer_error;std::atomic<bool> stop{false};constexpr unsigned count=50000;
        std::thread consumer([&]{try{std::uint64_t expected=1;while(expected<=count&&!stop.load()){
            auto lease=q.try_acquire();if(!lease){qmt::delivery::pause();continue;}if(lease->view().sequence()!=expected++)throw std::runtime_error("ring reordered");
            auto decoded=decode(lease->view());if(decoded.book.bids[0].quantity.integer()!=((l2::Big(1)<<90)+7))throw std::runtime_error("ring torn");
        }}catch(...){consumer_error=std::current_exception();stop=true;}});
        for(unsigned i=1;i<=count&&!stop.load();++i){auto frame=Encoder(buffer).encode(golden(),Stamp{i});while(!q.try_push(frame)&&!stop.load())qmt::delivery::pause();}
        q.close();consumer.join();if(consumer_error)std::rethrow_exception(consumer_error);require(!stop,"consumer failure");
    }
    domain();
    std::cout<<l2::wire::json{{"status","PASS"},{"assertions",assertions},{"ring_records",50000},{"scope","book_codec_inproc_and_lane_observation"}}.dump()<<'\n';return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}
}

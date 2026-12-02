#include "delivery/win_shm_spsc.hpp"
#include "delivery/book_encoder.hpp"
#include "adapters/qmt/l2_json.hpp"
#include <iostream>
#include <fstream>
#include <memory>

using namespace qmt::delivery;
using qmt::l2::wire::json;
static std::string fault;
static std::uint64_t observed_frames{};
static void inject(const char* point){if(fault==point)ExitProcess(66);}
struct Handle {HANDLE value{};~Handle(){if(value)CloseHandle(value);}};
int main(int argc,char** argv) {
 try {
    std::string mode,name,output;unsigned count=10000,hold=0,capacity=8,delay=0;bool bad=false;void* address=nullptr;
    for(int i=1;i<argc;i+=2){if(i+1==argc)throw std::invalid_argument("option value");std::string key=argv[i],value=argv[i+1];
        if(key=="--mode")mode=value;else if(key=="--name")name=value;else if(key=="--count")count=static_cast<unsigned>(std::stoul(value));
        else if(key=="--hold-ms")hold=static_cast<unsigned>(std::stoul(value));else if(key=="--capacity")capacity=static_cast<unsigned>(std::stoul(value));
        else if(key=="--delay-ms")delay=static_cast<unsigned>(std::stoul(value));else if(key=="--fault")fault=value;
        else if(key=="--bad")bad=value=="true";else if(key=="--address")address=reinterpret_cast<void*>(std::stoull(value,nullptr,16));
        else if(key=="--output")output=value;else throw std::invalid_argument("unknown option");}
    if(mode!="send"&&mode!="receive")throw std::invalid_argument("mode");
    if(!count||count>100000||hold>2000||delay>100||!capacity||capacity>1024)throw std::invalid_argument("probe bounds");
    WinShmSpsc queue(name,mode=="send",capacity,4096,2,address);queue.set_fault_hook(inject);
    std::cout<<json{{"ready",true},{"address",queue.address()},{"pid",GetCurrentProcessId()}}.dump()<<std::endl;
    auto deadline=ticks()+frequency()*20;std::uint64_t full=0,received=0;Handle peer;
    auto check=[&]{if(ticks()>deadline)throw std::runtime_error("probe timeout");
        if(!peer.value&&queue.peer_pid()){peer.value=OpenProcess(SYNCHRONIZE,FALSE,static_cast<DWORD>(queue.peer_pid()));if(!peer.value){queue.abort();throw std::runtime_error("peer exited before attach");}}
        if(peer.value&&WaitForSingleObject(peer.value,0)==WAIT_OBJECT_0&&!queue.drained()){queue.abort();throw std::runtime_error("peer exited before drain");}};
    if(mode=="send") {
        while(!queue.consumer_attached()){check();Sleep(1);}
        qmt::l2::PublicBook p;p.book.symbol="600000.SH";p.book.session="shared-test";p.book.generation=1;p.epoch=name;p.quality="COMPLETE";p.generation_only=true;
        p.book.trigger_time=100;p.book.trigger_received=101;p.book.bids={{10,1}};p.book.asks={{11,2}};
        std::vector<std::byte> buffer(16384);
        for(unsigned n=1;n<=count;++n){p.book.book_sequence=n;p.book.bids[0].quantity=qmt::l2::Number(static_cast<std::int64_t>(n));
            p.diagnostics={std::string(n%7000,'x')};auto frame=Encoder(buffer).encode(p,Stamp{n});if(bad)buffer[0]=std::byte{0};
            while(!queue.try_push(frame)){++full;check();qmt::delivery::pause();}
            if(delay)Sleep(delay);
        }
        queue.close();while(!queue.drained()){check();Sleep(1);}
    }else {
        while(!queue.drained()){check();auto lease=queue.try_acquire();if(!lease){qmt::delivery::pause();continue;}
            if(hold&&!received)Sleep(hold);const auto& v=lease->view();
            auto p=decode(v);++received;observed_frames=received;
            if(v.sequence()!=received||p.book.book_sequence!=received||p.book.bids[0].quantity!=qmt::l2::Number(static_cast<std::int64_t>(received))||p.epoch!=name||
               p.diagnostics!=std::set<std::string>{std::string(received%7000,'x')})throw std::runtime_error("shared frame torn/reordered");
        }
        if(received!=count)throw std::runtime_error("shared missing frames");
    }
    auto result=json{{"status","PASS"},{"mode",mode},{"count",count},{"received",received},{"full_retries",full},{"address",queue.address()}};
    if(!output.empty()){std::ofstream file(output);file<<result.dump();if(!file)throw std::runtime_error("probe report output");}
    std::cout<<result.dump()<<std::endl;return 0;
 }catch(const std::exception& e){std::cout<<json{{"status","FAIL"},{"received",observed_frames},{"reason",e.what()}}.dump()<<std::endl;std::cerr<<e.what()<<std::endl;return 1;}
}

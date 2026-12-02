#include "delivery/win_shm_spsc.hpp"
#include "delivery/source_gate.hpp"
#include "delivery/book_encoder.hpp"
#include "adapters/qmt/l2_json.hpp"
#include "build_identity.hpp"
#include <fstream>
#include <iostream>
#include <memory>

using namespace qmt::delivery;
namespace wire=qmt::l2::wire;
int main(int argc,char** argv){
 try{
    if(argc==2&&std::string(argv[1])=="--version"){std::cout<<wire::json{{"source_hash",QMT_SOURCE_HASH},{"mode","local_book_consumer"}}.dump()<<'\n';return 0;}
    std::string channel,gate_name,output;unsigned hold_ms=0;
    for(int i=1;i<argc;i+=2){if(i+1==argc)throw std::invalid_argument("consumer option");std::string key=argv[i],value=argv[i+1];
        if(key=="--channel")channel=value;else if(key=="--gate")gate_name=value;else if(key=="--output")output=value;
        else if(key=="--hold-ms")hold_ms=static_cast<unsigned>(std::stoul(value));else throw std::invalid_argument("unknown consumer option");}
    if(output.empty()||hold_ms>2000)throw std::invalid_argument("consumer configuration");
    SourceGate gate(gate_name,false);std::unique_ptr<WinShmSpsc> queue;
    auto deadline=ticks()+frequency()*10;
    while(!queue){try{queue=std::make_unique<WinShmSpsc>(channel,false);}catch(...){if(ticks()>deadline)throw;Sleep(1);}}
    HANDLE peer=OpenProcess(SYNCHRONIZE,FALSE,static_cast<DWORD>(queue->peer_pid()));
    if(!peer)throw std::runtime_error("producer unavailable");
    struct Close{HANDLE value;~Close(){CloseHandle(value);}} close{peer};
    std::ofstream rows(output);if(!rows)throw std::runtime_error("consumer output");
    std::uint64_t expected=1,books=0;bool ended=false;
    for(;;){
        if(gate.state()==2||!gate.owner_alive())throw std::runtime_error("source revoked or owner exited");
        auto lease=queue->try_acquire();
        if(!lease){if(queue->drained())break;if(WaitForSingleObject(peer,0)==WAIT_OBJECT_0)throw std::runtime_error("producer exited");pause();continue;}
        auto received=ticks();const auto& view=lease->view();
        if(gate.state()==2)throw std::runtime_error("source revoked during acquisition");
        if(view.sequence()!=expected++)throw std::runtime_error("delivery sequence gap");
        wire::json row={{"sequence",view.sequence()},{"kind",static_cast<unsigned>(view.kind())},
            {"formed_ticks",view.formed()},{"ready_ticks",view.ready()},{"received_ticks",received},
            {"clock_frequency",get<std::uint64_t>(view.bytes(),56)},{"input_ordinal",get<std::uint64_t>(view.bytes(),24)}};
        if(view.kind()==Kind::Book){
            if(gate.state()!=1)throw std::runtime_error("book before source handshake");
            ++books;row["book"]=wire::public_book(decode(view),true);
        }
        rows<<row.dump(-1,' ',true)<<'\n';if(!rows)throw std::runtime_error("consumer file failed");
        if(expected==2&&hold_ms)Sleep(hold_ms);
        if(view.kind()==Kind::End){ended=true;break;}
    }
    rows.close();if(!rows||!ended)throw std::runtime_error("consumer incomplete end");
    std::cout<<wire::json{{"status","PASS"},{"records",expected-1},{"books",books},{"pid",GetCurrentProcessId()},
        {"mapping_address",queue->address()}}.dump()<<'\n';return 0;
 }catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 2;}
}

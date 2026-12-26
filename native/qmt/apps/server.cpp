#include "platform/mock_endpoint.hpp"
#include "platform/controller.hpp"
#include "platform/http.hpp"
using namespace qmt::platform;
int main(int argc,char** argv)try{
    if(argc!=5&&argc!=10&&argc!=11)throw std::invalid_argument(
        "qmt-server ROOT SECRET RUN PORT or qmt-server ROOT SECRET replay PORT REPLAY CONFIG SHARDS inproc|shm GOLDEN [CHANNEL]");
    const auto config=read_json(argv[2]);
    const auto port=mock_endpoint(argv[4]);
    const auto token=config.at("bearer").get<std::string>();
    const auto control=config.at("control").get<std::string>();
    require(token!=control&&token.size()>=32&&control.size()>=32,"distinct credentials required");
    std::string id=argv[3];
    if(id=="replay"){
        require(argc>=10,"missing replay arguments");
        const std::string backend=argv[8];
        require(backend=="shm"||(backend=="inproc"&&argc==10),"invalid delivery");
        auto tape=load_tape(argv[5],read_json(argv[6]));
        id=unique_id();
        auto store=settings(argv[1],id,config);
        execute(store,tape,std::stoul(argv[7]),backend=="shm",0,argv[9],argc==11?argv[10]:"");
    }else require(argc==5,"invalid recovery arguments");
    const auto archive=reopen(settings(argv[1],id,config));
    serve(archive,token,control,port);
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}

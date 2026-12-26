#include "platform/controller.hpp"
#include "platform/pace.hpp"
#include "platform/checks.hpp"
using namespace qmt::platform;
int main(int argc,char** argv)try{
    if(argc<5)throw std::invalid_argument("qmt-native-run run|bench|peer|peer-raw|interrupt ROOT SECRET REPLAY CONFIG SHARDS inproc|shm [golden] or verify|faults|resume ROOT SECRET RUN");
    const std::string mode=argv[1];
    const fs::path base=argv[2];
    auto secret=read_json(argv[3]);
    if(mode=="resume"){
        const auto a=resume(settings(base,argv[4],secret));
        std::cout<<a.report.dump()<<std::endl;
        return 0;
    }
    if(mode=="faults"){
        std::cout<<check_recovery(settings(base,argv[4],secret)).dump()<<std::endl;
        return 0;
    }
    if(mode=="retire"){
        auto store=settings(base,argv[4],secret);
        auto report=read_json(store.root/"report.json");
        require(report.at("run")==store.run&&report.at("replay_complete")==true,"not a complete scratch run");
        store.retire(report.at("storage").at("digest"));
        return 0;
    }
    if(mode=="verify"){
        const auto a=reopen(settings(base,argv[4],secret));
        std::cout<<"verified "<<a.records.size()<<" records, "<<a.books.size()<<" outputs, "<<a.bars.size()<<" bars\n";
        return 0;
    }
    const bool raw=mode=="peer-raw";
    const bool peer=raw||mode=="peer";
    require((mode=="run"||mode=="bench"||peer||mode=="interrupt")&&argc>=8,"missing arguments");
    auto store=settings(base,unique_id(),secret);
    if(argc>8&&std::string(argv[argc-1]).starts_with("--group=")){
        const auto value=std::string(argv[--argc]).substr(8);
        require(value=="500"||value=="1000"||value=="2000","invalid journal group window");
        store.group_us=std::stoul(value);
    }
    auto tape=load_tape(argv[4],read_json(argv[5]));
    const std::string backend=argv[7];
    require(backend=="inproc"||backend=="shm","unknown backend");
    if(mode=="interrupt"){
        require(base.filename()=="cases"&&argc==9,"fault injection restricted to isolated golden cases");
        store.crash_after_durable=true;
        std::cout<<store.run<<std::endl;
    }
    auto rate=(mode=="bench"||peer)?350u:0u;
    if(rate){
        require(argc==8,"benchmark does not use a golden directory");
        extend_quotes(tape,rate);
    }
    auto a=execute(store,tape,std::stoul(argv[6]),backend=="shm",rate,argc>8?argv[8]:"","",peer,raw);
    std::cout<<a.report.dump()<<std::endl;
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}

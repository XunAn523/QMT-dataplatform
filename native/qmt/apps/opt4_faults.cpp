// Native Windows harness for isolated 703-frame storage fault cases.
// Never targets an existing run. No SQL cleanup or service lifecycle commands.
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <nlohmann/json.hpp>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>
#include <stdexcept>
#include <iterator>

namespace {
namespace fs=std::filesystem;
using J=nlohmann::json;
void require(bool yes,const std::string& why){if(!yes)throw std::runtime_error(why);}
J read(const fs::path& file){
    std::ifstream f(file);require(bool(f),"missing "+file.filename().string());
    return J::parse(f);
}
struct Descriptor {
    HANDLE h;
    explicit Descriptor(const fs::path& path,bool log=true){
        SECURITY_ATTRIBUTES sa{sizeof(sa),nullptr,TRUE};
        h=CreateFileW(path.c_str(),log?GENERIC_WRITE:GENERIC_READ,
                      FILE_SHARE_READ|FILE_SHARE_WRITE,&sa,log?CREATE_NEW:OPEN_EXISTING,
                      FILE_ATTRIBUTE_NORMAL,nullptr);
        require(h!=INVALID_HANDLE_VALUE,"cannot open isolated log");
    }
    Descriptor(const Descriptor&)=delete;
    ~Descriptor(){CloseHandle(h);}
};
DWORD invoke(const fs::path& exe,const fs::path& dir,const std::string& action,
             const std::vector<fs::path>& args,const std::string& fault={}){
    Descriptor input(L"NUL",false),out(dir/(action+".out")),err(dir/(action+".err"));
    STARTUPINFOW si{};si.cb=sizeof(si);si.dwFlags=STARTF_USESTDHANDLES;
    si.hStdInput=input.h;si.hStdOutput=out.h;si.hStdError=err.h;
    PROCESS_INFORMATION pi{};
    auto cmd=L"\""+exe.wstring()+L"\"";
    for(const auto& arg:args){
        auto value=arg.wstring();
        require(!value.empty()&&value.back()!=L'\\'&&value.find(L'"')==std::wstring::npos,"invalid argument");
        cmd+=L" \""+value+L"\"";
    }
    require(SetEnvironmentVariableA("QMT_OPT4_FAULT",fault.c_str())!=FALSE,"fault selector");
    require(CreateProcessW(exe.c_str(),cmd.data(),nullptr,nullptr,TRUE,CREATE_NO_WINDOW,
                           nullptr,nullptr,&si,&pi)!=FALSE,"cannot start isolated native runner");
    CloseHandle(pi.hThread);
    DWORD code=0;
    const auto waited=WaitForSingleObject(pi.hProcess,120000);
    if(waited!=WAIT_OBJECT_0){
        TerminateProcess(pi.hProcess,71);
        WaitForSingleObject(pi.hProcess,5000);
    }
    const bool have_code=GetExitCodeProcess(pi.hProcess,&code)!=FALSE;
    CloseHandle(pi.hProcess);
    require(waited==WAIT_OBJECT_0&&have_code,"fault runner exit or timeout");
    return code;
}
enum class Kind { success, stream, blocked, recover, interrupted };
struct Test {
    std::string fault;
    Kind kind;
    std::string message;
};
const std::vector<Test> tests{
    {"short-write",Kind::success,{}},
    {"ack-order",Kind::success,{}},
    {"delay-column",Kind::success,{}},
    {"fail-project",Kind::stream,"injected projection failure"},
    {"fail-column",Kind::stream,"injected column failure"},
    {"ack-duplicate",Kind::stream,"duplicate or corrupt receipt"},
    {"ack-hole",Kind::stream,"injected missing middle receipt"},
    {"ack-corrupt",Kind::stream,"duplicate or corrupt receipt"},
    {"quota",Kind::stream,{}},
    {"cancel",Kind::stream,{}},
    {"checkpoint",Kind::stream,{}},
    {"pg-lock",Kind::blocked,"injected PG lock timeout"},
    {"pg-unknown",Kind::blocked,"injected PG durable reply loss"},
    {"ch-unknown",Kind::recover,"injected CH minute reply loss"},
    {"commit-unknown",Kind::recover,"injected PG queryable reply loss"},
    {"interrupt",Kind::interrupted,{}}
};
struct Harness {
    fs::path exe,base,secret,tape,config,golden;
    J run(const Test& test){
        std::cout<<"running "<<test.fault<<std::endl;
        const auto dir=base/test.fault,cases=dir/"cases";
        require(fs::create_directories(cases),"fresh case required");
        const bool interrupt=test.kind==Kind::interrupted;
        const auto status=invoke(exe,dir,"produce",
            {interrupt?"interrupt":"run",cases,secret,tape,config,"4","shm",golden},
            interrupt?std::string{}:test.fault);
        const DWORD expected=interrupt?86u:(test.kind==Kind::success?0u:1u);
        require(status==expected,"unexpected producer exit "+std::to_string(status));
        if(!test.message.empty()){
            std::ifstream f(dir/"produce.err");
            std::string text{std::istreambuf_iterator<char>(f),std::istreambuf_iterator<char>()};
            require(text.find(test.message)!=std::string::npos,"wrong rejection reason");
        }
        std::string id;
        for(const auto& entry:fs::directory_iterator(cases)){
            require(entry.is_directory()&&!entry.is_symlink()&&id.empty(),"unexpected run directory");
            id=entry.path().filename().string();
        }
        require(id.size()==32&&id.find_first_not_of("0123456789abcdef")==std::string::npos,"missing run");
        const auto run_dir=cases/id,report=run_dir/"report.json";
        auto command=[&](std::string name,std::string mode,DWORD rc){
            const auto got=invoke(exe,dir,name,{mode,cases,secret,id});
            require(got==rc,"unexpected "+name+" status "+std::to_string(got));
        };
        if(status!=0){
            require(!fs::exists(report),"premature terminal report");
            command("before","verify",1);
            if(test.kind==Kind::stream){
                const auto cut=read(run_dir/"storage-failure.json");
                require(cut.at("run")==id&&cut.at("fault")==test.fault&&
                        cut.at("replay_complete")==false&&cut.at("inflight_peak")<=512&&
                        cut.at("completed")<=cut.at("shipped")&&
                        cut.at("shipped")<=cut.at("confirmed_prefix")&&
                        cut.at("confirmed_prefix")<=cut.at("submitted")&&
                        !fs::exists(run_dir/"sealed.json"),"invalid partial evidence");
                if(test.fault=="ack-hole"||test.fault=="ack-corrupt")
                    require(cut.at("unconfirmed")>0,"crossed rejected receipt");
                if(test.fault=="cancel"||test.fault=="checkpoint"||test.fault=="quota")
                    require(cut.at("journal_closed_cleanly")==false,"journal error missing");
                if(test.fault=="checkpoint"||test.fault=="cancel")
                    require(cut.at("confirmed_prefix")==0,"premature durable prefix");
            }else require(fs::exists(run_dir/"sealed.json"),"missing recovery seal");
            if(test.kind==Kind::blocked||test.kind==Kind::stream){
                command("refuse","resume",1);
                require(!fs::exists(report),"incomplete archive was resumed");
                return {{"case",test.fault},{"run",id},{"exit",status},{"expected","rejection"}};
            }
            command("resume1","resume",0);
            command("resume2","resume",0);
            require(read(dir/"resume1.out")==read(dir/"resume2.out"),"resume was not idempotent");
        }
        command("verified","verify",0);
        const auto r=read(report);
        const auto& s=r.at("storage");
        require(r.at("run")==id&&r.at("replay_complete")==true&&r.at("failure").is_null()&&
                r.at("archive_error").is_null()&&r.at("public")==300&&r.at("internal")==300&&
                r.at("prefix").at("queryable_prefix")==302&&s.at("rows")==1302&&
                s.at("digest")=="00043437f4ef292655a36dd33b9ee1bafb7906129dd8c665d55c14a8cc95a3a1",
                "unexpected archived contents");
        if(status==0){
            const auto& d=s.at("diagnostics");
            require(s.at("pipeline_mode")=="split"&&s.at("peak_inflight")<=512&&
                    d.at("injection")==test.fault&&d.at("physical_peak")<=120&&
                    d.at("payload_bytes_peak")<=4194304&&d.at("projection_pending_rows_peak")<=512&&
                    d.at("projection_pending_bytes_peak")<=4194304&&d.at("column_pending_rows_peak")<=1024&&
                    d.at("column_pending_bytes_peak")<=8388608,"storage budget");
            if(test.fault=="delay-column")
                require(d.at("acks_during_first_chunk")>0&&d.at("column_backpressure_us")>0,
                        "delay did not demonstrate polling and backpressure");
        }else require(r.at("recovered")==true,"recovery flag missing");
        return {{"case",test.fault},{"run",id},{"exit",status},
                {"expected",status?"recovery":"success"},{"digest",s.at("digest")}};
    }
};
}
int wmain(int argc,wchar_t** argv)try{
    require(argc==6||argc==7,"qmt-opt4-faults FRESH-DIR SECRET REPLAY CONFIG GOLDEN [case]");
    require(SetEnvironmentVariableA("QMT_OPT4_LEGACY","0")&&SetEnvironmentVariableA("QMT_OPT4_PACK","0"),
            "cannot set storage profile");
    const auto exe=fs::absolute(argv[0]).parent_path()/"qmt-native-run.exe";
    Harness h{exe,fs::absolute(argv[1]),fs::absolute(argv[2]),fs::absolute(argv[3]),
              fs::absolute(argv[4]),fs::absolute(argv[5]).lexically_normal()};
    if(!h.golden.has_filename())h.golden=h.golden.parent_path();
    const std::string selector=argc==7?fs::path(argv[6]).string():"all";
    require(fs::is_regular_file(h.exe)&&fs::is_regular_file(h.secret)&&fs::is_regular_file(h.tape)&&
            fs::is_regular_file(h.config)&&fs::is_directory(h.golden),"missing prerequisite");
    require(fs::create_directories(h.base),"new test directory required");
    J rows=J::array();
    for(const auto& test:tests)if(selector=="all"||selector==test.fault)rows.push_back(h.run(test));
    require(!rows.empty(),"unknown test");
    J summary={{"status","PASS"},{"count",rows.size()},{"cases",rows}};
    std::ofstream out(h.base/"faults.json");out<<summary.dump(2);out.close();
    require(bool(out),"cannot write results");
    std::cout<<summary.dump()<<std::endl;
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<'\n';return 1;}

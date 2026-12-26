// Windows offline replay verification. Reads immutable inputs and expected digests, never imports a Python oracle.
#include "adapters/qmt/sha256.hpp"
#include <nlohmann/json.hpp>
#include <zlib.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
namespace fs = std::filesystem;
using J = nlohmann::json;
using qmt::l1::wire::sha256;
namespace {
struct File {
    HANDLE h;
    File(const fs::path& path,bool output) {
        SECURITY_ATTRIBUTES sa{sizeof(sa),nullptr,TRUE};
        h=CreateFileW(path.c_str(),output?GENERIC_WRITE:GENERIC_READ,FILE_SHARE_READ,&sa,
                      output?CREATE_ALWAYS:OPEN_EXISTING,FILE_ATTRIBUTE_NORMAL,nullptr);
        if(h==INVALID_HANDLE_VALUE)throw std::runtime_error("file open");
    }
    ~File(){CloseHandle(h);}
};
std::string unpack(const fs::path& p) {
    auto file=gzopen_w(p.c_str(),"rb");
    if(!file)throw std::runtime_error("missing gzip input");
    std::string bytes;
    char block[32768]; int n;
    while((n=gzread(file,block,sizeof(block)))>0) {
        bytes.append(block,n);
        if(bytes.size()>64*1024*1024){gzclose(file);throw std::runtime_error("input limit");}
    }
    if(gzclose(file)!=Z_OK||n!=0)throw std::runtime_error("bad gzip");
    return bytes;
}
void run(const fs::path& exe,const fs::path& work) {
    File in(work/"in.jsonl",false),out(work/"out.jsonl",true),err(work/"stderr.txt",true);
    STARTUPINFOW si{};si.cb=sizeof(si);si.dwFlags=STARTF_USESTDHANDLES;
    si.hStdInput=in.h;si.hStdOutput=out.h;si.hStdError=err.h;
    PROCESS_INFORMATION pi{};
    std::wstring cmd=L"\""+exe.wstring()+L"\"";
    if(!CreateProcessW(exe.c_str(),cmd.data(),nullptr,nullptr,TRUE,CREATE_NO_WINDOW,nullptr,nullptr,&si,&pi))
        throw std::runtime_error("cannot launch replay");
    CloseHandle(pi.hThread);
    DWORD code=1;
    if(WaitForSingleObject(pi.hProcess,120000)==WAIT_OBJECT_0)GetExitCodeProcess(pi.hProcess,&code);
    else {TerminateProcess(pi.hProcess,2);WaitForSingleObject(pi.hProcess,5000);}
    CloseHandle(pi.hProcess);
    if(code)throw std::runtime_error("replay failed");
}
// The frozen manifest uses sorted keys, ASCII escaping and the default JSON separators.
void emit(const J& x,std::string& out) {
    if(!x.is_structured()){
        auto v=x.dump(-1,' ',true);
        if(x.is_number_float()){
            const auto pos=v.find_first_of("eE");
            if(pos!=std::string::npos && v.size()==pos+3)v.insert(pos+2,1,'0');
        }
        out+=v;return;
    }
    const bool obj=x.is_object();
    out+=obj?'{':'[';
    for(auto it=x.begin();it!=x.end();++it) {
        if(it!=x.begin())out+=", ";
        if(obj)out+=J(it.key()).dump(-1,' ',true)+": ";
        emit(*it,out);
    }
    out+=obj?'}':']';
}
}
int wmain(int argc,wchar_t** argv) try {
    if(argc!=4)throw std::invalid_argument("qmt-frozen-check p2|p3 evidence-dir fresh-output");
    const bool l2=std::wstring(argv[1])==L"p2";
    if(!l2 && std::wstring(argv[1])!=L"p3")throw std::invalid_argument("mode");
    const fs::path root=argv[2], work=argv[3];
    if(!fs::create_directories(work))throw std::runtime_error("fresh output required");
    auto exe=fs::absolute(argv[0]).parent_path()/(l2?"qmt-l2-replay.exe":"qmt-l1-replay.exe");
    const auto manifest=J::parse(std::ifstream(root/"differential.json"));
    if(manifest.at("baseline")!="9c3c6548c51f20b4a4bb97e730b0687c313955b2" || manifest.at("status")!="PASS")
        throw std::runtime_error("wrong oracle baseline");
    std::set<std::string> names; int steps=0;J rows=J::array();bool pass=true;
    for(const auto& c:manifest.at("cases")){
        std::string name=c.at("name");
        if(fs::path(name).filename()!=fs::path(name)||!names.insert(name).second||c.at("status")!="PASS")
            throw std::runtime_error("invalid scenario");
        auto bytes=unpack(root/"inputs"/(name+".jsonl.gz"));
        if(sha256(bytes)!=c.at("input_sha256").get<std::string>())throw std::runtime_error("input changed: "+name);
        std::ofstream(work/"in.jsonl",std::ios::binary)<<bytes;
        run(exe,work);
        std::ifstream stream(work/"out.jsonl");std::string line,body="[";int count=0;
        while(std::getline(stream,line)){
            if(count++)body+=", ";
            emit(J::parse(line),body);
        }
        auto hash=sha256(body+"]");
        bool ok=count==c.at("steps")&&hash==c.at("expected_sha256").get<std::string>();
        if(!ok){
            if(pass){
                fs::copy_file(work/"in.jsonl",work/"first-input.jsonl");
                fs::copy_file(work/"out.jsonl",work/"first-output.jsonl");
                std::ofstream(work/"first-difference.json")
                    <<J{{"case",name},{"expected",c.at("expected_sha256")},{"actual",hash},{"steps",count}}.dump(2);
            }
            std::cerr<<"mismatch "<<name<<"\n";pass=false;
        }
        rows.push_back({{"name",name},{"steps",count},{"actual_sha256",hash},{"pass",ok}});
        steps+=count;
    }
    pass=pass&&steps==(l2?7572:3659)&&names.size()==(l2?209:40);
    J summary={{"status",pass?"PASS":"FAIL"},{"cases",names.size()},{"steps",steps}};
    std::cout<<summary.dump()<<'\n';summary["results"]=rows;
    std::ofstream(work/"verification.json")<<summary.dump(2);
    return pass?0:1;
} catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 2;}

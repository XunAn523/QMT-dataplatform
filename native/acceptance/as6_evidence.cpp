// Standalone evidence checker. Compile independently of both benchmark builds.
#define NOMINMAX
#include <windows.h>
#include <psapi.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <cmath>
#include <filesystem>
#include <iostream>
#include <fstream>
#include <sstream>
#include <map>
#include <stdexcept>
#include <vector>
#include <string>

namespace {
using J=nlohmann::json;
using T=std::uint64_t;
namespace fs=std::filesystem;
void require(bool condition,const std::string& msg){if(!condition)throw std::runtime_error(msg);}
J load(const fs::path& p){
    std::ifstream in(p);
    require(bool(in),"evidence file missing: "+p.filename().string());
    return J::parse(in);
}
T ft(FILETIME v){return (T(v.dwHighDateTime)<<32)|v.dwLowDateTime;}
J measure(DWORD pid){
    HANDLE process=OpenProcess(PROCESS_QUERY_INFORMATION|PROCESS_VM_READ|SYNCHRONIZE,FALSE,pid);
    require(process!=nullptr,"cannot open benchmark process");
    PROCESS_MEMORY_COUNTERS_EX mem{};
    while(WaitForSingleObject(process,250)==WAIT_TIMEOUT){
        PROCESS_MEMORY_COUNTERS_EX current{};
        if(GetProcessMemoryInfo(process,reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&current),sizeof(current))){
            mem.PeakWorkingSetSize=std::max(mem.PeakWorkingSetSize,current.PeakWorkingSetSize);
            mem.PeakPagefileUsage=std::max(mem.PeakPagefileUsage,current.PeakPagefileUsage);
        }
    }
    IO_COUNTERS counters{};FILETIME begin,end,kernel,user;DWORD exit{};
    require(GetProcessTimes(process,&begin,&end,&kernel,&user)&&GetProcessIoCounters(process,&counters)
        &&GetExitCodeProcess(process,&exit)&&!exit&&mem.PeakWorkingSetSize,"incomplete process evidence");
    CloseHandle(process);
    return {{"pid",pid},{"cpu_seconds",(ft(kernel)+ft(user))/1e7},{"peak_ws",mem.PeakWorkingSetSize},
        {"peak_commit",mem.PeakPagefileUsage},{"read_bytes",counters.ReadTransferCount},
        {"write_bytes",counters.WriteTransferCount},{"begin",ft(begin)},{"end",ft(end)},{"exit",exit}};
}
struct Audit {
    T last_end{};
    J audit(const fs::path& dir,const std::string& name,bool old){
        auto report=load(dir/(name+".json")), resources=load(dir/(name+".resources"));
        const auto run=report.at("run").get<std::string>();
        require(run.size()==32&&run.find_first_not_of("0123456789abcdef")==std::string::npos,"run");
        const auto sub=dir/"cases"/run;
        require(load(sub/"report.json")==report,"receipt mismatch");
        const auto hz=report.at("qpc_frequency").get<T>();
        require(hz&&resources.at("begin").get<T>()>=last_end&&resources.at("exit")==0,"process overlap or exit");
        last_end=resources.at("end").get<T>();
        std::map<std::string,std::vector<double>> us;
        auto add=[&](std::string key,T a,T b){
            require(a&&b>=a,"clock regression: "+key);
            us[key].push_back((b-a)*1e6/hz);
        };
        auto csv=[&](const char* file,size_t columns,size_t count,auto visit){
            std::ifstream input(sub/file);
            std::string line;
            require(bool(std::getline(input,line)),"missing trace");
            size_t i=0;
            while(std::getline(input,line)){
                std::replace(line.begin(),line.end(),',',' ');
                std::istringstream stream(line);std::vector<T> row(columns);
                for(auto& field:row)require(bool(stream>>field),"truncated trace row");
                require(row[0]==i++&&(stream>>std::ws).eof(),"trace ordinal");
                visit(row);
            }
            require(i==count&&input.eof(),"missing samples");
        };
        T start=0,last=0,first=0;
        csv("ticks.csv",old?7:12,4550,[&](const auto& v){
            if(!v[0])start=v[1];
            require(v[1]==start+v[0]*hz/350&&v[1]<=v[2]&&v[2]<=v[3]&&v[3]<=v[4]&&v[4]<=v[5]&&v[5]<=v[6],"schedule or clock");
            require(last<=v[2],"nonmonotonic admission");last=v[2];
            if(v[0]<1050)return;
            if(v[0]==1050)first=v[2];
            add("ready_usable",v[4],v[6]);add("admit_ready",v[2],v[4]);add("admit_usable",v[2],v[6]);
            add("late",v[1],v[2]);add("queue",v[2],v[3]);add("planned_usable",v[1],v[6]);
            if(!old){
                require(v[4]<=v[8]&&v[9]<=v[10]&&v[10]<=v[11],"early confirmation");
                add("merge_wait",v[4],v[7]);add("release_usable",v[7],v[6]);
                add("storage_ack",v[8],v[9]);add("fit_queryable",v[4],v[11]);
            }
        });
        if(!old)csv("l1-ticks.csv",4,300,[&](const auto& v){
            require(v[2]<=v[3],"send before decision");
            add("l1_confirm",v[1],v[2]);add("l1_attempt",v[1],v[3]);
        });
        for(auto& [k,v]:us){
            std::sort(v.begin(),v.end());
            const auto& metric=report.at("latency_us").at(k);
            require(metric.at("n")==v.size(),"distribution size");
            for(auto [q,label]:std::map<double,std::string>{{.5,"p50"},{.95,"p95"},{.99,"p99"},{.999,"p999"},{1,"max"}}){
                double actual=v.at(size_t(std::ceil(v.size()*q))-1);
                require(std::abs(actual-metric.at(label).get<double>())<1e-7,"raw percentile mismatch: "+k);
            }
        }
        T size{};std::ifstream bytes(dir/(name+".bytes"));bytes>>size;
        require(size&&size<166*1024*1024,"case size");
        const double rate=3499.0*hz/(last-first);
        require(rate>349&&rate<351,"admitted rate outside limits");
        resources["actual_rate"]=rate;resources["local_bytes"]=size;
        resources["metrics"]=us.size();resources["run"]=run;
        return resources;
    }
};
}
int main(int argc,char** argv)try{
    if(argc==3&&std::string(argv[1])=="observe"){
        std::cout<<measure(std::stoul(argv[2])).dump()<<std::endl;
        return 0;
    }
    require(argc==2,"usage: qmt-evidence DIR | observe PID");
    Audit audit;J results=J::object();
    for(std::string backend:{"inproc","shm"})for(int i=1;i<=3;++i)for(bool old:{true,false}){
        const auto name=std::to_string(i)+"-"+backend+(old?"-old":"-new");
        results[name]=audit.audit(argv[1],name,old);
    }
    std::cout<<J{{"status","PASS"},{"evidence",results}}.dump()<<std::endl;
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}

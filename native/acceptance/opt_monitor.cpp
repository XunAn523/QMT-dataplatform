// Launch one foreground benchmark in its own Windows job. Its peer is inherited
// by the same job. Poll only that job, never the system-wide process list.
#define NOMINMAX
#include <windows.h>
#include <psapi.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>
namespace fs=std::filesystem;
struct Handle {
    HANDLE h{};
    explicit Handle(HANDLE x=nullptr):h(x){}
    ~Handle(){if(h&&h!=INVALID_HANDLE_VALUE)CloseHandle(h);}
    Handle(const Handle&)=delete;
};
void expect(bool ok,const char* message){if(!ok)throw std::runtime_error(message);}
int wmain(int argc,wchar_t** argv)try{
    expect(argc>=3,"usage: qmt-opt-monitor RESOURCE_JSON PROGRAM ARGS...");
    std::wstring cmd;
    for(int i=2;i<argc;++i){
        std::wstring part=argv[i];
        expect(part.find(L'"')==std::wstring::npos&&!part.ends_with(L"\\"),"invalid argument");
        if(i>2)cmd+=L" ";
        cmd+=L"\""+part+L"\"";
    }
    Handle job(CreateJobObjectW(nullptr,nullptr));
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
    limits.BasicLimitInformation.LimitFlags=JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    expect(SetInformationJobObject(job.h,JobObjectExtendedLimitInformation,&limits,sizeof(limits)),"create job");
    STARTUPINFOW si{};si.cb=sizeof(si);si.dwFlags=STARTF_USESTDHANDLES;
    si.hStdOutput=GetStdHandle(STD_OUTPUT_HANDLE);si.hStdError=GetStdHandle(STD_ERROR_HANDLE);
    si.hStdInput=GetStdHandle(STD_INPUT_HANDLE);
    PROCESS_INFORMATION pi{};
    expect(CreateProcessW(argv[2],cmd.data(),nullptr,nullptr,TRUE,CREATE_NO_WINDOW|CREATE_SUSPENDED,
        nullptr,nullptr,&si,&pi),"launch");
    Handle process(pi.hProcess),thread(pi.hThread);
    if(!AssignProcessToJobObject(job.h,process.h)){
        TerminateProcess(process.h,1);throw std::runtime_error("job denied");
    }
    expect(ResumeThread(thread.h)!=DWORD(-1),"resume");
    struct Usage{Handle process;size_t peak{};bool reader{};};
    std::map<DWORD,Usage> observed;
    size_t simultaneous=0;
    auto deadline=GetTickCount64()+180000;
    for(;;){
        alignas(JOBOBJECT_BASIC_PROCESS_ID_LIST) unsigned char buffer[512]{};
        auto list=reinterpret_cast<JOBOBJECT_BASIC_PROCESS_ID_LIST*>(buffer);
        expect(QueryInformationJobObject(job.h,JobObjectBasicProcessIdList,list,sizeof(buffer),nullptr),"job pids");
        size_t sum=0;
        for(DWORD i=0;i<list->NumberOfProcessIdsInList;++i){
            auto id=DWORD(list->ProcessIdList[i]);auto& e=observed[id];
            if(!e.process.h){
                e.process.h=OpenProcess(PROCESS_QUERY_INFORMATION|PROCESS_VM_READ,FALSE,id);
                wchar_t path[32768];DWORD length=32768;
                if(e.process.h&&QueryFullProcessImageNameW(e.process.h,0,path,&length))
                    e.reader=fs::path(path).filename()==L"qmt-book-local-consumer.exe";
            }
            if(id!=pi.dwProcessId&&!e.reader)continue;
            PROCESS_MEMORY_COUNTERS counters{};
            if(e.process.h&&GetProcessMemoryInfo(e.process.h,&counters,sizeof(counters))){
                sum+=counters.WorkingSetSize;
                e.peak=std::max(e.peak,counters.PeakWorkingSetSize);
            }
        }
        simultaneous=std::max(simultaneous,sum);
        if(WaitForSingleObject(process.h,50)==WAIT_OBJECT_0)break;
        expect(GetTickCount64()<deadline,"job timeout");
    }
    DWORD code=1;expect(GetExitCodeProcess(process.h,&code)&&code==0,"benchmark failed");
    // Job accounting can also include Windows console hosts. Accumulate only
    // the producer and its verified native reader using retained handles.
    ULONGLONG cpu=0;
    auto counts=[](FILETIME t){return ULONGLONG(t.dwHighDateTime)<<32|t.dwLowDateTime;};
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION a{};
    expect(QueryInformationJobObject(job.h,JobObjectBasicAccountingInformation,&a,sizeof(a),nullptr),"job cpu");

    size_t peak=0;DWORD peer=0;
    for(auto& [pid,u]:observed){
        if(pid!=pi.dwProcessId){
            if(!u.reader)continue;
            expect(!peer,"multiple consumers");peer=pid;
        }
        FILETIME c{},e{},k{},user{};
        expect(u.peak&&GetProcessTimes(u.process.h,&c,&e,&k,&user),"missing usage data");
        cpu+=counts(k)+counts(user);peak+=u.peak;
    }
    if(!peer||!observed.count(pi.dwProcessId)){
        std::cerr<<"job active "<<a.ActiveProcesses<<" total "<<a.TotalProcesses<<" sampled "<<observed.size()<<"\n";
        throw std::runtime_error("missing producer or native peer");
    }
    std::ofstream out{fs::path(argv[1])};
    out<<"{\"cpu_ms\":"<<cpu/10000.0
       <<",\"peak_bytes\":"<<peak<<",\"job_total_processes\":"<<a.TotalProcesses<<",\"job_simultaneous_bytes\":"<<simultaneous
       <<",\"owner_pid\":"<<pi.dwProcessId<<",\"peer_pid\":"<<peer<<",\"sample_ms\":50}\n";
    out.close();expect(bool(out),"resource output");
    return 0;
}catch(const std::exception& ex){std::cerr<<"monitor: "<<ex.what()<<"\n";return 1;}

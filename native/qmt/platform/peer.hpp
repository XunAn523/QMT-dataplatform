#pragma once
#include <iostream>
#include "platform/pipeline.hpp"
#include "build_identity.hpp"
#include <array>
#include <charconv>
#include <cstddef>
#include <utility>

namespace qmt::platform {
// One instrumented, out-of-process reader for the fixed AS6 Mock workload.
// This profile produces exactly one public Book per admitted input.
class Peer {
    struct Handle {
        HANDLE value{};
        explicit Handle(HANDLE h=nullptr):value(h){}
        Handle(const Handle&)=delete;
        Handle& operator=(const Handle&)=delete;
        ~Handle(){if(value&&value!=INVALID_HANDLE_VALUE)CloseHandle(value);}
    };
    std::string channel_;
    fs::path dir_;
    Handle process_;
    DWORD pid_{};
    bool collected_{};

    static fs::path executable(){
        std::wstring path(32768,L'\0');
        auto size=GetModuleFileNameW(nullptr,path.data(),static_cast<DWORD>(path.size()));
        require(size&&size<path.size(),"cannot locate native runtime");
        path.resize(size);
        return fs::path(path).parent_path()/L"qmt-book-local-consumer.exe";
    }
    void launch(){
        auto exe=executable();
        std::wstring name(channel_.begin(),channel_.end());
        std::wstring command=L"\""+exe.wstring()+L"\" --channel "+name+L" --gate "+name+
            L".gate --output books.csv --samples-only true --trace trace --ready-file ready.json --timing normal";
        const auto requested=delivery::opt::requested();
        if(requested!="normal")command+=L" --opt-profile "+std::wstring(requested.begin(),requested.end());
        SECURITY_ATTRIBUTES sa{sizeof(SECURITY_ATTRIBUTES),nullptr,TRUE};
        Handle input(CreateFileW(L"NUL",GENERIC_READ,FILE_SHARE_READ|FILE_SHARE_WRITE,&sa,
            OPEN_EXISTING,FILE_ATTRIBUTE_NORMAL,nullptr));
        Handle output(CreateFileW((dir_/"summary.json").c_str(),GENERIC_WRITE,FILE_SHARE_READ,&sa,
            CREATE_NEW,FILE_ATTRIBUTE_NORMAL,nullptr));
        Handle error(CreateFileW((dir_/"stderr.log").c_str(),GENERIC_WRITE,FILE_SHARE_READ,&sa,
            CREATE_NEW,FILE_ATTRIBUTE_NORMAL,nullptr));
        HANDLE handles[]{input.value,output.value,error.value};
        for(auto h:handles)require(h&&h!=INVALID_HANDLE_VALUE,"consumer redirection failed");

        // Only the three standard streams may be inherited, never DB or journal handles.
        SIZE_T bytes=0;
        InitializeProcThreadAttributeList(nullptr,1,0,&bytes);
        require(bytes>0,"cannot size consumer handle list");
        std::vector<std::max_align_t> buffer((bytes+sizeof(std::max_align_t)-1)/sizeof(std::max_align_t));
        auto list=reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(buffer.data());
        require(InitializeProcThreadAttributeList(list,1,0,&bytes)!=FALSE,"consumer handle list failed");
        struct Cleanup {
            LPPROC_THREAD_ATTRIBUTE_LIST list;
            ~Cleanup(){DeleteProcThreadAttributeList(list);}
        } cleanup{list};
        require(UpdateProcThreadAttribute(list,0,PROC_THREAD_ATTRIBUTE_HANDLE_LIST,handles,
                sizeof(handles),nullptr,nullptr)!=FALSE,"consumer inheritance setup failed");
        STARTUPINFOEXW si{};
        si.StartupInfo.cb=sizeof(si);
        si.StartupInfo.dwFlags=STARTF_USESTDHANDLES;
        si.StartupInfo.hStdInput=input.value;
        si.StartupInfo.hStdOutput=output.value;
        si.StartupInfo.hStdError=error.value;
        si.lpAttributeList=list;
        PROCESS_INFORMATION pi{};
        require(CreateProcessW(exe.c_str(),command.data(),nullptr,nullptr,TRUE,
                EXTENDED_STARTUPINFO_PRESENT|CREATE_NO_WINDOW,nullptr,dir_.c_str(),
                &si.StartupInfo,&pi)!=FALSE,"cannot launch qmt-book-local-consumer.exe");
        process_.value=pi.hProcess;
        pid_=pi.dwProcessId;
        CloseHandle(pi.hThread);
    }
    static void header(std::ifstream& file,const char* expected){
        std::string line;
        require(bool(std::getline(file,line))&&line==expected,"consumer trace header mismatch");
    }
    template<size_t N>
    static std::array<uint64_t,N> next(std::ifstream& file){
        std::string line;
        require(bool(std::getline(file,line))&&line.size()<=N*21,"truncated or invalid consumer row");
        std::array<uint64_t,N> row{};
        const char* p=line.data();
        const auto end=p+line.size();
        for(size_t i=0;i<N;++i){
            auto parsed=std::from_chars(p,end,row[i]);
            require(parsed.ec==std::errc{},"invalid consumer timestamp or sequence");
            if(i+1==N)require(parsed.ptr==end,"extra consumer fields");
            else{
                require(parsed.ptr!=end&&*parsed.ptr==',',"missing consumer fields");
                p=parsed.ptr+1;
            }
        }
        return row;
    }
    static void exhausted(std::ifstream& file){
        require(file.peek()==std::char_traits<char>::eof()&&file.eof()&&!file.bad(),"unexpected consumer tail");
    }
public:
    Peer(std::string channel,const fs::path& runDir):
        channel_(std::move(channel)),dir_(fs::absolute(runDir)/"peer"){
        require(!channel_.empty()&&channel_.size()<=175&&channel_.find_first_not_of(
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_")==std::string::npos,
            "invalid consumer channel");
    }
    Peer(const Peer&)=delete;
    Peer& operator=(const Peer&)=delete;
    ~Peer(){
        // On cancellation, reap only the child started by this instance.
        if(process_.value&&WaitForSingleObject(process_.value,250)==WAIT_TIMEOUT){
            TerminateProcess(process_.value,70);
            WaitForSingleObject(process_.value,5000);
        }
    }
    DWORD pid()const noexcept{return pid_;}
    bool alive()const noexcept{return process_.value&&WaitForSingleObject(process_.value,0)==WAIT_TIMEOUT;}
    void start(){
        require(!process_.value&&fs::create_directory(dir_),"fresh peer directory required");
        launch();
        const auto deadline=ticks()+15*delivery::frequency();
        while(ticks()<deadline){
            require(alive(),"consumer exited before handshake, see peer/stderr.log");
            // A newly created ready file may still be empty until its writer closes it.
            std::ifstream file(dir_/"ready.json");
            if(file){
                auto msg=J::parse(file,nullptr,false);
                if(!msg.is_discarded()){
                    require(msg.at("ready")==true&&msg.at("pid")==pid_&&pid_!=GetCurrentProcessId(),
                            "consumer handshake identity mismatch");
                    return;
                }
            }
            Sleep(1);
        }
        throw std::runtime_error("consumer handshake timeout");
    }
    void collect(Output& out){
        require(process_.value&&!collected_&&out.count&&out.count<=65533&&out.items,
                "invalid consumer collection state");
        DWORD code=1;
        require(WaitForSingleObject(process_.value,15000)==WAIT_OBJECT_0&&
                GetExitCodeProcess(process_.value,&code)&&code==0,
                "consumer failed or timed out, see peer/stderr.log");
        auto report=read_json(dir_/"summary.json");
        const auto expected=out.scheduling?out.scheduling->plan.profile:"normal";
        require(report.at("status")=="PASS"&&report.at("pid")==pid_&&report.at("copy")==false&&
                report.at("clock_frequency")==delivery::frequency()&&report.at("source_hash")==QMT_SOURCE_HASH&&
                report.at("timing_profile")==expected&&report.at("records")==out.count+3&&
                report.at("books")==out.count,"consumer process, build, clock or coverage mismatch");

        std::ifstream samples(dir_/"books.csv"),trace(dir_/"trace.receiver.csv");
        header(samples,"sequence,formed_ticks,ready_ticks,received_ticks,input_ordinal");
        header(trace,"sequence,observed_ticks,view_ticks,usable_ticks");
        std::vector<std::pair<uint64_t,uint64_t>> times(out.count);
        uint64_t last=0;
        for(size_t seq=1;seq<=out.count+3;++seq){
            const auto [actual,observed,view,usable]=next<4>(trace);
            require(actual==seq&&observed&&last<=observed&&observed<=view&&view<=usable,
                    "consumer sequence or timestamp regression");
            last=usable;
            // Producer emits Start, Epoch, Books, End. Receiver success requires End.
            // All three controls appear in the trace but never in the Book-only file.
            if(seq<=2||seq==out.count+3)continue;
            const auto [delivered,formed,ready,received,ordinal]=next<5>(samples);
            const auto i=seq-3;
            const auto& w=out.items[i];
            require(delivered==seq&&ordinal==i+2&&w.done.load(std::memory_order_acquire)&&
                    ready==w.ready&&received==view&&w.dequeued<=formed&&formed<=ready&&ready<=observed,
                    "consumer Book identity or clock mismatch");
            require(w.result.outputs.size()==1&&w.result.outputs.front().formed_ticks==formed,
                    "expected one matching public Book per input");
            times[i]={view,usable};
        }
        exhausted(samples);exhausted(trace);
        // Publish measurements only after the terminal frame and both EOFs verified.
        for(size_t i=0;i<out.count;++i){
            out.items[i].view=times[i].first;
            out.items[i].usable=times[i].second;
        }
        if(out.scheduling)out.scheduling->save(dir_.parent_path(),out,report);
        out.books=out.count;
        collected_=true;
    }
};
} // namespace qmt::platform

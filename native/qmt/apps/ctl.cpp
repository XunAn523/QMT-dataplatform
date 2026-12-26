#include "platform/mock_endpoint.hpp"
#include <windows.h>
#include <winhttp.h>
#include <nlohmann/json.hpp>
#include <fstream>
#include <iostream>
#include <set>
#include "adapters/qmt/sha256.hpp"

namespace {
using J=nlohmann::json;
void check(bool ok,const std::string& why){if(!ok)throw std::runtime_error(why);}
struct Handle {
    HINTERNET h;
    explicit Handle(HINTERNET value):h(value){check(h,"HTTP transport unavailable");}
    ~Handle(){WinHttpCloseHandle(h);}
    Handle(const Handle&)=delete;
};
class Client {
    Handle session{WinHttpOpen(L"qmtctl/1",WINHTTP_ACCESS_TYPE_NO_PROXY,nullptr,nullptr,0)};
    Handle local;
    std::wstring header;
public:
    Client(const std::string& key,unsigned short port):local(WinHttpConnect(session.h,L"127.0.0.1",port,0)){
        check(key.size()>=32&&key.find_first_of("\r\n")==std::string::npos,"token required");
        header=L"Authorization: Bearer ";header.append(key.begin(),key.end());header+=L"\r\n";
    }
    J request(const std::string& url,const wchar_t* verb=L"GET",DWORD expected=200,bool auth=true){
        std::wstring target(url.begin(),url.end());
        Handle req(WinHttpOpenRequest(local.h,verb,target.c_str(),nullptr,nullptr,nullptr,WINHTTP_FLAG_ESCAPE_DISABLE));
        DWORD policy=WINHTTP_OPTION_REDIRECT_POLICY_NEVER;
        check(WinHttpSetTimeouts(req.h,2000,2000,3000,5000)&&
              WinHttpSetOption(req.h,WINHTTP_OPTION_REDIRECT_POLICY,&policy,sizeof(policy)),"HTTP options");
        if(expected==101)check(WinHttpSetOption(req.h,WINHTTP_OPTION_UPGRADE_TO_WEB_SOCKET,nullptr,0),"upgrade option");
        check(WinHttpSendRequest(req.h,auth?header.c_str():nullptr,auth?DWORD(header.size()):0,nullptr,0,0,0)&&
              WinHttpReceiveResponse(req.h,nullptr),"server unavailable");
        DWORD code{},size=sizeof(code);
        check(WinHttpQueryHeaders(req.h,WINHTTP_QUERY_STATUS_CODE|WINHTTP_QUERY_FLAG_NUMBER,nullptr,&code,&size,nullptr)
              &&code==expected,"status differs, got "+std::to_string(code));
        if(code==204)return nullptr;
        char buf[16384];std::string data;
        if(code==101){
            Handle socket(WinHttpWebSocketCompleteUpgrade(req.h,0));
            J events=J::array();
            for(;;){
                DWORD n{};WINHTTP_WEB_SOCKET_BUFFER_TYPE kind{};
                check(!WinHttpWebSocketReceive(socket.h,buf,sizeof(buf),&n,&kind),"WebSocket receive failed");
                if(kind==WINHTTP_WEB_SOCKET_CLOSE_BUFFER_TYPE){
                    WinHttpWebSocketClose(socket.h,WINHTTP_WEB_SOCKET_SUCCESS_CLOSE_STATUS,nullptr,0);break;
                }
                check(data.size()+n<=1048576&&events.size()<6,"WebSocket overflow");
                data.append(buf,n);
                if(kind==WINHTTP_WEB_SOCKET_UTF8_MESSAGE_BUFFER_TYPE){
                    events.push_back(J::parse(data).at("event_type"));data.clear();
                }else check(kind==WINHTTP_WEB_SOCKET_UTF8_FRAGMENT_BUFFER_TYPE,"WebSocket type");
            }
            return events;
        }
        for(;;){
            DWORD n{};
            check(WinHttpReadData(req.h,buf,sizeof(buf),&n)&&data.size()+n<=4194304,"read limit");
            if(!n)break;
            data.append(buf,n);
        }
        return J::parse(data);
    }
    J audit(){
        const std::string status="/api/v1/realtime/status";
        const std::string history="/api/v1/realtime/l2/history/snapshots";
        request(status,L"GET",401,false);
        const auto state=request(status);
        check(state.at("replay_complete")==true&&state.at("failure").is_null()&&state.at("archive_error").is_null(),"status");
        auto bars=request("/api/v1/realtime/l1/bars").at("rows");
        std::set<std::string> symbols;
        for(auto& b:bars)symbols.insert(b.at("symbol").get<std::string>());
        check(symbols.size()==100&&bars.size()==300,"bar count");
        for(auto& s:symbols)
            check(request("/api/v1/quote/realtime?symbol="+s).at("last_price")==12,"quote differs");
        auto snapshot=request(history,L"POST");
        const auto token=snapshot.at("snapshot").get<std::string>();
        const auto url=history+"/"+token;
        check(snapshot.at("generation")==state.at("run")&&snapshot.at("coverage").at(0).at("complete_queryable_prefix")==302,"coverage");
        request(url+"?limit=0",L"GET",422);
        J result={{"run",state.at("run")},{"quotes",symbols.size()},{"bars",bars.size()}};
        for(std::string table:{"fit_records","book_outputs"}){
            std::string baseline;
            for(auto limit:{1,32,100}){
                std::string cursor,all;size_t count=0;
                do{
                    const auto page=request(url+"?table="+table+"&limit="+std::to_string(limit)+cursor);
                    for(const auto& record:page.at("rows")){
                        ++count;check(count<=600,"duplicate cursor");
                        if(table=="fit_records")check(record.at("seq")==count,"record order");
                        all+=record.dump()+"\n";
                    }
                    if(page.at("after").is_null())break;
                    check(!page.at("rows").empty(),"stuck cursor");
                    cursor="&after=%5B%22"+token+"%22%2C%22"+table+"%22%2C"+page.at("after").at(2).dump()+"%5D";
                }while(true);
                check(count==(table=="fit_records"?302:600),"truncated result");
                if(baseline.empty())baseline=all;
                check(baseline==all,"page content differs");
                result[table]={{"rows",count},{"canonical_sha256",qmt::l1::wire::sha256(all)}};
            }
        }
        request(url,L"DELETE",204);request(url,L"GET",410);
        for(std::string path:{"bars","l2-book"}){
            auto events=request("/ws/"+path+"?symbol=600000.SH",L"GET",101);
            const std::string kind=path=="bars"?"bar.final":"l2_book";
            check(events==J::array({"control.subscribed",kind,kind,kind,"control.end"}),"WS order");
            result["ws"][path]=events.size();
        }
        return result;
    }
};
}
int main(int argc,char** argv)try{
    if(argc!=3&&argc!=4)throw std::runtime_error("qmtctl status|audit|stop SECRET [18766|18767]");
    const auto port=argc==4?qmt::platform::mock_endpoint(argv[3]):qmt::platform::mock_port;
    std::ifstream input(argv[2]);
    std::string mode=argv[1];
    Client client(J::parse(input).at(mode=="stop"?"control":"bearer").get<std::string>(),port);
    J output;
    if(mode=="audit")output=client.audit();
    else if(mode=="status")output=client.request("/api/v1/realtime/status");
    else if(mode=="stop")output=client.request("/admin/stop",L"POST");
    else throw std::runtime_error("invalid command");
    std::cout<<output.dump()<<std::endl;
    return 0;
}catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}

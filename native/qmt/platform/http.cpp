#include "platform/mock_endpoint.hpp"
#include <boost/asio.hpp>
#include <boost/beast.hpp>
#include "platform/http.hpp"
#include "platform/controller.hpp"
#include <charconv>
namespace qmt::platform {
namespace {
namespace net=boost::asio;
namespace beast=boost::beast;
namespace http=beast::http;
namespace ws=beast::websocket;
using tcp=net::ip::tcp;
using Request=http::request<http::string_body>;
using Response=http::response<http::string_body>;
using Clock=std::chrono::steady_clock;
using Params=std::map<std::string,std::string>;
constexpr std::string_view history="/api/v1/realtime/l2/history/snapshots";
std::string decode(std::string s) {
    std::string out;
    for(size_t i=0;i<s.size();++i){
        if(s[i]!='%'){out+=s[i];continue;}
        require(i+2<s.size(),"invalid escape");
        unsigned int v{};
        auto begin=s.data()+i+1;
        auto parsed=std::from_chars(begin,begin+2,v,16);
        require(parsed.ec==std::errc{}&&parsed.ptr==begin+2&&v>=32,"invalid escape");
        out+=char(v);i+=2;
    }
    return out;
}
Response reply(http::status status,const J& body) {
    Response r{status,11};
    r.keep_alive(false);
    r.set(http::field::content_type,"application/json; charset=utf-8");
    r.set(http::field::cache_control,"no-store");
    if(status!=http::status::no_content)r.body()=body.dump();
    r.prepare_payload();return r;
}
struct Snapshot {std::string symbol;Clock::time_point expires;};
struct Api {
    const Archive& a;
    const std::string token,admin;
    const std::string run;
    std::atomic<bool> stop{};
    std::mutex lock;
    std::map<std::string,Snapshot> active;
    Api(const Archive& ar,const std::string& bearer,const std::string& control):a(ar),token("Bearer "+bearer),admin("Bearer "+control),run(a.report.at("run")){}
    Response route(const Request& req,const std::string& path,Params& args){
        using enum http::status;
        const bool read=req.method()==http::verb::get;
        if(read&&path=="/health")return reply(ok,{{"ready",true},{"mode","native_mock_replay_complete"},
            {"lanes",{{"l1",true},{"l2",true}}}});
        if(read&&path=="/api/v1/quote/realtime"){
            if(!a.quotes.contains(args["symbol"]))return reply(bad_request,{{"error","invalid symbol"}});
            return reply(ok,a.quotes.at(args["symbol"]));
        }
        if(path=="/admin/stop"&&req.method()==http::verb::post){
            if(req[http::field::authorization]!=admin)return reply(forbidden,{{"error","control token required"}});
            stop=true;return reply(ok,{{"stopping",true}});
        }
        if(req[http::field::authorization]!=token)return reply(unauthorized,{{"error","unauthorized"}});
        if(read&&path=="/api/v1/realtime/status")return reply(ok,a.report);
        if(read&&path=="/api/v1/realtime/l1/bars"){
            J list=J::array();
            for(const auto& bar:a.bars)if(args["symbol"].empty()||bar.at("symbol").get<std::string>()==args["symbol"])list.push_back(bar);
            return reply(ok,{{"rows",list}});
        }
        if(path==history&&req.method()==http::verb::post){
            auto symbol=args["symbol"];
            if((!symbol.empty()&&!a.quotes.contains(symbol))||
               (!args["day"].empty()&&args["day"]!=a.records.at(0).at("body").at("request").at("day").get<std::string>()))
                return reply(unprocessable_entity,{{"error","outside snapshot scope"}});
            auto id=unique_id();
            std::lock_guard guard(lock);
            std::erase_if(active,[](const auto& kv){return kv.second.expires<=Clock::now();});
            if(active.size()>=64)return reply(too_many_requests,{{"error","snapshot limit"}});
            active.emplace(id,Snapshot{symbol,Clock::now()+std::chrono::seconds(120)});
            J coverage={{"complete_queryable_prefix",a.records.size()},{"local_durable",a.records.size()},
                        {"gaps",J::array()},{"unknown_tail",false}};
            return reply(ok,{{"snapshot",id},{"generation",run},{"coverage",J::array({coverage})}});
        }
        if(path.starts_with(std::string(history)+"/")){
            auto id=path.substr(history.size()+1);
            std::string filter;
            {
                std::lock_guard guard(lock);
                auto it=active.find(id);
                if(it==active.end()||it->second.expires<=Clock::now())return reply(gone,{{"error","expired snapshot"}});
                if(req.method()==http::verb::delete_){active.erase(it);return reply(no_content,nullptr);}
                filter=it->second.symbol;
            }
            if(!read)return reply(method_not_allowed,nullptr);
            const auto table=args.contains("table")?args["table"]:"book_outputs";
            const auto& data=table=="fit_records"?a.records:a.books;
            require(table=="fit_records"||table=="book_outputs","table");
            size_t i=0,limit=100;
            if(args.contains("limit")){
                auto& v=args["limit"];auto end=v.data()+v.size();
                auto r=std::from_chars(v.data(),end,limit);
                require(r.ec==std::errc{}&&r.ptr==end&&limit>=1&&limit<=500,"limit");
            }
            if(args.contains("after")){
                auto cursor=J::parse(args["after"]);
                require(cursor.is_array()&&cursor.size()==3&&cursor.at(0).get<std::string>()==id&&
                    cursor.at(1).get<std::string>()==table&&cursor.at(2).is_number_unsigned(),"cursor");
                i=cursor.at(2);require(i<=data.size(),"cursor range");
            }
            J list=J::array();
            for(;i<data.size()&&list.size()<limit;++i){
                const auto& x=data.at(i);
                if(!filter.empty()){
                    if(table=="fit_records"){
                        auto& r=x.at("body").at("request");
                        if(!r.contains("input")||r.at("input").at("symbol").get<std::string>()!=filter)continue;
                    }else if(x.at("book").at("symbol").get<std::string>()!=filter)continue;
                }
                list.push_back(x);
            }
            J after=i<data.size()?J::array({id,table,i}):J(nullptr);
            auto response=reply(ok,{{"rows",list},{"after",after}});
            if(args["export"]=="true"){
                response.set(http::field::content_type,"application/x-ndjson");
                if(!after.is_null())response.set("X-QMT-Next-Cursor",after.dump());
                response.body().clear();
                for(const auto& r:list)response.body()+=r.dump()+"\n";
                response.prepare_payload();
            }
            if(response.body().size()>4*1024*1024)return reply(payload_too_large,{{"error","reduce page limit"}});
            return response;
        }
        return reply(not_found,{{"error","not found"}});
    }
    void session(tcp::socket sock){
        DWORD timeout=3000;
        for(auto opt:{SO_RCVTIMEO,SO_SNDTIMEO})
            setsockopt(sock.native_handle(),SOL_SOCKET,opt,reinterpret_cast<char*>(&timeout),sizeof(timeout));
        beast::flat_buffer buffer;
        http::request_parser<http::string_body> parser;
        parser.body_limit(4096);parser.header_limit(8192);
        http::read(sock,buffer,parser);
        auto req=parser.release();
        std::string url(req.target());const auto pos=url.find('?');
        const auto path=url.substr(0,pos);
        try{
            Params args;
            if(pos!=std::string::npos){
                std::istringstream query(url.substr(pos+1));std::string pair;
                while(std::getline(query,pair,'&')){
                    auto sep=pair.find('=');
                    require(sep!=std::string::npos&&args.emplace(pair.substr(0,sep),decode(pair.substr(sep+1))).second,"bad query");
                }
            }
            if(ws::is_upgrade(req)&&req[http::field::authorization]==token&&(path=="/ws/l2-book"||path=="/ws/bars")){
                ws::stream<tcp::socket> socket(std::move(sock));
                socket.read_message_max(4096);socket.accept(req);socket.text(true);
                std::set<std::string> symbols;
                if(!args["symbol"].empty())symbols.insert(args["symbol"]);
                if(symbols.empty()){
                    beast::flat_buffer b;socket.read(b);
                    auto m=J::parse(beast::buffers_to_string(b.data()));
                    if(m.at("op")!="subscribe")return;
                    symbols=m.at("symbols").get<std::set<std::string>>();
                }
                auto send=[&](const J& doc){auto text=doc.dump();socket.write(net::buffer(text));};
                for(auto& s:symbols)if(!a.quotes.contains(s)){send({{"event_type","control.error"},{"reason","INVALID_SUBSCRIPTION"}});return;}
                send({{"event_type","control.subscribed"},{"symbols",symbols},{"mode","mock_snapshot"}});
                if(path=="/ws/bars"){
                    for(auto& r:a.bars)if(symbols.contains(r.at("symbol").get<std::string>()))send({{"event_type","bar.final"},{"bar",r}});
                }else{
                    for(auto& r:a.books)if(r.at("stage")=="public"&&symbols.contains(r.at("book").at("symbol").get<std::string>()))
                        send({{"event_type","l2_book"},{"book",r.at("book")}});
                }
                send({{"event_type","control.end"}});
                socket.close(ws::close_code::normal);
                return;
            }
            auto response=route(req,path,args);
            http::write(sock,response);
        }catch(...){
            if(sock.is_open()){auto response=reply(http::status::unprocessable_entity,{{"error","invalid request"}});http::write(sock,response);}
        }
    }
};
}
void serve(const Archive& a,const std::string& bearer,const std::string& control,unsigned short port){
    require((port==mock_port||port==smoke_port)&&bearer.size()>=32&&control.size()>=32&&bearer!=control,"invalid loopback profile");
    Api api(a,bearer,control);
    net::io_context ctx;
    tcp::acceptor gate(ctx);
    gate.open(tcp::v4());
    BOOL on=TRUE;
    require(!setsockopt(gate.native_handle(),SOL_SOCKET,SO_EXCLUSIVEADDRUSE,reinterpret_cast<char*>(&on),sizeof(on)),"exclusive loopback");
    gate.bind({net::ip::address_v4::loopback(),port});gate.listen(16);gate.non_blocking(true);
    std::atomic<unsigned> count{};
    net::thread_pool pool(4);
    std::cout<<J{{"port",port},{"run",api.run},{"mode","verified_mock_snapshot"}}.dump()<<std::endl;
    while(!api.stop){
        tcp::socket socket(ctx);beast::error_code ec;gate.accept(socket,ec);
        if(ec==net::error::would_block||ec==net::error::try_again){Sleep(2);continue;}
        if(ec)throw beast::system_error(ec);
        if(count>=8)continue;
        ++count;
        net::post(pool,[&api,&count,s=std::move(socket)]()mutable{
            try{api.session(std::move(s));}catch(const std::exception&){}
            --count;
        });
    }
    gate.close();pool.join();
}
}

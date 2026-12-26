#include "storage/journal.hpp"
#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <string_view>
#include <sys/utsname.h>
#include <sys/vfs.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {
namespace fs=std::filesystem;
using namespace qmt::storage;
#define CHECK(cond) do { if(!(cond)) throw std::runtime_error(std::string(__func__)+": "+#cond); } while(false)

Options limits(){
    Options o;
    o.epoch=3;o.stream=7;
    o.max_payload=4096;o.segment_bytes=16384;o.max_log_bytes=65536;
    o.pool_bytes=2*1024*1024;o.queue_bytes=1024*1024;
    o.queue_items=16;o.control_reserve=4;
    return o;
}
Bytes bytes(std::string_view s){return std::as_bytes(std::span(s.data(),s.size()));}
Completion receive(Endpoint& ep){
    auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
    Completion c;
    while(!ep.try_poll(c)){
        CHECK(std::chrono::steady_clock::now()<deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return c;
}
Completion append(Journal& j,std::uint64_t n,std::string_view payload){
    auto& ep=j.endpoint();
    CHECK(ep.try_append({1,n},bytes(payload))==Admission::Accepted);
    auto c=receive(ep);
    CHECK((c.id==RequestId{1,n}));
    return c;
}
void write_fixture(const fs::path& path,Bytes data){
    std::ofstream file(path,std::ios::binary);
    file.write(reinterpret_cast<const char*>(data.data()),data.size());
    file.close();CHECK(file.good());
}
void offline(const fs::path& root){
    auto o=limits();o.recovery_only=true;
    CHECK(fs::create_directory(root));
    auto value=bytes("offline inspection");
    std::vector<std::byte> frame(header_bytes+value.size()+trailer_bytes);
    std::memcpy(frame.data()+header_bytes,value.data(),value.size());
    auto pos=encode_record(frame,value.size(),{1,1},1,o.epoch,o.stream);
    auto cp=encode(Checkpoint{1,0,pos.size,1,o.epoch,o.stream,pos.record_hash});
    auto segment=root/"segment-00000000000000000000.qjl";
    write_fixture(segment,frame);
    write_fixture(root/"checkpoint-b.bin",cp);
    {
        Journal j(root,o);
        CHECK(j.durable_sequence()==1&&!j.unknown_tail());
        CHECK(hash(j.read_verified({1,1}))==hash(value));
    }
    frame.at(header_bytes)^=std::byte{1};
    write_fixture(segment,frame);
    bool rejected=false;
    try{Journal bad(root,o);}catch(const std::runtime_error&){rejected=true;}
    CHECK(rejected);
    fs::create_directory_symlink(root,root.parent_path()/"alias");
    rejected=false;
    try{Journal linked(root.parent_path()/"alias",o);}catch(const std::invalid_argument&){rejected=true;}
    CHECK(rejected);
}

const std::vector<std::string> barriers={
    "before_write","after_write","after_data_flush","after_data_dir_flush",
    "before_checkpoint_write","after_checkpoint_write","after_checkpoint_file_flush",
    "after_checkpoint_flush","before_ack"
};
void ordering(const fs::path& root){
    auto o=limits();o.write_chunk=31;
    std::vector<std::string> observed;
    std::mutex lock;
    o.fault=[&](const char* point){
        std::lock_guard guard(lock);observed.emplace_back(point);
    };
    const std::string payload(4096,'x');
    {
        Journal j(root,o);
        auto c=append(j,1,payload);
        CHECK(c.outcome==Outcome::Durable&&c.position.sequence==1&&c.position.payload_hash==hash(bytes(payload)));
        CHECK(j.close());
    }
    CHECK(observed==barriers);
    o.recovery_only=true;
    Journal j(root,o);
    CHECK(j.durable_sequence()==1&&hash(j.read_verified({1,1}))==hash(bytes(payload)));
}
void cancellation(const fs::path& root){
    auto o=limits();o.write_chunk=31;o.cancel_writes=true;
    {
        Journal j(root,o);
        auto& ep=j.endpoint();
        std::string value(4000,'q');
        std::size_t accepted=0;
        for(unsigned i=1;i<=8;++i){
            if(ep.try_append({2,i},bytes(value))!=Admission::Accepted)break;
            ++accepted;
        }
        CHECK(accepted>0&&!j.close()&&j.failed()&&j.durable_sequence()==0);
        std::size_t unknown=0;
        for(std::size_t i=0;i<accepted;++i){
            auto c=receive(ep);
            CHECK(c.outcome==Outcome::Unknown||c.outcome==Outcome::Failed);
            CHECK(c.error==Error::Io);
            unknown+=c.outcome==Outcome::Unknown;
        }
        CHECK(unknown>0&&ep.outstanding()==0);
    }
    o.recovery_only=true;o.cancel_writes=false;
    Journal j(root,o);
    CHECK(j.durable_sequence()==0&&!j.inspect({2,1}));
}
void filesystem_errors(const fs::path& root){
    auto o=limits();
    {
        Journal j(root,o);
        // The selected checkpoint path becomes unwritable after open.
        // This is a real kernel error even when the test runs as root.
        CHECK(fs::create_directory(root/"checkpoint-b.bin"));
        auto c=append(j,1,"missing checkpoint");
        CHECK(c.outcome==Outcome::Unknown&&c.error==Error::Io);
        CHECK(!j.close()&&j.failed()&&j.durable_sequence()==0);
    }
    CHECK(fs::remove(root/"checkpoint-b.bin")); // Remove only our empty test directory.
    o.recovery_only=true;
    {
        Journal view(root,o);
        CHECK(view.durable_sequence()==0&&view.unknown_tail()&&!view.inspect({1,1}));
    }
    // A read-only descriptor rejects all writes. No outstanding CQE can
    // still reference one of these frames after the error returns.
    auto path=root/"segment-00000000000000000000.qjl";
    auto original=read_at(path,0,8);
    Handle read_only(::open(path.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW));
    LinuxIo io;
    std::array<IoWrite,8> writes{};
    for(std::size_t i=0;i<writes.size();++i){
        writes[i].bytes=bytes("x");writes[i].offset=i;
    }
    bool failed=false;
    try{io.write_all(read_only.get(),writes);}catch(const std::system_error&){failed=true;}
    CHECK(failed);
    for(auto& op:writes)CHECK(!op.submitted&&!op.done&&op.completed==0);
    CHECK(read_at(path,0,8)==original);
}
void crash(const fs::path& root,const std::string& point){
    auto o=limits();
    {
        Journal seed(root,o);
        CHECK(append(seed,1,"acknowledged").outcome==Outcome::Durable);
        CHECK(seed.close());
    }
    // Fork only after the seed's queue, flush worker and ring have gone away.
    const auto pid=::fork();
    CHECK(pid>=0);
    if(pid==0){
        try{
            o.fault=[&](const char* phase){if(point==phase)std::_Exit(86);};
            Journal writer(root,o);
            (void)append(writer,2,"lost reply");
            std::_Exit(87);
        }catch(...){std::_Exit(88);}
    }
    int status=0;pid_t child;
    do{child=::waitpid(pid,&status,0);}while(child<0&&errno==EINTR);
    CHECK(child==pid&&WIFEXITED(status)&&WEXITSTATUS(status)==86);
    const bool checkpoint_written=point=="after_checkpoint_write"||
        point=="after_checkpoint_file_flush"||point=="after_checkpoint_flush"||point=="before_ack";
    const bool tail=!checkpoint_written&&point!="before_write";
    o.recovery_only=true;
    {
        Journal view(root,o);
        CHECK(view.durable_sequence()==(checkpoint_written?2u:1u));
        CHECK(view.unknown_tail()==tail);
        CHECK(hash(view.read_verified({1,1}))==hash(bytes("acknowledged")));
        CHECK(view.inspect({1,2}).has_value()==checkpoint_written);
        if(checkpoint_written)CHECK(hash(view.read_verified({1,2}))==hash(bytes("lost reply")));
    }
    o.recovery_only=false;
    if(tail){
        bool rejected=false;
        try{Journal writer(root,o);}catch(const std::runtime_error& e){
            rejected=std::string_view(e.what()).find("unconfirmed tail")!=std::string_view::npos;
        }
        CHECK(rejected);
    }else{
        Journal writer(root,o);
        auto c=append(writer,2,"lost reply");
        CHECK(c.outcome==Outcome::Durable&&c.position.sequence==2&&writer.durable_sequence()==2);
        CHECK(append(writer,2,"different").error==Error::Conflict);
        CHECK(writer.close());
    }
    std::cout<<"PASS process_exit "<<point<<" recovered="<<(checkpoint_written?2:1)
             <<" unknown_tail="<<tail<<std::endl;
}
} // namespace

int main(int argc,char** argv)try{
    if(argc!=2||!fs::is_directory(argv[1]))throw std::invalid_argument("provide an existing local test directory");
    auto pattern=(fs::absolute(argv[1])/"as7-storage-XXXXXX").string();
    CHECK(::mkdtemp(pattern.data())!=nullptr);
    fs::path root(pattern);
    struct utsname kernel{};struct statfs volume{};
    CHECK(::uname(&kernel)==0&&::statfs(root.c_str(),&volume)==0);
    std::cout<<"backend="<<storage_backend<<" kernel="<<kernel.release<<" fs_magic=0x"<<std::hex
             <<volume.f_type<<std::dec<<" root="<<root<<std::endl;
    offline(root/"offline");
    std::cout<<"PASS offline inspection, corruption and symlink rejection"<<std::endl;
    ordering(root/"nested"/"live");
    std::cout<<"PASS chunked writes, data and checkpoint file/directory ordering"<<std::endl;
    cancellation(root/"cancel");
    std::cout<<"PASS cancelled batch, no durable ACK"<<std::endl;
    filesystem_errors(root/"errors");
    std::cout<<"PASS checkpoint open error and read-only write CQEs"<<std::endl;
    for(const auto& point:barriers)crash(root/point,point);
    std::cout<<"PASS Linux storage contracts, "<<barriers.size()<<" process exits"<<std::endl;
    return 0;
}catch(const qmt::storage::UringUnsupported& e){
    std::cerr<<"UNSUPPORTED "<<e.what()<<'\n';return 77;
}catch(const std::exception& e){std::cerr<<"FAIL "<<e.what()<<'\n';return 1;}

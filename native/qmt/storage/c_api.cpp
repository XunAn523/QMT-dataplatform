#include "storage/c_api.h"
#include "storage/journal.hpp"
#include "build_identity.hpp"
#include <string>

namespace {
using namespace qmt::storage;
thread_local std::string last_error;
struct Owner {std::unique_ptr<Journal> journal;std::uint64_t epoch{},stream{};bool closed{},recovery{};};
Owner& owner(void* handle){if(!handle)throw std::invalid_argument("null storage handle");return *static_cast<Owner*>(handle);}
Endpoint& endpoint(void* handle){auto& v=owner(handle);if(v.closed||v.recovery)throw std::logic_error("storage endpoint closed/offline");return v.journal->endpoint();}
void complete(qmt_storage_completion_v1* result,RequestId id,const Position& p,std::uint64_t epoch,std::uint64_t stream,
              Outcome outcome=Outcome::Durable,Error error=Error::None){
    if(!result)throw std::invalid_argument("null completion destination");
    *result={1,id.hi,id.lo,epoch,stream,p.sequence,p.segment,p.offset,p.size,
             static_cast<std::uint64_t>(outcome),static_cast<std::uint64_t>(error),{}, {}};
    std::memcpy(result->payload_sha256,p.payload_hash.data(),32);
    std::memcpy(result->record_sha256,p.record_hash.data(),32);
}
template<class F> int call(F&& fn) noexcept {
    try{last_error.clear();return fn();}catch(const std::exception& e){last_error=e.what();return -1;}
    catch(...){last_error="unknown storage exception";return -1;}
}
}
static_assert(sizeof(qmt_storage_options_v1)==112);
static_assert(sizeof(qmt_storage_completion_v1)==152);
uint64_t qmt_storage_abi_version(void){return 1;}
const char* qmt_storage_build(void){return QMT_SOURCE_HASH;}
const char* qmt_storage_last_error(void){return last_error.c_str();}
void* qmt_storage_open(const char* root,const qmt_storage_options_v1* in){
    try{
        last_error.clear();
        if(!root||!*root||!in||in->version!=1||in->bytes!=sizeof(*in)||in->recovery_only>1)
            throw std::invalid_argument("storage ABI configuration");
        Options o;o.epoch=in->epoch;o.stream=in->stream;o.max_payload=in->max_payload;o.segment_bytes=in->segment_bytes;
        o.pool_bytes=in->pool_bytes;o.queue_bytes=in->queue_bytes;o.queue_items=in->queue_items;o.control_reserve=in->control_reserve;
        o.max_records=in->max_records;o.max_log_bytes=in->max_log_bytes;o.group_window=std::chrono::microseconds(in->group_window_us);
        o.recovery_only=in->recovery_only!=0;
        auto value=std::make_unique<Owner>();value->epoch=o.epoch;value->stream=o.stream;value->recovery=o.recovery_only;
        value->journal=std::make_unique<Journal>(std::filesystem::path(std::u8string(reinterpret_cast<const char8_t*>(root))),o);return value.release();
    }catch(const std::exception& e){last_error=e.what();return nullptr;}catch(...){last_error="unknown storage open exception";return nullptr;}
}
int qmt_storage_try_append(void* handle,uint64_t hi,uint64_t lo,const void* data,uint64_t bytes,int control){
    return call([&]{if((!data&&bytes)||(control!=0&&control!=1))throw std::invalid_argument("append buffer/control");
        return static_cast<int>(endpoint(handle).try_append({hi,lo},{static_cast<const std::byte*>(data),static_cast<std::size_t>(bytes)},control!=0));});
}
int qmt_storage_try_read(void* handle,uint64_t hi,uint64_t lo,void* data,uint64_t bytes){
    return call([&]{if(!data&&bytes)throw std::invalid_argument("read buffer");
        return static_cast<int>(endpoint(handle).try_read({hi,lo},{static_cast<std::byte*>(data),static_cast<std::size_t>(bytes)}));});
}
int qmt_storage_try_poll(void* handle,qmt_storage_completion_v1* result){
    return call([&]{if(!result)throw std::invalid_argument("null completion destination");auto& v=owner(handle);
        if(v.recovery)throw std::logic_error("offline journal has no completion endpoint");
        Completion c;if(!v.journal->endpoint().try_poll(c))return 0;
        complete(result,c.id,c.position,c.epoch,c.stream,c.outcome,c.error);return 1;});
}
int qmt_storage_inspect(void* handle,uint64_t hi,uint64_t lo,qmt_storage_completion_v1* result){
    return call([&]{auto& v=owner(handle);auto p=v.journal->inspect({hi,lo});if(!p)return 0;
        complete(result,{hi,lo},*p,v.epoch,v.stream);return 1;});
}
int qmt_storage_failed(void* handle){return call([&]{return owner(handle).journal->failed()?1:0;});}
int qmt_storage_close(void* handle){return call([&]{auto& v=owner(handle);auto good=v.journal->close();v.closed=true;return good?1:0;});}
void qmt_storage_destroy(void* handle){delete static_cast<Owner*>(handle);}

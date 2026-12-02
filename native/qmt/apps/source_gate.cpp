#include "delivery/source_gate.hpp"
#include "build_identity.hpp"
using qmt::delivery::SourceGate;
extern "C" {
__declspec(dllexport) const char* qmt_gate_build()noexcept{return QMT_SOURCE_HASH;}
__declspec(dllexport) void* qmt_gate_create(const char* name)noexcept{try{return new SourceGate(name,true);}catch(...){return nullptr;}}
__declspec(dllexport) int qmt_gate_ready(void* handle)noexcept{try{static_cast<SourceGate*>(handle)->ready();return 0;}catch(...){return -1;}}
__declspec(dllexport) void qmt_gate_revoke(void* handle)noexcept{if(handle)static_cast<SourceGate*>(handle)->revoke();}
__declspec(dllexport) unsigned qmt_gate_state(void* handle)noexcept{return handle?static_cast<SourceGate*>(handle)->state():2;}
__declspec(dllexport) void qmt_gate_close(void* handle)noexcept{delete static_cast<SourceGate*>(handle);}
}

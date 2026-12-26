#pragma once
#include <nlohmann/json.hpp>
#include <string>

namespace qmt::platform {
struct Archive;
void serve(const Archive&,const std::string& bearer,const std::string& control,unsigned short port);
}

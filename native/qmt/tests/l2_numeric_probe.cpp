// Test transport only; this executable is not linked into the application.
#include "adapters/qmt/l2_json.hpp"
#include <iostream>
using namespace qmt::l2;
namespace wire=qmt::l2::wire;
int main() {
    try {
        std::string line;
        while(std::getline(std::cin,line)) {
            const auto in=wire::json::parse(line);const auto value=wire::number(in.at("number"));wire::json out={{"repr",value.repr()}};
            if(in.contains("scale")) {
                try { out["shares"]=wire::number(shares(value,in.at("scale"))); }
                catch(const std::invalid_argument&) { out["shares"]=nullptr; }
            }
            if(in.contains("tick")) {
                try { PriceGrid grid(in.at("tick"));auto key=grid.key(value,in.value("allow_zero",false));out["key"]=wire::number(key);out["price"]=wire::number(grid.price(key)); }
                catch(const std::invalid_argument&) { out["key"]=nullptr;out["price"]=nullptr; }
            }
            std::cout<<out.dump()<<'\n';
        }
        return 0;
    } catch(const std::exception& e) { std::cerr<<e.what()<<'\n';return 2; }
}

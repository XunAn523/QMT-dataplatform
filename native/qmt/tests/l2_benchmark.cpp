// Facts and configuration are decoded before the timed apply/snapshot loop.
#include "adapters/qmt/l2_json.hpp"
#include <chrono>
#include <fstream>
#include <iostream>
namespace wire=qmt::l2::wire;
int main(int argc,char** argv) {
    try {
        if(argc!=2)throw std::invalid_argument("workload file required");
        std::ifstream file(argv[1]);auto workload=wire::json::parse(file);
        auto config=workload.at("config");qmt::l2::Engine engine(wire::policy(config.at("policy")),wire::limits(config.at("limits")));
        std::vector<qmt::l2::Input> events;
        for(const auto& in:workload.at("inputs"))events.push_back(wire::input(in));
        std::uint64_t outputs=0;double checksum=0;
        auto start=std::chrono::steady_clock::now();
        for(const auto& in:events)if(auto book=engine.apply(in)) { ++outputs;checksum+=book->bids[0].quantity.real(); }
        const double seconds=std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count();
        std::cout<<wire::json{{"seconds",seconds},{"events",events.size()},{"outputs",outputs},{"checksum",wire::number(qmt::l2::Number(checksum))},{"state",wire::state(engine)}}.dump()<<'\n';
        return 0;
    } catch(const std::exception& e) { std::cerr<<e.what()<<'\n';return 2; }
}

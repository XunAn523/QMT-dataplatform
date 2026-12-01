#pragma once
#include "adapters/qmt/l1_json.hpp"
#include "l1/publication.hpp"
namespace qmt::l1::wire {
inline json publication_probe(const json &v, std::set<std::string> &used) {
    auto current = bar(v.at("current"));
    json attempts = json::array(), persisted = json::array();
    PublicationPorts ports;
    ports.reserve = [&](const Bar &b, const std::vector<std::string> &periods) {
        if (v.value("gate_error", false))
            throw std::runtime_error("gate failure");
        std::vector<bool> result;
        for (auto &p : periods)
            result.push_back(used.insert(json{{"trading_date", b.day},
                                              {"symbol", b.symbol},
                                              {"period", p},
                                              {"label_ns", b.label}}
                                             .dump())
                                 .second);
        return result;
    };
    ports.history = [&](const Bar &, int) {
        auto error = v.value("history_error", "");
        if (!error.empty())
            throw std::runtime_error(error);
        std::vector<Bar> rows;
        for (auto &b : v.at("history"))
            rows.push_back(bar(b));
        return rows;
    };
    ports.send = [&](const std::string &period, const Bar &b, const std::optional<Rollup> &value) {
        attempts.push_back({{"period", period}, {"value", value ? rollup(*value) : bar(b)}});
        if (v.value("send_throw", false))
            throw std::runtime_error("send failed");
        return v.value("send_success", true);
    };
    ports.persist = [&](const Bar &b) {
        persisted.push_back(bar(b));
        if (v.value("persist_throw", false))
            throw std::runtime_error("persist failed");
        return v.value("persist_success", true);
    };
    auto r = emit(current, ports);
    return {{"emission",
             {{"sent", r.sent},
              {"suppressed", r.suppressed},
              {"errors", r.errors},
              {"persistence_queued", r.queued}}},
            {"attempts", attempts},
            {"persisted", persisted},
            {"used", used}};
}
} // namespace qmt::l1::wire

#include "adapters/qmt/l1_json.hpp"
#include "adapters/qmt/l1_projection.hpp"
#include "adapters/qmt/l1_public_document.hpp"
#include "adapters/qmt/l1_publication_probe.hpp"
#include "adapters/qmt/l1_session_json.hpp"
#ifdef QMT_SQLITE_ORACLE
#include "adapters/qmt/l1_sqlite.hpp"
#endif
#include "build_identity.hpp"
#include <iostream>
#include <memory>
using namespace qmt::l1;
namespace wire = qmt::l1::wire;
using wire::json;
int main(int argc, char **argv) {
    if (argc == 2 && std::string(argv[1]) == "--version") {
        std::cout << json{{"schema", "qmt.l1.build.v1"},
                          {"source_hash", QMT_SOURCE_HASH},
                          {"compiler", QMT_COMPILER},
                          {"mpdecimal", mpd_version()},
                          {"mode", "offline_only"}}
                         .dump()
                  << '\n';
        return 0;
    }
    if (argc != 1)
        return 2;
    std::unique_ptr<Auction> auction;
    std::unique_ptr<SourceClock> clock;
#ifdef QMT_SQLITE_ORACLE
    std::unique_ptr<wire::SqliteStore> store;
#endif
    std::set<std::string> used;
    try {
        std::string line;
        char c;
        while (true) {
            line.clear();
            while (std::cin.get(c) && c != '\n') {
                if (line.size() >= 16 * 1024 * 1024)
                    throw std::invalid_argument("offline frame limit exceeded");
                line += c;
            }
            if (line.empty() && !std::cin)
                break;
            auto v = json::parse(line, [](int depth, json::parse_event_t, json &) {
                if (depth > 64)
                    throw std::invalid_argument("offline JSON depth exceeded");
                return true;
            });
            json result = nullptr, error = nullptr;
            auto op = v.at("op").get<std::string>();
            try {
                if (op == "fact_wire") {
                    auto f=wire::fact(v.at("fact"));
                    if(v.value("validate",false)) validate_fact(f,f.symbol);
                    result=wire::fact(f,v.value("plain",false));
                } else if (op == "decimal") {
                    auto a = wire::decimal(v.at("a"));
                    auto operation = v.at("operation").get<std::string>();
                    auto p = v.value("precision", 28);
                    if (p < 1 || p > 1000)
                        throw std::invalid_argument("bounded precision required");
                    if (operation == "str")
                        result = a.str();
                    else if (operation == "validate") {
                        validate_decimal(a, v.value("positive", false));
                        result = true;
                    } else {
                        auto b = wire::decimal(v.at("b"));
                        if (operation == "cmp")
                            result = a == b ? 0 : a < b ? -1 : 1;
                        else {
                            auto f = operation == "add"      ? mpd_qadd
                                     : operation == "sub"    ? mpd_qsub
                                     : operation == "mul"    ? mpd_qmul
                                     : operation == "div"    ? mpd_qdiv
                                     : operation == "scaleb" ? mpd_qscaleb
                                                             : nullptr;
                            if (!f)
                                throw std::invalid_argument("numeric operation");
                            result = wire::decimal(a.operation(b, f, p));
                        }
                    }
                } else if (op == "project")
                    result =
                        wire::project(v.at("raw"), v.at("unit_contract"), v.value("zero_counters", false));
#ifdef QMT_SQLITE_ORACLE
                else if (op == "store_open") {
                    store = std::make_unique<wire::SqliteStore>(v.at("path"), v.at("identity"));
                    result = store->inspect();
                } else if (op.starts_with("store_")) {
                    if (!store)
                        throw std::invalid_argument("store required");
                    if (op == "store_inject")
                        store->inject(v.value("crash", ""), v.value("failure", ""));
                    else if (op == "store_append") {
                        std::vector<Fact> facts;
                        for (auto &f : v.at("facts"))
                            facts.push_back(wire::fact(f));
                        result = store->append_group(facts, wire::integer(v.at("minute")),
                                                     v.value("max_items", 100000u),
                                                     v.value("max_bytes", 64u * 1024 * 1024));
                    } else if (op == "store_snapshot") {
                        auto [facts, digest] = store->snapshot(v.at("symbol"), wire::integer(v.at("minute")));
                        result = {{"digest", digest}, {"facts", json::array()}};
                        for (auto &f : facts)
                            result["facts"].push_back(wire::fact(f));
                    } else if (op == "store_stage")
                        store->stage(wire::bar(v.at("bar")), wire::integer(v.at("minute")), v.at("digest"),
                                     v.value("publish", true));
                    else if (op == "store_build") {
                        auto w = wire::window(v.at("window"));
                        auto [facts, digest] = store->snapshot(w.symbol, w.start / MINUTE);
                        w.facts = std::move(facts);
                        auto built = build_minute(w);
                        result = wire::minute(built);
                        if (built.bar) {
                            built.bar->revision = wire::integer(v.value("revision", json(1)));
                            store->stage(*built.bar, w.start / MINUTE, digest, v.value("publish", true));
                        }
                    } else if (op == "store_deliver")
                        result = store->deliver(v.value("send_success", true), v.value("send_throw", false));
                    else if (op == "store_commit_history")
                        result = store->commit_history(v.at("key"), v.at("digest"));
                    else if (op == "store_ack")
                        result = store->acknowledge(v.at("key"), v.at("digest"));
                    else if (op == "store_checkpoint") {
                        store->checkpoint(v.at("key"), v.at("value"));
                        result = true;
                    } else if (op == "store_get")
                        result = store->get(v.at("key"));
                    else if (op == "store_lunch_recover")
                        result = store->consume_lunch(v.at("key"), wire::integer(v.at("now_ns")),
                                                      [&](const json &value) {
                                                          auto args = v;
                                                          args["value"] = value;
                                                          return wire::lunch_recover(args);
                                                      });
                    else if (op == "store_cleanup")
                        store->cleanup(wire::integer(v.at("observed")));
                    else if (op == "store_inspect")
                        result = store->inspect();
                    else
                        throw std::invalid_argument("unknown store operation");
                }
#endif
                else if (op == "public_bar")
                    result = wire::public_document(wire::bar(v.at("bar")), v.value("period", "1m"));
                else if (op == "emit")
                    result = wire::publication_probe(v, used);
                else if (op == "afternoon")
                    result = wire::pm(v);
                else if (op == "bridge_observe")
                    result =
                        wire::bridge_observe(v.at("saved"), v.at("proof"), v.at("anchor"), v.at("identity"),
                                             v.at("unit_contract"), wire::integer(v.at("pm_start")));
                else if (op == "bridge_freeze")
                    result = wire::bridge_freeze(v.at("saved"), wire::fact(v.at("fact")));
                else if (op == "bridge_covers")
                    result = wire::bridge_covers(v.at("saved"), v.at("anchor"), wire::fact(v.at("fact")),
                                                 v.at("identity"));
                else if (op == "lunch_checkpoint")
                    result = wire::lunch_checkpoint(v);
                else if (op == "lunch_recover")
                    result = wire::lunch_recover(v);
                else if (op == "minute")
                    result = wire::minute(build_minute(wire::window(v.at("window"))));
                else if (op == "rollup") {
                    std::vector<Bar> history;
                    for (auto &b : v.at("history"))
                        history.push_back(wire::bar(b));
                    result = wire::rollup(build_rollup(
                        wire::integer(v.at("start_ns")), v.at("period_minutes"), history,
                        wire::bar(v.at("current")), v.at("include_opening_auction").get<bool>()));
                } else if (op == "no_update")
                    result =
                        no_update_checks(v.at("symbol"), wire::maybe_fact(v.at("baseline")),
                                         wire::maybe_fact(v.at("following")), wire::integer(v.at("start_ns")),
                                         wire::integer(v.at("end_ns")), wire::integer(v.at("generation")));
                else if (op == "carry") {
                    auto b = carry_forward(wire::maybe_fact(v.at("baseline")), v.at("symbol"),
                                           wire::integer(v.at("start_ns")), wire::integer(v.at("end_ns")),
                                           wire::integer(v.at("generation")), v.at("unit_contract"),
                                           wire::integer(v.value("revision", json(1))));
                    result = b ? wire::bar(*b) : json(nullptr);
                } else if (op == "clock_config") {
                    clock = std::make_unique<SourceClock>(wire::clock(v));
                    result = true;
                } else if (op == "clock_observe") {
                    if (!clock)
                        throw std::invalid_argument("clock required");
                    result = clock->observe(wire::integer(v.at("time")), v.at("symbol"),
                                            v.contains("serial")
                                                ? std::optional<Time>(wire::integer(v.at("serial")))
                                                : std::nullopt);
                } else if (op == "clock_restore") {
                    if (!clock)
                        throw std::invalid_argument("clock required");
                    wire::restore_clock(*clock, v.at("checkpoint"));
                } else if (op == "auction_config") {
                    auction = std::make_unique<Auction>(wire::auction(v));
                    result = true;
                } else if (op == "auction_restore")
                    auction = std::make_unique<Auction>(wire::restore_auction(v.at("checkpoint")));
                else if (op.starts_with("auction_")) {
                    if (!auction)
                        throw std::invalid_argument("auction required");
                    if (op == "auction_accept")
                        result = auction->accept(wire::fact(v.at("fact")));
                    else if (op == "auction_zero")
                        result = auction->zero(wire::zero(v.at("proof")));
                    else if (op == "auction_reference")
                        result = auction->reference(wire::fact(v.at("fact")));
                    else if (op == "auction_gap")
                        auction->gap();
                    else if (op == "auction_finish") {
                        auto b = auction->finish(v.at("confirmed").get<bool>());
                        result = b ? wire::bar(*b) : json(nullptr);
                    } else
                        throw std::invalid_argument("unknown auction operation");
                } else
                    throw std::invalid_argument("unknown L1 operation");
            } catch (const std::exception &e) {
                error = e.what();
            }
            json state = json::object();
            if (clock)
                state["clock"] = wire::clock(*clock);
            if (auction) {
                state["auction"] = wire::auction(*auction);
                state["finished"] = auction->finished;
                if (auction->final_reasons_set)
                    state["final_reasons"] = auction->final_reasons;
            }
            std::cout << json{{"result", result}, {"error", error}, {"state", state}}.dump() << std::endl;
            if (!std::cout)
                throw std::runtime_error("output failed");
        }
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 2;
    }
}

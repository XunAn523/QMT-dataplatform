// OPT1 differential regression. No provider, service, database or clocks
// from an earlier run are needed. All corruptions live in private strings.
#include "platform/raw_l2_adapter.hpp"
#include "platform/pace.hpp"
#include <bit>
#include <iostream>
#include <typeinfo>

namespace {
namespace l2 = qmt::l2;
namespace wire = qmt::l2::wire;
using namespace qmt::platform;

std::string where;
std::size_t checks{}, rejected{}, resumed{}, noncanonical{};
void check(bool value, const std::string& field) {
    ++checks;
    if (!value) throw std::runtime_error(field);
}

bool exact(const l2::Number& a, const l2::Number& b) {
    if (a.floating() != b.floating() || a.small() != b.small() || a.boolean() != b.boolean()) return false;
    if (a.floating()) return std::bit_cast<uint64_t>(a.real()) == std::bit_cast<uint64_t>(b.real());
    return a.integer() == b.integer();
}
bool exact(const std::optional<l2::Number>& a, const std::optional<l2::Number>& b) {
    return a.has_value() == b.has_value() && (!a || exact(*a, *b));
}
void levels(const std::vector<l2::Level>& a, const std::vector<l2::Level>& b, const std::string& side) {
    check(a.size() == b.size(), side + ".size");
    for (std::size_t i = 0; i < a.size(); ++i) {
        const auto label = side + "[" + std::to_string(i) + "]";
        check(exact(a[i].price, b[i].price), label + ".price");
        check(exact(a[i].quantity, b[i].quantity), label + ".quantity");
    }
}
void same(const l2::Input& a, const l2::Input& b) {
#define SAME(field) check(a.field == b.field, #field)
    SAME(source); SAME(session); SAME(symbol); SAME(exchange); SAME(revision);
    SAME(event_id); SAME(payload_hash); SAME(generation); SAME(sequence);
    SAME(feed_sequence); SAME(received); SAME(feed); SAME(legacy_update_time);
    check(a.event.has_value() == b.event.has_value(), "event presence");
    if (!a.event) return;
    SAME(event->time); SAME(event->kind); SAME(event->order_id);
    SAME(event->buy_id); SAME(event->sell_id); SAME(event->direction);
    SAME(event->order_type); SAME(event->trade_flag); SAME(event->trade_type);
#undef SAME
    check(exact(a.event->price, b.event->price), "event.price");
    check(exact(a.event->quantity, b.event->quantity), "event.quantity");
    levels(a.event->bids, b.event->bids, "bids");
    levels(a.event->asks, b.event->asks, "asks");
}

J body(const J& row) {
    return J::parse(decode64(row.at("fact").at("raw_payload_base64")));
}
l2::Input original(const J& row) {
    const auto& f = row.at("fact");
    const auto bytes = decode64(f.at("raw_payload_base64"));
    check(sha256(bytes) == f.at("payload_hash_sha256").get<std::string>(), "original payload hash");
    return normalize(f, J::parse(bytes));
}
J pack(J row, const std::string& bytes) {
    DWORD count = 0;
    const auto flags = CRYPT_STRING_BASE64 | CRYPT_STRING_NOCRLF;
    auto* data = reinterpret_cast<const BYTE*>(bytes.data());
    check(CryptBinaryToStringA(data, static_cast<DWORD>(bytes.size()), flags, nullptr, &count) != 0,
          "base64 size");
    std::string encoded(count, '\0');
    check(CryptBinaryToStringA(data, static_cast<DWORD>(bytes.size()), flags, encoded.data(), &count) != 0,
          "base64 encode");
    encoded.resize(count);
    row["fact"]["raw_payload_base64"] = std::move(encoded);
    row["fact"]["payload_hash_sha256"] = sha256(bytes);
    return row;
}
J frame(J row, std::size_t global, std::size_t feed) {
    row["fact"]["source_sequence"] = global;
    row["fact"]["feed_sequence"] = feed;
    return row;
}

struct Pair {
    RawL2Adapter ref, opt;
    Pair(const Tape& tape, const l2::Policy& p) : ref(tape, p, false), opt(tape, p, true) {}
    std::pair<InputTiming, InputTiming> good(const std::string& line, const l2::Input& expected) {
        InputTiming a{}, b{};
        const auto sequence = expected.sequence.convert_to<std::size_t>();
        ref.accept(line, sequence, expected.event_id, a);
        opt.accept(line, sequence, expected.event_id, b);
        check(!a.fast, "reference used fast path");
        for (const auto* m : {&a, &b}) {
            check(m->received && m->received <= m->envelope && m->envelope <= m->payload &&
                  m->payload <= m->parsed && m->parsed <= m->normal, "adapter clock order");
            same(expected, m->decoded);
        }
        return {std::move(a), std::move(b)};
    }
    void bad(const std::string& line, std::size_t sequence, const std::string& id,
             const std::string& expected) {
        auto failure = [&](RawL2Adapter& adapter) -> std::pair<std::string, std::string> {
            InputTiming m{};
            try {
                adapter.accept(line, sequence, id, m);
            } catch (const std::exception& e) {
                check(!m.normal, "rejected frame marked normal");
                return {typeid(e).name(), e.what()};
            }
            throw std::runtime_error("malformed input accepted");
        };
        const auto a = failure(ref), b = failure(opt);
        check(a == b, "first exception differs: " + a.second + " / " + b.second);
        check(!a.second.empty() && a.second.find(expected) != std::string::npos, "wrong failure: " + a.second);
        ++rejected;
    }
};

// Hold previous results until the adapter and all its scratch buffers have
// advanced. The tape's L2 sequence is not its position in the mixed tape.
void replay(const Tape& tape, const l2::Policy& p, bool expanded, J& summary) {
    Pair pair(tape, p);
    std::map<std::string, std::size_t> count, fast, measured;
    std::vector<l2::Input> saved;
    saved.reserve(tape.l2_count);
    std::size_t index = 0, source = 0;
    for (const auto& item : tape.events) {
        if (std::holds_alternative<Barrier>(item)) continue;
        ++source;
        const auto* loaded = std::get_if<l2::Input>(&item);
        if (!loaded) continue;
        where = "source_sequence=" + std::to_string(source);
        const auto& line = tape.raw.at(source - 1);
        const auto baseline = original(J::parse(line));
        same(baseline, *loaded);
        check(baseline.sequence == source && baseline.event && qmt::l1::day_of(baseline.event->time) == tape.day,
              "mixed sequence / day");
        auto [a, b] = pair.good(line, baseline);
        auto kind = l2::feed_name(b.decoded.feed);
        ++count[kind];
        if (b.fast) ++fast[kind];
        if (index >= 1050) {
            check(b.fast && b.decoded.feed == l2::Feed::Quote, "formal snapshot missed fast path");
            ++measured[b.decoded.symbol];
        }
        saved.emplace_back(std::move(b.decoded));
        ++index;
    }
    check(index == tape.l2_count && source == tape.raw.size(), "incomplete replay");
    check(count["l2_quote"] == (expanded ? 4350u : 100u) &&
          count["l2_order"] == 100 && count["l2_transaction"] == 100, "feed mix");
    if (expanded) {
        check(measured.size() == 100, "formal symbols");
        for (const auto& [symbol, n] : measured) check(n == 35, "formal count for " + symbol);
    }
    index = 0;
    for (const auto& item : tape.events) {
        if (const auto* in = std::get_if<l2::Input>(&item)) {
            where = "retained input " + std::to_string(index);
            same(*in, saved.at(index++));
        }
    }
    std::string bytes;
    for (const auto& line : tape.raw) bytes += line + "\n";
    check(sha256(bytes) == tape.digest, "original bytes changed");
    summary[expanded ? "expanded" : "mixed"] = {
        {"inputs", index}, {"feed", count}, {"fast", fast}, {"tape_sha256", tape.digest}};
}

void corruptions(const Tape& tape, const l2::Policy& p) {
    std::map<l2::Feed, J> first;
    for (const auto& item : tape.events)
        if (const auto* in = std::get_if<l2::Input>(&item); in && !first.contains(in->feed))
            first.emplace(in->feed, J::parse(tape.raw.at(in->sequence.convert_to<std::size_t>() - 1)));
    const auto& quote = first.at(l2::Feed::Quote);
    const auto& order = first.at(l2::Feed::Order);
    const auto& trade = first.at(l2::Feed::Transaction);
    const auto sequence = [](const J& seed) { return seed.at("fact").at("source_sequence").get<std::size_t>(); };
    // The source envelope short-circuits before ++per_feed, but a wrong feed
    // number and all payload/identity failures consume one feed position.
    auto reject = [&](const char* name, const J& seed, const std::string& line,
                      bool advanced, const std::string& message) {
        where = name;
        Pair pair(tape, p);
        const auto seq = sequence(seed);
        pair.bad(line, seq, original(seed).event_id, message);
        where += " / continuation";
        auto next = frame(seed, seq + (advanced ? 1 : 0), advanced ? 2 : 1);
        pair.good(next.dump(), original(next));
        ++resumed;
    };
    auto envelope = [&](const char* name, const char* field, const J& value, bool advanced = false) {
        auto changed = quote;
        changed["fact"][field] = value;
        reject(name, quote, changed.dump(), advanced, "bad source or feed");
    };
    envelope("source id", "source_id", "other");
    envelope("session", "source_session_id", "new-session");
    envelope("generation regression", "source_generation", 0);
    envelope("generation change", "source_generation", 2);
    envelope("unknown symbol", "symbol", "999999.XX");
    envelope("release", "source_sdk_release", "live");
    envelope("encoding", "payload_encoding", "text");
    envelope("source gap", "source_sequence", sequence(quote)+1);
    envelope("feed gap", "feed_sequence", 3, true);
    reject("outer syntax", quote, "{", false, "parse_error");
    reject("frame size", quote, std::string(2*1024*1024 + 1, ' '), false, "frame budget exceeded");
    reject("control", quote, R"({"kind":"barrier"})", false, "unexpected message");
    auto bad = quote;
    bad["fact"]["raw_payload_base64"] = "##!!";
    reject("invalid base64", quote, bad.dump(), true, "base64 decode failed");
    bad["fact"]["raw_payload_base64"] = "";
    reject("empty base64", quote, bad.dump(), true, "invalid base64 size");
    bad["fact"]["raw_payload_base64"] = std::string(1400001, 'A');
    reject("base64 limit", quote, bad.dump(), true, "invalid base64 size");
    bad = quote;
    bad["fact"]["payload_hash_sha256"] = std::string(64, '0');
    reject("hash", quote, bad.dump(), true, "payload mismatch");
    bad = quote;
    bad["now_ns"] = 0;
    reject("receipt clock", quote, bad.dump(), true, "clock or feed mismatch");
    bad = quote;
    bad["fact"]["exchange"] = "changed";
    reject("wrong identity", quote, bad.dump(), true, "input identity changed");
    reject("payload syntax", quote, pack(quote, "{").dump(), true, "parse_error");
    reject("JSON floating overflow", quote, pack(quote, R"({"n":1e500})").dump(), true, "out_of_range");
    auto invalid = [&](const char* name, const J& seed, auto edit, const char* reason) {
        auto value = body(seed);
        edit(value);
        reject(name, seed, pack(seed, value.dump()).dump(), true, reason);
    };
    invalid("feed mismatch", quote, [](J& v){ v["feed_kind"]="l2_order"; }, "clock or feed mismatch");
    invalid("wrong day", quote, [](J& v){ v["event_time_ns"]=1; }, "clock or feed mismatch");
    invalid("vendor clock", quote, [](J& v){ v["vendor_payload"]["time"]=1; }, "vendor clock differs");
    invalid("empty mapping", quote, [](J& v){ v.erase("vendor_payload"); }, "vendor_payload");
    invalid("operation", quote, [](J& v){ v["operation"]="increment"; }, "snapshot required");
    invalid("invalid depth", quote, [](J& v){ v["asks"]=nullptr; }, "bad depth");
    invalid("depth overflow", quote, [](J& v){
        v["bids"] = std::vector<J>(4097, v.at("bids").at(0));
    }, "bad depth");
    invalid("negative price", quote, [](J& v){ v["bids"][0]["price"]=-1; }, "bad price or size");
    invalid("negative size", quote, [](J& v){ v["asks"][0]["quantity"]=-1; }, "bad price or size");
    invalid("order direction", order, [](J& v){ v["vendor_payload"]["entrustDirection"]=9; }, "direction");
    invalid("order type", order, [](J& v){ v["vendor_payload"]["entrustType"]=8; }, "order type");
    invalid("order volume", order, [](J& v){ v["vendor_payload"]["volume"]=0; }, "quantity");
    invalid("trade flag", trade, [](J& v){ v["vendor_payload"]["tradeFlag"]=4; }, "transaction flag");
    invalid("trade type", trade, [](J& v){ v["vendor_payload"]["tradeType"]=8; }, "transaction type");
    invalid("trade reference", trade, [](J& v){ v["vendor_payload"].erase("buyNo"); }, "buyNo");

    auto accepted = [&](const char* name, const std::string& line) {
        where = name;
        Pair pair(tape, p);
        pair.good(line, original(J::parse(line)));
        ++noncanonical;
    };
    auto padded = quote.dump();
    padded.resize(2*1024*1024, ' ');
    accepted("inclusive frame limit", padded);
    auto raw = body(quote).dump();
    raw.resize(1050000, ' ');
    accepted("inclusive base64 limit", pack(quote, raw).dump());
    auto changed = body(quote);
    changed["asks"] = std::vector<J>(4096, changed.at("asks").at(0));
    accepted("inclusive depth", pack(quote, changed.dump()).dump());
    changed = body(quote);
    changed["bids"][0]["quantity"] = -0.0;
    changed["asks"][0]["price"] = std::nextafter(1001.0, 1002.0);
    changed["extra"] = J{{"note", "汉字"}, {"unknown", J::array({false, nullptr})}};
    accepted("signed zero and Unicode", pack(quote, changed.dump()).dump());
    auto duplicate = body(quote).dump();
    duplicate.insert(1, R"("operation":"ignored",)");
    accepted("payload duplicate last wins", pack(quote, duplicate).dump());
    duplicate = quote.dump();
    duplicate.insert(1, R"("kind":"ignored",)");
    accepted("envelope duplicate last wins", duplicate);
    changed = body(order);
    changed["vendor_payload"]["entrustNo"] = UINT64_MAX;
    accepted("wide order ID", pack(order, changed.dump()).dump());
    changed = body(trade);
    changed["vendor_payload"]["tradeFlag"] = 3;
    changed["vendor_payload"]["price"] = 0;
    accepted("zero-price cancellation", pack(trade, changed.dump()).dump());

    // Repeat the same source sequence and a conflicting one. Then bypass
    // only the source check with the expected next global number, exercise
    // the feed rejection, and verify the resulting gap in both L2 lanes.
    where = "duplicate continuation";
    Pair pair(tape, p);
    const auto seq = sequence(quote);
    const auto before = original(quote);
    auto [a0, b0] = pair.good(quote.dump(), before);
    pair.bad(quote.dump(), seq + 1, before.event_id, "bad source or feed");
    auto conflict = body(quote);
    conflict["asks"][0]["quantity"] = 99;
    auto other = pack(quote, conflict.dump());
    pair.bad(other.dump(), seq + 1, before.event_id, "bad source or feed");
    pair.bad(frame(other, seq+1, 1).dump(), seq + 1, before.event_id, "bad source or feed");
    auto next = frame(quote, seq+2, 3);
    auto [a1, b1] = pair.good(next.dump(), original(next));
    const auto limits = wire::limits(tape.configuration.at("limits"));
    const auto epoch = tape.configuration.at("book_epoch").get<std::string>();
    l2::Lane left(p, limits, tape.start, epoch), right(p, limits, tape.start, epoch);
    auto ingest = [&](const l2::Input& a, const l2::Input& b) {
        auto ra = left.ingest(a, a.received);
        auto rb = right.ingest(b, b.received);
        check(wire::result(ra) == wire::result(rb) && wire::state(left) == wire::state(right),
              "gap / source time / post-rejection state mismatch");
        return rb;
    };
    ingest(a0.decoded, b0.decoded);
    const auto result = ingest(a1.decoded, b1.decoded);
    check(result.outputs.size() == 2 && result.outputs[0].diagnostics.contains("L2_FEED_SEQUENCE_GAP"),
          "missing feed-gap output");
    ++resumed;
}
}

int main(int argc, char** argv) try {
    using namespace qmt::platform;
    where = "load";
    check(argc == 3, "usage: qmt-raw-contract replay.jsonl mock-config.json");
    auto tape = load_tape(argv[1], read_json(argv[2]));
    const auto policy = qmt::l2::wire::policy(tape.configuration.at("policy"));
    check(tape.l2_count == 300 && tape.l1_count == 400 && policy.symbols.size() == 100, "fixture dimensions");
    J summary;
    replay(tape, policy, false, summary);
    corruptions(tape, policy);
    where = "extend";
    extend_quotes(tape, 350);
    check(tape.digest == "3a7eb07192009efc3ff06440102e8c287b3f442aca43925dc7bed2737dddecc8",
          "expanded tape digest");
    replay(tape, policy, true, summary);
    summary["status"] = "PASS";
    summary["checks"] = checks;
    summary["rejected_inputs"] = rejected;
    summary["continuation_sequences"] = resumed;
    summary["accepted_variants"] = noncanonical;
    std::cout << summary.dump() << '\n';
    return 0;
} catch (const std::exception& e) {
    std::cerr << where << " / " << e.what() << '\n';
    return 1;
}

#pragma once
#include "adapters/qmt/l1_json.hpp"
#include "adapters/qmt/sha256.hpp"
namespace qmt::l1::wire {
// Binary JSON values cannot occur in source JSON, so the SAX adapter uses
// them to carry decimal lexemes without a binary64 conversion or type spoof.
struct LosslessSax : nlohmann::json_sax<json> {
    struct Frame {
        json value;
        std::string key;
        std::set<std::string> keys;
    };
    std::vector<Frame> stack;
    json root;
    const std::string *source{};
    bool put(json v) {
        if (stack.empty())
            root = std::move(v);
        else if (stack.back().value.is_array())
            stack.back().value.push_back(std::move(v));
        else
            stack.back().value[stack.back().key] = std::move(v);
        return true;
    }
    bool null() override { return put(nullptr); }
    bool boolean(bool v) override { return put(v); }
    bool number_integer(number_integer_t v) override { return put(v); }
    bool number_unsigned(number_unsigned_t v) override { return put(v); }
    bool number_float(number_float_t, const string_t &token) override {
        return put(json::binary(std::vector<std::uint8_t>(token.begin(), token.end())));
    }
    bool string(string_t &v) override { return put(v); }
    bool binary(binary_t &) override { return false; }
    bool start_object(std::size_t) override {
        if (stack.size() >= 64)
            throw std::invalid_argument("source JSON depth bound");
        stack.push_back({json::object(), {}, {}});
        return true;
    }
    bool key(string_t &v) override {
        if (!stack.back().keys.insert(v).second)
            throw std::invalid_argument("duplicate JSON key");
        stack.back().key = v;
        return true;
    }
    bool end_object() override {
        auto v = std::move(stack.back().value);
        stack.pop_back();
        return put(std::move(v));
    }
    bool start_array(std::size_t) override {
        if (stack.size() >= 64)
            throw std::invalid_argument("source JSON depth bound");
        stack.push_back({json::array(), {}, {}});
        return true;
    }
    bool end_array() override { return end_object(); }
    bool parse_error(std::size_t position, const std::string &token,
                     const nlohmann::detail::exception &) override {
        if (source && position > 0 && position <= source->size() &&
            ((token.ends_with("N") && source->compare(position - 1, 3, "NaN") == 0) ||
             (token.ends_with("I") && source->compare(position - 1, 8, "Infinity") == 0)))
            throw std::invalid_argument("non-finite JSON");
        throw std::invalid_argument("invalid QMT L1 snapshot");
    }
};
inline Decimal source_decimal(const json &v) {
    if (v.is_number_integer())
        return Decimal(v.dump());
    if (v.is_binary()) {
        auto &b = v.get_binary();
        return Decimal(std::string(b.begin(), b.end()));
    }
    throw std::invalid_argument("source numeric field missing or invalid");
}
inline json project(const json &raw, const std::string &units, bool zero_counters) {
    if (units != "UNVERIFIED" && units != native_units && units != precise_units)
        throw std::invalid_argument("unapproved L1 unit contract");
    if (raw.at("source_id") != "qmt" || raw.at("feed_kind") != "l1_tick" ||
        raw.at("payload_encoding") != "qmt-json-lossless")
        throw std::invalid_argument("not a supported QMT L1 fact");
    auto bytes = raw.at("payload").get<std::string>();
    if (bytes.empty() || bytes.size() > 1048576)
        throw std::invalid_argument("source payload exceeds its bound");
    LosslessSax sax;
    sax.source = &bytes;
    json::sax_parse(bytes, &sax);
    auto &body = sax.root;
    if (!body.is_object() || body.value("feed_kind", json(nullptr)) != "l1_tick")
        throw std::invalid_argument("source feed envelope mismatch");
    auto vendor = body.value("vendor_payload", json(nullptr)),
         time = body.value("event_time_ns", json(nullptr));
    if (!vendor.is_object() || !time.is_number_integer() || time <= 0)
        throw std::invalid_argument("missing or invalid source time or payload");
    auto vt = vendor.value("time", json(nullptr));
    if (!vt.is_number_integer() || vt < 0)
        throw std::invalid_argument("missing vendor time");
    auto event_time = integer(time), vendor_time = integer(vt);
    if (vendor_time < 100000000000000000LL) {
        if (vendor_time > INT64_MAX / 1000000)
            throw std::invalid_argument("source and vendor time disagree");
        vendor_time *= 1000000;
    }
    if (event_time != vendor_time)
        throw std::invalid_argument("source and vendor time disagree");
    auto volume = source_decimal(vendor.value(units == precise_units ? "pvolume" : "volume", json(nullptr)));
    if (units == precise_units) {
        if (!volume.finite() || volume < Decimal("0") || !volume.integer())
            throw std::invalid_argument("pvolume must be a nonnegative integer share counter");
        volume = volume.scaleb(-2, 128);
    }
    auto price = source_decimal(vendor.value("lastPrice", json(nullptr))),
         amount = source_decimal(vendor.value("amount", json(nullptr)));
    json identity = {{"event_type", "raw.frame"}, {"payload_hash_sha256", sha256(bytes)}};
    for (auto key : {"source_id", "source_session_id", "source_generation", "source_sequence",
                     "feed_sequence", "feed_kind", "symbol", "exchange", "payload_encoding",
                     "source_sdk_release", "source_field_schema_revision"})
        identity[key] = raw.at(key);
    auto event_id = "raw-" + sha256(identity.dump(-1, ' ', false));
    if (zero_counters) {
        if (!volume.zero() || !price.zero() || !amount.zero())
            throw std::invalid_argument("not a zero-price zero-counter snapshot");
        return zero(ZeroProof{raw.at("symbol"), raw.at("source_session_id"), event_id, sha256(bytes), "0",
                              "0", integer(raw.at("source_generation")), integer(raw.at("feed_sequence")),
                              event_time, integer(raw.at("received_at_utc_ns"))});
    }
    Fact f{raw.at("symbol"),
           event_id,
           event_time,
           integer(raw.at("feed_sequence")),
           integer(raw.at("source_generation")),
           price,
           volume,
           amount};
    try {
        validate_fact(f, f.symbol);
    } catch (...) {
        throw std::invalid_argument("invalid QMT L1 snapshot");
    }
    return {{"fact", fact(f)},
            {"received_at_utc_ns",
             raw.at("received_at_utc_ns") == 0 ? json(nullptr) : raw.at("received_at_utc_ns")},
            {"unit_contract", units}};
}
} // namespace qmt::l1::wire

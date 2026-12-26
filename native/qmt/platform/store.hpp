#pragma once
#include <nlohmann/json.hpp>
#include <filesystem>
#include <functional>
#include <span>
#include <vector>
#include <string>
namespace qmt::platform {
struct Row {
    std::string part;
    uint64_t idx;
    std::string body;
    bool operator==(const Row&) const=default;
};
using Rows=std::vector<Row>;
struct Receipt {
    std::uint64_t admitted{},ack{};
};
struct Stream {
    Rows rows;
    nlohmann::json diagnostics=nlohmann::json::object();
    bool split{};
    std::vector<Receipt> receipts;
    std::uint64_t started{},finished{},first_chunk{},pg_confirmed{},minute_send{},queryable{},verified{};
    size_t peak{},chunks{},physical{};
};
using ColumnSink=std::function<void(std::span<const Row>)>;
ColumnSink column_sink(const std::filesystem::path& path);
using Prepare=std::function<void(const Rows&,const std::string&)>;
struct Store {
    bool crash_after_durable{};
    std::filesystem::path root;
    std::string run;
    int pg=25434, ch=28125;
    std::string pg_password,ch_password;
    unsigned group_us=1000;
    void ingest(const Rows& raw)const;
    void stream(Stream& data,const std::function<bool(Rows&)>& next)const;
    nlohmann::json commit(Stream& data,const Prepare& prepare)const;
    void retire(const std::string& expected_digest)const;
    Rows recover(const std::string& expected_digest,bool reconcile=false)const;
private:
    void legacy(Stream& data,const std::function<bool(Rows&)>& next)const;
};
bool matching_columnar(const std::filesystem::path& path,const Rows& expected);
}

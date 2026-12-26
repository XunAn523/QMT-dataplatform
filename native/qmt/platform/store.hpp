#pragma once
#include <nlohmann/json.hpp>
#include <filesystem>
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
struct Store {
    std::filesystem::path root;
    std::string run;
    int pg=25434, ch=28125;
    std::string pg_password,ch_password;
    unsigned group_us=1000;
    void ingest(const Rows& raw)const;
    nlohmann::json commit(const Rows& rows)const;
    Rows recover(const std::string& expected_digest)const;
};
void write_columnar(const std::filesystem::path& path,const Rows& rows);
Rows read_columnar(const std::filesystem::path& path);
}

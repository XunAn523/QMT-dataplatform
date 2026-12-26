// Compare one complete, pre-registered 100-symbol AS6 matrix. This checks
// run reports. Independent resource and raw-sample evidence is still required.
#include <nlohmann/json.hpp>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
using Json = nlohmann::json;
using Count = std::uint64_t;
namespace fs = std::filesystem;

constexpr Count rate = 350, warmup = rate * 3, measured = rate * 10;
constexpr Count updates = warmup + measured, records = updates + 2;
constexpr Count rows = records + 2 * updates + 300 + 100;
constexpr char old_source[] = "a445ea551bd4baa24d4589873d11d493fb640c7e8026727c38fe890c3aa461f2";
constexpr char input_sha[] = "3a7eb07192009efc3ff06440102e8c287b3f442aca43925dc7bed2737dddecc8";
constexpr char output_sha[] = "a89325381d014e88d875385aa4daaf4d0578efe2f9f663aaca78806cac1547a1";
constexpr const char* quantiles[] = {"p50", "p95", "p99", "p999", "max"};

void check(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

Json load(const fs::path& file) {
    check(fs::is_regular_file(file), "missing report");
    check(fs::file_size(file) <= 4 * 1024 * 1024, "report too large");
    std::ifstream in(file, std::ios::binary);
    check(bool(in), "unreadable report");
    // Reject duplicate keys instead of silently using a later PASS or count.
    std::vector<std::set<std::string>> keys;
    auto reject_duplicates = [&](int depth, Json::parse_event_t event, Json& obj) {
        check(depth <= 64, "excessive report nesting");
        using Event = Json::parse_event_t;
        if (event == Event::object_start) keys.emplace_back();
        if (event == Event::key)
            check(!keys.empty() && keys.back().insert(obj.get<std::string>()).second, "duplicate JSON key");
        if (event == Event::object_end) keys.pop_back();
        return true;
    };
    auto report = Json::parse(in, reject_duplicates);
    check(!in.bad() && report.is_object(), "invalid report");
    return report;
}

Count count(const Json& obj, const std::string& key) {
    const auto& n = obj.at(key);
    check(n.is_number_unsigned(), key + " must be an unsigned integer");
    return n.get<Count>();
}

void expect(const Json& obj, const std::string& key, Count expected) {
    auto n = count(obj, key);
    check(n == expected, key + ": expected " + std::to_string(expected) + ", got " + std::to_string(n));
}

double number(const Json& obj, const std::string& key) {
    auto value = obj.at(key).get<double>();
    check(std::isfinite(value) && value >= 0, key + " must be finite and nonnegative");
    return value;
}

std::string hex_id(const Json& obj, const std::string& key, std::size_t length) {
    auto value = obj.at(key).get<std::string>();
    check(value.size() == length && value.find_first_not_of("0123456789abcdef") == std::string::npos &&
          value.find_first_not_of('0') != std::string::npos, "invalid " + key);
    return value;
}

void distribution(const Json& metrics, const std::string& name, Count n, bool at_least = false) {
    try {
        const auto& metric = metrics.at(name);
        if (at_least) check(count(metric, "n") >= n, "fewer than " + std::to_string(n) + " samples");
        else expect(metric, "n", n);
        double previous = 0;
        for (auto field : quantiles) {
            double q = number(metric, field);
            check(q >= previous, std::string(field) + " below preceding quantile");
            previous = q;
        }
    } catch (const std::exception& e) {
        throw std::runtime_error(name + ": " + e.what());
    }
}

struct Matrix {
    Json reports = Json::array(), errors = Json::array(), gates = Json::object();
    std::map<std::string, std::string> ids;
    std::string candidate_source;
    Count frequency{}, total_updates{}, total_samples{}, total_rows{};
    bool passed = true;

    void validate(const Json& r, const std::string& file, const std::string& backend, bool old) {
        auto run = hex_id(r, "run", 32);
        auto [prior, fresh] = ids.emplace(run, file);
        check(fresh, "run ID reused from " + prior->second);
        const auto source = hex_id(r, "source_hash", 64);
        if (old) check(source == old_source, "baseline build differs from frozen dd55d16");
        else {
            check(source != old_source, "candidate repeats baseline build");
            if (candidate_source.empty()) candidate_source = source;
            check(source == candidate_source, "candidate build changed during matrix");
        }
        check(r.at("mode") == "native_mock", "wrong mode");
        check(r.at("external") == false,"unexpected peer topology");
        check(r.at("backend") == (backend == "shm" ? "win_shm_spsc" : "inproc_spsc"), "backend mismatch");
        check(r.at("replay_complete") == true && r.at("failure").is_null() &&
              r.at("archive_error").is_null(), "incomplete replay, failure or archive_error");
        check(r.at("tape_sha256") == input_sha, "input fact digest differs from frozen 4,950 facts");
        expect(r, "barriers", 3);
        expect(r, "symbols", 100);
        expect(r, "rate", rate);
        expect(r, "warmup", warmup);
        expect(r, "l1_processed", 400);
        expect(r, "bars", 300);
        expect(r, "l2_processed", updates);
        expect(r, "internal", updates);
        expect(r, "public", updates);
        expect(r, "records", records);
        if (r.contains("consumers")) expect(r, "consumers", 1);
        for (auto key : {"dropped", "rejected", "duplicates", "unknown", "failed", "timeouts"})
            if (r.contains(key)) expect(r, key, 0);
        check(number(r, "elapsed_ms") >= 1000.0 * (updates - 1) / rate, "round shorter than planned feed");
        const auto freq = count(r, "qpc_frequency");
        check(freq > 0 && (!frequency || freq == frequency), "invalid or inconsistent QPC frequency");
        frequency = freq;
        const auto& workers = r.at("workers");
        check(workers.is_array() && workers.size() == 4, "expected four shards");
        Count shard_sum = 0;
        for (const auto& value : workers) {
            check(value.is_number_unsigned() && value > 0 && value <= updates, "invalid shard count");
            shard_sum += value.get<Count>();
        }
        check(shard_sum == updates, "shard count sum differs from L2 count");
        const auto& prefix = r.at("prefix");
        expect(prefix, "accepted", 400);
        expect(prefix, "processed", 400);
        expect(prefix, "committed_minutes", 300);
        expect(prefix, "pending_minutes", 0);
        expect(prefix, "queryable_prefix", records);
        expect(prefix, "verified_rows", rows);
        const auto& storage = r.at("storage");
        expect(storage, "rows", rows);
        check(storage.at("digest") == output_sha, "stored output digest differs from frozen results");
        const auto& us = r.at("latency_us");
        for (auto name : {"ready_usable", "admit_ready", "admit_usable", "queue", "late", "planned_usable"})
            distribution(us, name, measured);
        if (!old) {
            check(storage.at("live_result_ack")==true && storage.at("first_chunk_before_last_admission")==true,
                  "archive did not overlap with admission");
            check(count(storage,"peak_inflight")<=512 && count(r.at("pipeline"),"archive_lag_peak")<=1024,
                  "queue watermark exceeded");
            check(number(r,"actual_hz")>=349.0 && number(r,"actual_hz")<=351.0,"offered rate missed");
            distribution(us, "storage_ack", measured, true);
            distribution(us, "fit_queryable", measured);
            distribution(us, "l1_confirm", 300);
            distribution(us, "l1_attempt", 300);
        }
        for (auto key : quantiles) {
            auto q = [&](const char* name) { return number(us.at(name), key); };
            check(q("queue") <= q("admit_ready") && q("admit_ready") <= q("admit_usable") &&
                  q("ready_usable") <= q("admit_usable") && q("admit_usable") <= q("planned_usable") &&
                  q("late") <= q("planned_usable"), std::string("inconsistent latency bounds: ") + key);
        }
        check(number(us.at("ready_usable"), "p99") > 0, "zero ready_usable p99");
    }

    void backend(const fs::path& dir, const std::string& name) {
        std::vector<double> baseline, candidate;
        for (unsigned round = 1; round <= 3; ++round) {
            for (bool old : {true, false}) {
                const auto file = std::to_string(round) + "-" + name + (old ? "-old.json" : "-new.json");
                try {
                    const auto r = load(dir / file);
                    validate(r, file, name, old);
                    const auto& us = r.at("latency_us");
                    const double p99 = number(us.at("ready_usable"), "p99");
                    reports.push_back({{"file", file}, {"run", r.at("run")}, {"workers", r.at("workers")},
                                       {"elapsed_ms", r.at("elapsed_ms")}, {"latency_us", us}});
                    (old ? baseline : candidate).push_back(p99);
                    total_updates += updates;
                    total_samples += measured;
                    total_rows += rows;
                } catch (const std::exception& e) {
                    errors.push_back({{"file", file}, {"error", e.what()}});
                    passed = false;
                }
            }
        }
        auto& result = gates[name];
        result = {{"baseline_p99_us", baseline}, {"candidate_p99_us", candidate}, {"status", "UNVERIFIED"}};
        if (baseline.size() != 3 || candidate.size() != 3) return;
        std::sort(baseline.begin(), baseline.end());
        std::sort(candidate.begin(), candidate.end());
        const double ratio = candidate[1] / baseline[1];
        const bool ok = std::isfinite(ratio) && ratio <= 1.20 + 2 * std::numeric_limits<double>::epsilon();
        result["baseline_median_p99_us"] = baseline[1];
        result["candidate_median_p99_us"] = candidate[1];
        result["ratio"] = ratio;
        result["status"] = ok ? "PASS" : "FAIL";
        if (!ok) {
            errors.push_back({{"backend", name}, {"error", "ready_usable median P99 ratio exceeds 1.20"}});
            passed = false;
        }
    }

    Json run(const fs::path& dir) {
        backend(dir, "inproc");
        backend(dir, "shm");
        passed = passed && reports.size() == 12 && total_samples == 12 * measured;
        return {{"status", passed ? "PASS" : "FAIL"}, {"scope", "AS6 paired report and latency gate"},
                {"external_evidence_required", {"raw samples", "scheduling and order", "resource budgets"}},
                {"baseline_source_hash", old_source}, {"candidate_source_hash", candidate_source},
                {"input_sha256", input_sha}, {"output_sha256", output_sha}, {"qpc_frequency", frequency},
                {"ratio_limit", 1.20}, {"metric", "ready_usable"}, {"valid_reports", reports.size()},
                {"verified_updates", total_updates}, {"measured_samples", total_samples},
                {"verified_rows", total_rows}, {"backends", gates}, {"errors", errors}, {"rounds", reports}};
    }
};
} // namespace

int main(int argc, char** argv) try {
    check(argc == 2, "usage: qmt-as6-verify DIR");
    Matrix matrix;
    auto result = matrix.run(argv[1]);
    std::cout << result.dump(-1, ' ', true, Json::error_handler_t::replace) << '\n';
    return matrix.passed ? 0 : 1;
} catch (const std::exception& e) {
    std::cout << Json{{"status", "FAIL"}, {"error", e.what()}}.dump(-1, ' ', true, Json::error_handler_t::replace) << '\n';
    return 2;
}

#pragma once
#include "adapters/qmt/l1_json.hpp"
#include "adapters/qmt/sha256.hpp"
#include "l1/publication.hpp"
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <sqlite3.h>
namespace qmt::l1::wire {
// Offline SQLite adapter. It owns its database; it never opens legacy runtime
// state or an L2 archive. JSON encoding and disk I/O remain outside the domain.
class SqliteStore {
    sqlite3 *db_{};
    struct Statement {
        sqlite3_stmt *p{};
        sqlite3 *db{};
        Statement(sqlite3 *d, const char *sql) : db(d) {
            if (sqlite3_prepare_v2(d, sql, -1, &p, nullptr) != SQLITE_OK)
                throw std::runtime_error(sqlite3_errmsg(d));
        }
        ~Statement() { sqlite3_finalize(p); }
        Statement(const Statement &) = delete;
        void bind(int i, const std::string &s) {
            if (sqlite3_bind_text(p, i, s.data(), static_cast<int>(s.size()), SQLITE_TRANSIENT) != SQLITE_OK)
                throw std::runtime_error("SQLite bind");
        }
        void bind(int i, Time n) {
            if (sqlite3_bind_int64(p, i, n) != SQLITE_OK)
                throw std::runtime_error("SQLite bind");
        }
        bool row() {
            auto rc = sqlite3_step(p);
            if (rc == SQLITE_ROW)
                return true;
            if (rc == SQLITE_DONE)
                return false;
            throw std::runtime_error(sqlite3_errmsg(db));
        }
        std::string text(int i) const {
            const auto *p_ = sqlite3_column_text(p, i);
            return p_ ? reinterpret_cast<const char *>(p_) : "";
        }
        Time number(int i) const { return sqlite3_column_int64(p, i); }
    };
    void sql(const char *s) {
        char *msg = nullptr;
        auto rc = sqlite3_exec(db_, s, nullptr, nullptr, &msg);
        if (rc != SQLITE_OK) {
            std::string error = msg ? msg : "SQLite failure";
            sqlite3_free(msg);
            throw std::runtime_error(error);
        }
    }
    struct Transaction {
        SqliteStore &store;
        bool committed{};
        explicit Transaction(SqliteStore &s) : store(s) { s.sql("BEGIN IMMEDIATE"); }
        ~Transaction() {
            if (!committed)
                sqlite3_exec(store.db_, "ROLLBACK", nullptr, nullptr, nullptr);
        }
        void commit(const std::string &name) {
            store.fault("before_" + name + "_commit");
            store.sql("COMMIT");
            committed = true;
            store.fault("after_" + name + "_commit");
        }
    };
    std::string crash_, failure_;
    void fault(const std::string &point) {
        if (crash_ == point)
            std::_Exit(86);
        if (failure_ == point)
            throw std::runtime_error("injected I/O failure: " + point);
    }
    static std::string minute_key(const Bar &b) { return "bar:" + b.symbol + ":" + std::to_string(b.label); }
    void active() {
        if (get("cleaned") == true)
            throw std::runtime_error("session cleaned");
    }
    void put(const std::string &key, const json &value) {
        auto body = value.dump();
        auto record = json{{"schema", "qmt.l1.meta.v1"}, {"sha256", sha256(body)}, {"value", value}}.dump();
        Statement q(db_, "INSERT INTO meta VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v");
        q.bind(1, key);
        q.bind(2, record);
        q.row();
    }
    void validate_identity(const Bar &b) {
        if (b.day != identity_.at("day").get<std::string>() ||
            b.generation != integer(identity_.at("generation")) ||
            b.units != identity_.at("units").get<std::string>() || !symbols_.contains(b.symbol))
            throw std::invalid_argument("bar session identity differs");
    }
    json identity_;
    std::set<std::string> symbols_;

  public:
    explicit SqliteStore(const std::string &path, json identity) : identity_(std::move(identity)) {
        parse_day(identity_.at("day"));
        if (integer(identity_.at("generation")) <= 0 || identity_.at("session").get<std::string>().empty())
            throw std::invalid_argument("invalid store identity");
        for (auto &s : identity_.at("symbols"))
            symbols_.insert(s.get<std::string>());
        if (symbols_.empty() || symbols_.size() > 4096)
            throw std::invalid_argument("invalid symbol scope");
        auto rc = sqlite3_open_v2(
            path.c_str(), &db_, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, nullptr);
        if (rc != SQLITE_OK) {
            std::string message = db_ ? sqlite3_errmsg(db_) : "SQLite open failed";
            sqlite3_close(db_);
            db_ = nullptr;
            throw std::runtime_error(message);
        }
        try {
            sqlite3_busy_timeout(db_, 1000);
            sql("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA "
                "trusted_schema=OFF;");
            sql("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);"
                "CREATE TABLE IF NOT EXISTS wal(symbol TEXT,seq INTEGER,t INTEGER,minute INTEGER,payload "
                "TEXT,digest TEXT NOT NULL,PRIMARY KEY(symbol,seq));"
                "CREATE INDEX IF NOT EXISTS wal_minute ON wal(symbol,minute,t,seq);"
                "CREATE TABLE IF NOT EXISTS losses(symbol TEXT,minute INTEGER,reason TEXT,n INTEGER,PRIMARY "
                "KEY(symbol,minute,reason));"
                "CREATE TABLE IF NOT EXISTS confirmed(symbol TEXT,minute INTEGER,digest TEXT,PRIMARY "
                "KEY(symbol,minute));"
                "CREATE TABLE IF NOT EXISTS decisions(k TEXT PRIMARY KEY);"
                "CREATE TABLE IF NOT EXISTS outbox(k TEXT PRIMARY KEY,digest TEXT NOT NULL,payload TEXT NOT "
                "NULL);"
                "CREATE TABLE IF NOT EXISTS outbox_proofs(k TEXT PRIMARY KEY,digest TEXT NOT NULL,proof TEXT "
                "NOT NULL);"
                "CREATE TABLE IF NOT EXISTS history(symbol TEXT,label INTEGER,revision INTEGER,digest "
                "TEXT,payload TEXT,PRIMARY KEY(symbol,label,revision));"
                "CREATE TABLE IF NOT EXISTS pending(k TEXT PRIMARY KEY,payload TEXT NOT NULL);"
                "CREATE TABLE IF NOT EXISTS attempts(k TEXT,success INTEGER);");
            Transaction tx(*this);
            auto prior = get("identity");
            if (!prior.is_null() && prior != identity_)
                throw std::runtime_error("retained L1 identity/units differ");
            put("identity", identity_);
            tx.commit("open");
        } catch (...) {
            sqlite3_close(db_);
            db_ = nullptr;
            throw;
        }
    }
    ~SqliteStore() {
        if (db_)
            sqlite3_close(db_);
    }
    SqliteStore(const SqliteStore &) = delete;
    void inject(std::string crash, std::string failure) {
        crash_ = std::move(crash);
        failure_ = std::move(failure);
    }
    json get(const std::string &key) {
        Statement q(db_, "SELECT v FROM meta WHERE k=?");
        q.bind(1, key);
        if (!q.row())
            return nullptr;
        auto record = json::parse(q.text(0));
        if (record.at("schema") != "qmt.l1.meta.v1" ||
            record.at("sha256") != sha256(record.at("value").dump()))
            throw std::runtime_error("metadata content hash conflict");
        return record.at("value");
    }
    void checkpoint(const std::string &key, const json &value) {
        if (key == "identity" || key == "cleaned" || key == "watermark")
            throw std::invalid_argument("reserved metadata key");
        if (value.dump().size() > 1048576)
            throw std::invalid_argument("checkpoint bound");
        Transaction tx(*this);
        active();
        put(key, value);
        tx.commit("checkpoint");
    }
    json consume_lunch(const std::string &key, Time observed,
                       const std::function<json(const json &)> &verify) {
        if (!key.starts_with("lunch:"))
            throw std::invalid_argument("lunch checkpoint key required");
        Transaction tx(*this);
        active();
        auto result = verify(get(key));
        if (!result.at(0).is_null()) {
            auto consumed = result.at(0);
            consumed["consumed_at_ns"] = observed;
            put(key, consumed);
        }
        tx.commit("lunch");
        return result;
    }
    void loss(const std::string &symbol, Time minute, const std::string &reason) {
        Statement q(
            db_, "INSERT INTO losses VALUES(?,?,?,1) ON CONFLICT(symbol,minute,reason) DO UPDATE SET n=n+1");
        q.bind(1, symbol);
        q.bind(2, minute);
        q.bind(3, reason);
        q.row();
        Statement c(db_, "DELETE FROM confirmed WHERE symbol=? AND minute=?");
        c.bind(1, symbol);
        c.bind(2, minute);
        c.row();
    }
    void advance(Time minute) {
        auto prior = get("watermark");
        if (minute <= 0 || (!prior.is_null() && minute < integer(prior)))
            throw std::invalid_argument("watermark must be a positive non-decreasing minute");
        Statement rows(db_, "SELECT w.symbol,w.minute FROM wal w LEFT JOIN confirmed c ON w.symbol=c.symbol "
                            "AND w.minute=c.minute WHERE w.minute<? AND c.symbol IS NULL");
        rows.bind(1, minute - 1);
        std::vector<std::pair<std::string, Time>> lost;
        while (rows.row())
            lost.emplace_back(rows.text(0), rows.number(1));
        for (auto &[s, m] : lost)
            loss(s, m, "WINDOW_EXPIRED");
        Statement d(db_, "DELETE FROM wal WHERE minute<?");
        d.bind(1, minute - 1);
        d.row();
        Statement c(db_, "DELETE FROM confirmed WHERE minute<?");
        c.bind(1, minute - 1);
        c.row();
        put("watermark", minute);
    }
    bool append(const Fact &f, std::size_t max_items, std::size_t max_bytes) {
        validate_fact(f, f.symbol);
        if (!symbols_.contains(f.symbol) || f.generation != integer(identity_.at("generation")) ||
            day_of(f.time) != identity_.at("day").get<std::string>())
            throw std::invalid_argument("WAL identity differs");
        auto watermark = integer(get("watermark")), minute = fact_minute(f.time);
        if (minute != watermark && minute != watermark - 1)
            throw std::invalid_argument("fact is outside the approved two-minute watermark");
        auto payload = fact(f, true).dump();
        if (payload.size() > max_bytes)
            throw std::invalid_argument("fact exceeds the entire byte budget");
        Statement prior(db_, "SELECT payload,digest FROM wal WHERE symbol=? AND seq=?");
        prior.bind(1, f.symbol);
        prior.bind(2, f.sequence);
        if (prior.row()) {
            if (sha256(prior.text(0)) != prior.text(1))
                throw std::runtime_error("WAL content hash conflict");
            if (prior.text(0) != payload)
                throw std::invalid_argument("conflicting fact identity");
            return false;
        }
        Statement size(db_, "SELECT count(*),coalesce(sum(length(CAST(payload AS BLOB))),0) FROM wal");
        size.row();
        auto count = size.number(0), bytes = size.number(1);
        Statement oldest(
            db_, "SELECT symbol,seq,t,minute,length(CAST(payload AS BLOB)) FROM wal ORDER BY minute,t,seq");
        std::vector<std::pair<std::string, Time>> evictions;
        while (count >= static_cast<Time>(max_items) ||
               bytes + static_cast<Time>(payload.size()) > static_cast<Time>(max_bytes)) {
            if (!oldest.row())
                throw std::runtime_error("WAL capacity invariant");
            if (f.time < oldest.number(2)) {
                loss(f.symbol, minute, "CAPACITY");
                return false;
            }
            evictions.emplace_back(oldest.text(0), oldest.number(1));
            --count;
            bytes -= oldest.number(4);
        }
        for (auto &[s, seq] : evictions) {
            Statement q(db_, "SELECT minute FROM wal WHERE symbol=? AND seq=?");
            q.bind(1, s);
            q.bind(2, seq);
            q.row();
            loss(s, q.number(0), "CAPACITY");
            Statement d(db_, "DELETE FROM wal WHERE symbol=? AND seq=?");
            d.bind(1, s);
            d.bind(2, seq);
            d.row();
        }
        Statement q(db_, "INSERT INTO wal VALUES(?,?,?,?,?,?)");
        q.bind(1, f.symbol);
        q.bind(2, f.sequence);
        q.bind(3, f.time);
        q.bind(4, minute);
        q.bind(5, payload);
        q.bind(6, sha256(payload));
        q.row();
        Statement c(db_, "DELETE FROM confirmed WHERE symbol=? AND minute=?");
        c.bind(1, f.symbol);
        c.bind(2, minute);
        c.row();
        return true;
    }
    json append_group(const std::vector<Fact> &facts, Time minute, std::size_t max_items = 100000,
                      std::size_t max_bytes = 64 * 1024 * 1024) {
        if (facts.empty() || facts.size() > 16 || !max_items || !max_bytes)
            throw std::invalid_argument("ready group capacity");
        std::size_t bytes = 0;
        for (auto &f : facts)
            bytes += fact(f, true).dump().size();
        if (bytes > 1048576)
            throw std::invalid_argument("ready group byte bound");
        Transaction tx(*this);
        active();
        advance(minute);
        json accepted = json::array();
        json error = nullptr;
        for (auto &f : facts) {
            sql("SAVEPOINT member");
            try {
                accepted.push_back(append(f, max_items, max_bytes));
                sql("RELEASE member");
            } catch (const std::exception &e) {
                sql("ROLLBACK TO member; RELEASE member");
                error = e.what();
                break;
            }
        }
        tx.commit("wal");
        return {{"durable_prefix", accepted}, {"error", error}};
    }
    std::pair<std::vector<Fact>, std::string> snapshot(const std::string &symbol, Time minute) {
        Statement q(db_, "SELECT payload,digest,t,seq FROM wal WHERE symbol=? AND minute=? ORDER BY t,seq");
        q.bind(1, symbol);
        q.bind(2, minute);
        std::vector<Fact> facts;
        std::string bytes;
        while (q.row()) {
            auto payload = q.text(0);
            if (sha256(payload) != q.text(1))
                throw std::runtime_error("WAL content hash conflict");
            auto f = fact(json::parse(payload));
            if (f.symbol != symbol || f.sequence != q.number(3) || f.time != q.number(2) ||
                fact_minute(f.time) != minute)
                throw std::runtime_error("WAL index identity conflict");
            auto size = static_cast<std::uint64_t>(payload.size());
            for (int i = 7; i >= 0; --i)
                bytes += static_cast<char>((size >> (i * 8)) & 255);
            bytes += payload;
            facts.push_back(std::move(f));
        }
        return {facts, sha256(bytes)};
    }
    void stage(const Bar &b, Time minute, const std::string &expected, bool publish) {
        validate_identity(b);
        if (b.committed)
            throw std::invalid_argument("current minute cannot already be committed");
        Transaction tx(*this);
        active();
        auto [facts, digest] = snapshot(b.symbol, minute);
        if (digest != expected)
            throw std::runtime_error("WAL snapshot changed before staging");
        if (day_of(b.label) != b.day || b.label % MINUTE)
            throw std::invalid_argument("invalid pending label");
        auto payload =
            json{{"bar", bar(b)}, {"minute", minute}, {"snapshot", digest}, {"publish", publish}}.dump();
        Statement size(
            db_, "SELECT count(*),coalesce(sum(length(CAST(payload AS BLOB))),0) FROM pending WHERE k<>?");
        size.bind(1, minute_key(b));
        size.row();
        if (payload.size() > 1048576 || size.number(0) >= 8192 ||
            size.number(1) + static_cast<Time>(payload.size()) > 32 * 1024 * 1024)
            throw std::runtime_error("pending capacity");
        Statement q(db_,
                    "INSERT INTO pending VALUES(?,?) ON CONFLICT(k) DO UPDATE SET payload=excluded.payload");
        q.bind(1, minute_key(b));
        q.bind(2, payload);
        q.row();
        tx.commit("stage");
    }
    std::vector<bool> reserve(const Bar &b, const std::vector<std::string> &names) {
        validate_identity(b);
        Transaction tx(*this);
        active();
        std::vector<bool> result;
        for (auto &p : names) {
            auto key =
                json{{"trading_date", b.day}, {"symbol", b.symbol}, {"period", p}, {"label_ns", b.label}}
                    .dump();
            Statement q(db_, "INSERT OR IGNORE INTO decisions VALUES(?)");
            q.bind(1, key);
            q.row();
            result.push_back(sqlite3_changes(db_) == 1);
        }
        tx.commit("reserve");
        return result;
    }
    bool queue(const Bar &b) {
        validate_identity(b);
        auto body = bar(b).dump();
        if (body.size() > 1048576)
            throw std::invalid_argument("outbox body bound");
        Transaction tx(*this);
        active();
        Statement size(
            db_, "SELECT count(*),coalesce(sum(length(CAST(payload AS BLOB))),0) FROM outbox WHERE k<>?");
        size.bind(1, minute_key(b));
        size.row();
        if (size.number(0) >= 8192 || size.number(1) + static_cast<Time>(body.size()) > 32 * 1024 * 1024)
            throw std::runtime_error("outbox capacity");
        Statement q(db_, "INSERT INTO outbox VALUES(?,?,?) ON CONFLICT(k) DO UPDATE SET "
                         "digest=excluded.digest,payload=excluded.payload");
        q.bind(1, minute_key(b));
        q.bind(2, sha256(body));
        q.bind(3, body);
        q.row();
        Statement proof(db_, "SELECT payload FROM pending WHERE k=?");
        proof.bind(1, minute_key(b));
        if (!proof.row())
            throw std::runtime_error("missing durable pending proof");
        Statement save(db_, "INSERT INTO outbox_proofs VALUES(?,?,?) ON CONFLICT(k) DO UPDATE SET "
                            "digest=excluded.digest,proof=excluded.proof");
        save.bind(1, minute_key(b));
        save.bind(2, sha256(body));
        save.bind(3, proof.text(0));
        save.row();
        Statement d(db_, "DELETE FROM pending WHERE k=?");
        d.bind(1, minute_key(b));
        d.row();
        tx.commit("outbox");
        return true;
    }
    std::vector<Bar> history(const Bar &current, int period) {
        try {
            fault("history_read");
        } catch (...) {
            throw std::runtime_error("HISTORY_READ_FAILED");
        }
        Time start = current.label - period * MINUTE;
        std::vector<Bar> result;
        for (Time label = start + (local_minute(start) == 570 ? 0 : MINUTE); label < current.label;
             label += MINUTE) {
            Statement q(db_, "SELECT payload,digest FROM history WHERE symbol=? AND label=? ORDER BY "
                             "revision DESC LIMIT 1");
            q.bind(1, current.symbol);
            q.bind(2, label);
            if (!q.row())
                throw std::runtime_error("HISTORY_MISSING_COMMITTED_MINUTE");
            auto child = bar(json::parse(q.text(0)));
            child.committed = false;
            if (sha256(bar(child).dump()) != q.text(1))
                throw std::runtime_error("HISTORY_CONFLICT");
            child.committed = true;
            result.push_back(child);
        }
        for (auto &child : result) {
            if (child.units == "UNVERIFIED")
                throw std::runtime_error("HISTORY_UNIT_UNVERIFIED");
            if (child.quality != "COMPLETE")
                throw std::runtime_error("HISTORY_PARTIAL");
        }
        try {
            build_rollup(start, period, result, current, local_minute(start) == 570);
        } catch (...) {
            throw std::runtime_error("HISTORY_PARTIAL_OR_LINEAGE");
        }
        return result;
    }
    json deliver(bool send_success = true, bool send_throw = false) {
        Statement rows(db_, "SELECT payload FROM pending ORDER BY k");
        std::vector<json> pending;
        while (rows.row())
            pending.push_back(json::parse(rows.text(0)));
        json results = json::array();
        for (auto &p : pending) {
            auto b = bar(p.at("bar"));
            if (!p.at("publish").get<bool>()) {
                queue(b);
                results.push_back({{"historical_only", true}});
                continue;
            }
            // Only committed staging rows are visible here: stage validated the
            // WAL token in the same database before its own durable commit.
            CommitBarrier barrier;
            barrier.begin(1);
            barrier.wal_ack(1);
            PublicationPorts ports;
            ports.reserve = [&](const Bar &current, const std::vector<std::string> &names) {
                auto values = reserve(current, names);
                barrier.reserve_ack(1);
                return values;
            };
            ports.history = [&](const Bar &current, int period) { return history(current, period); };
            ports.send = [&](const std::string &period, const Bar &current, const std::optional<Rollup> &) {
                if (barrier.phase() != PendingPhase::delivery_ready)
                    throw std::logic_error("send before durable completion");
                auto key = json{{"trading_date", current.day},
                                {"symbol", current.symbol},
                                {"period", period},
                                {"label_ns", current.label}}
                               .dump();
                Transaction tx(*this);
                Statement q(db_, "INSERT INTO attempts VALUES(?,?)");
                q.bind(1, key);
                q.bind(2, Time(send_success && !send_throw));
                q.row();
                tx.commit("send");
                fault("after_send");
                if (send_throw)
                    throw std::runtime_error("sender failed");
                return send_success;
            };
            ports.persist = [&](const Bar &current) { return queue(current); };
            auto r = emit(b, ports);
            if (barrier.phase() == PendingPhase::delivery_ready)
                barrier.finish();
            results.push_back({{"sent", r.sent},
                               {"suppressed", r.suppressed},
                               {"errors", r.errors},
                               {"persistence_queued", r.queued}});
        }
        return results;
    }
    bool commit_history(const std::string &key, const std::string &digest) {
        Transaction tx(*this);
        active();
        Statement q(db_, "SELECT payload FROM outbox WHERE k=? AND digest=?");
        q.bind(1, key);
        q.bind(2, digest);
        if (!q.row()) {
            tx.commit("history");
            return false;
        }
        auto body = q.text(0);
        if (sha256(body) != digest)
            throw std::runtime_error("outbox content hash conflict");
        auto b = bar(json::parse(body));
        Statement prior(db_, "SELECT digest FROM history WHERE symbol=? AND label=? AND revision=?");
        prior.bind(1, b.symbol);
        prior.bind(2, b.label);
        prior.bind(3, b.revision);
        if (prior.row() && prior.text(0) != digest)
            throw std::runtime_error("history revision conflict");
        b.committed = true;
        Statement ins(db_, "INSERT OR IGNORE INTO history VALUES(?,?,?,?,?)");
        ins.bind(1, b.symbol);
        ins.bind(2, b.label);
        ins.bind(3, b.revision);
        ins.bind(4, digest);
        ins.bind(5, bar(b).dump());
        ins.row();
        Statement trim(db_,
                       "DELETE FROM history WHERE symbol=? AND label=? AND revision NOT IN (SELECT revision "
                       "FROM history WHERE symbol=? AND label=? ORDER BY revision DESC LIMIT 3)");
        trim.bind(1, b.symbol);
        trim.bind(2, b.label);
        trim.bind(3, b.symbol);
        trim.bind(4, b.label);
        trim.row();
        tx.commit("history");
        return true;
    }
    bool acknowledge(const std::string &key, const std::string &digest) {
        Transaction tx(*this);
        active();
        Statement verified(db_, "SELECT 1 FROM history WHERE digest=?");
        verified.bind(1, digest);
        if (!verified.row())
            throw std::runtime_error("history not durably confirmed");
        Statement proof(db_, "SELECT proof FROM outbox_proofs WHERE k=? AND digest=?");
        proof.bind(1, key);
        proof.bind(2, digest);
        if (proof.row()) {
            auto p = json::parse(proof.text(0));
            auto b = bar(p.at("bar"));
            auto minute = integer(p.at("minute"));
            auto [facts, token] = snapshot(b.symbol, minute);
            if (!facts.empty() && p.at("snapshot") == token) {
                Statement c(db_, "INSERT INTO confirmed VALUES(?,?,?) ON CONFLICT(symbol,minute) DO UPDATE "
                                 "SET digest=excluded.digest");
                c.bind(1, b.symbol);
                c.bind(2, minute);
                c.bind(3, token);
                c.row();
            }
        }
        Statement q(db_, "DELETE FROM outbox WHERE k=? AND digest=?");
        q.bind(1, key);
        q.bind(2, digest);
        q.row();
        bool removed = sqlite3_changes(db_) != 0;
        Statement d(db_, "DELETE FROM outbox_proofs WHERE k=? AND digest=?");
        d.bind(1, key);
        d.bind(2, digest);
        d.row();
        tx.commit("ack");
        return removed;
    }
    void cleanup(Time observed) {
        if (observed < parse_day(identity_.at("day")) + 940 * MINUTE)
            throw std::invalid_argument("cleanup before 15:40");
        Transaction tx(*this);
        sql("DELETE FROM wal; DELETE FROM losses; DELETE FROM confirmed; DELETE FROM pending; DELETE FROM "
            "outbox; DELETE FROM outbox_proofs; DELETE FROM meta WHERE k<>'identity';");
        put("cleaned", true);
        tx.commit("cleanup");
    }
    json inspect() {
        json result;
        for (auto table :
             {"wal", "losses", "confirmed", "decisions", "outbox", "history", "pending", "attempts"}) {
            auto query = "SELECT count(*) FROM " + std::string(table);
            Statement q(db_, query.c_str());
            q.row();
            result[table] = q.number(0);
        }
        result["cleaned"] = get("cleaned");
        result["watermark"] = get("watermark");
        json outbox = json::array();
        Statement q(db_, "SELECT k,digest,payload FROM outbox ORDER BY k");
        while (q.row())
            outbox.push_back({{"key", q.text(0)}, {"digest", q.text(1)}, {"bar", json::parse(q.text(2))}});
        result["outbox_items"] = outbox;
        return result;
    }
};
} // namespace qmt::l1::wire

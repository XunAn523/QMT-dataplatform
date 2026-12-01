#pragma once
#include <cstdint>
#include <type_traits>
namespace qmt {
enum class Kind : std::uint8_t { Fact, SourceProgress, Gap, GenerationChange, StorageAck, StorageFailure, PublishOutcome, StopBarrier };
struct PayloadHandle { std::uint32_t index{}, generation{}; friend bool operator==(PayloadHandle,PayloadHandle)=default; };
struct Envelope {
 std::uint32_t schema_version{1}, symbol_id{}, logical_shard{}, feed_kind{};
 std::uint64_t source_id{}, session_id{}, generation{}, source_epoch{}, owner_epoch{}, route_epoch{};
 std::uint64_t callback_seq{}, lane_seq{}, record_index{}, ingress_ordinal{}, origin_id{};
 std::int64_t source_time_ns{};
 std::uint64_t prefix{}, request_id{};
 Kind kind{Kind::Fact};
 PayloadHandle payload{};
};
enum class EffectKind : std::uint8_t { JournalAppend, ReservePublication, HistoryRead, Publish, ArchiveAppend };
enum class AckStatus : std::uint8_t { Confirmed, Rejected, Unknown };
struct EffectRequest { std::uint64_t request_id{}, prefix{}, owner_epoch{}; EffectKind kind{}; PayloadHandle payload{}; };
struct EffectAck { std::uint64_t request_id{}, prefix{}, owner_epoch{}; AckStatus status{AckStatus::Unknown}; };
static_assert(std::is_trivially_copyable_v<Envelope>);
} // namespace qmt

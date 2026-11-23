from __future__ import annotations

import json
import pytest

from realtime.legacy_compat.redis_latest import (
    LATEST_FRAME_CONTRACT,
    SELECTED_CONTRACT,
    LegacyRealtimeCompatibilityWriter,
)
from realtime.streaming.contracts import FeedKind, RawInput


class Redis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.streams: list[tuple[str, dict[str, str], int, bool]] = []

    def set(self, key: str, value: str) -> None:
        self.values[key] = value

    def xadd(self, key, fields, *, maxlen, approximate):
        self.streams.append((key, dict(fields), maxlen, approximate))


class Datagram:
    def __init__(self) -> None:
        self.documents = []

    def send(self, document):
        self.documents.append(dict(document))
        return True


@pytest.mark.parametrize("failed", [set(), {0}, {1}, {0, 1}])
def test_latest_fanout_attempts_both_replicas_and_keeps_partial_failures(monkeypatch, failed):
    from realtime.legacy_compat.redis_latest import UnixLatestDatagramSender
    calls = []
    class Socket:
        def setblocking(self, flag): assert flag is False
        def sendto(self, payload, path):
            index = len(calls)
            calls.append((payload, path))
            if index in failed: raise FileNotFoundError(path)
        def close(self): pass
    monkeypatch.setattr("realtime.legacy_compat.redis_latest.socket.socket", lambda *a: Socket())
    monkeypatch.setattr("realtime.legacy_compat.redis_latest.socket.AF_UNIX", 1, raising=False)
    sender = UnixLatestDatagramSender("/run/a/latest.sock", replica_path="/run/b/latest.sock")
    assert sender.send({"x": 1}) == (not failed)
    assert len(calls) == 2 and calls[0][0] == calls[1][0]
    for i in range(2):
        assert sender.snapshot()[f"datagram_target_{i}_failure_total"] == int(i in failed)
        assert sender.snapshot()[f"datagram_target_{i}_sent_total"] == int(i not in failed)


@pytest.mark.parametrize("replica", ["relative", "/run/a/latest.sock"])
def test_latest_fanout_rejects_ambiguous_paths(replica):
    from realtime.legacy_compat.redis_latest import UnixLatestDatagramSender
    with pytest.raises(ValueError):
        UnixLatestDatagramSender("/run/a/latest.sock", replica_path=replica)


def test_legacy_writer_preserves_l1_l2_selected_and_stream_contracts() -> None:
    redis = Redis()
    datagram = Datagram()
    writer = LegacyRealtimeCompatibilityWriter(redis=redis, datagram=datagram)
    vendor = {
        "lastPrice": 10.0, "lastClose": 9.8, "time": 1_789_349_460_000,
        "bidPrice": [9.99], "bidVol": [100], "askPrice": [10.01], "askVol": [120],
    }
    raw = json.dumps({"vendor_payload": vendor}, separators=(",", ":")).encode()
    writer.accept_raw(
        RawInput(
            source_id="qmt", source_session_id="epoch", source_generation=2,
            source_sequence=3, feed_sequence=3, feed_kind=FeedKind.L1_TICK,
            symbol="688981.SH", exchange="SSE", received_at_utc_ns=1_789_349_460_000_000_000,
            payload_encoding="qmt-json-lossless", raw_payload=raw, source_sdk_release="fixture",
            source_field_schema_revision="fixture",
        )
    )
    assert json.loads(redis.values["quote:688981.SH"])["bid1_price"] == 9.99
    assert datagram.documents[-1]["contract_version"] == LATEST_FRAME_CONTRACT

    writer.accept_l2(
        {
            "payload": {
                "symbol": "688981.SH", "quality_state": "READY", "source_session_id": "epoch",
                "source_generation": 2, "input_sequence": 4,
                "received_at_utc_ns": 1_789_349_460_000_000_000,
                "event_time_ns": 1_789_349_460_000_000_000,
                "bids": [{"price": 9.99, "quantity": 100}],
                "asks": [{"price": 10.01, "quantity": 120}],
            }
        }
    )
    assert json.loads(redis.values["orderbook:688981.SH"])["bidVol"] == [100]
    selected = json.loads(redis.values["quote:selected:v1:688981.SH"])
    assert selected["contract_version"] == SELECTED_CONTRACT
    assert selected["selected_source"] == "L2"
    assert redis.streams[-1][0] == "qmt:selected:events:688981.SH"
    assert redis.streams[-1][2:] == (1024, True)
    assert datagram.documents[-1]["source"] == "qmt_l2_subscribe"


def test_redis_failure_is_component_local_and_datagram_continues() -> None:
    class FailedRedis(Redis):
        def set(self, key, value):
            raise TimeoutError

        def xadd(self, key, fields, *, maxlen, approximate):
            raise TimeoutError

    datagram = Datagram()
    writer = LegacyRealtimeCompatibilityWriter(redis=FailedRedis(), datagram=datagram)
    writer.accept_l2(
        {"payload": {"symbol": "600000.SH", "quality_state": "READY", "source_session_id": "e",
         "input_sequence": 1, "received_at_utc_ns": 1, "event_time_ns": 1, "bids": [], "asks": []}}
    )
    assert writer.snapshot()["redis_failure_total"] == 3
    assert writer.snapshot()["datagram_sent_total"] == 1


def test_shadow_writer_projects_without_any_external_side_effect() -> None:
    class ForbiddenRedis(Redis):
        def set(self, key, value):
            raise AssertionError("shadow mode must not write Redis")

        def xadd(self, key, fields, *, maxlen, approximate):
            raise AssertionError("shadow mode must not append Redis streams")

    class ForbiddenDatagram(Datagram):
        def send(self, document):
            raise AssertionError("shadow mode must not send to the old socket")

    writer = LegacyRealtimeCompatibilityWriter(
        redis=ForbiddenRedis(),
        datagram=ForbiddenDatagram(),
        external_outputs=False,
    )
    writer.accept_l2(
        {
            "payload": {
                "symbol": "600000.SH",
                "quality_state": "READY",
                "source_session_id": "shadow",
                "input_sequence": 1,
                "received_at_utc_ns": 1,
                "event_time_ns": 1,
                "bids": [],
                "asks": [],
            }
        }
    )
    snapshot = writer.snapshot()
    assert snapshot["external_output_enabled"] == 0
    assert snapshot["output_suppressed_total"] == 4
    assert snapshot["redis_write_total"] == 0
    assert snapshot["datagram_sent_total"] == 0

"""Recorded provider facts through the native edge and real ClickHouse."""

import json
import os
import socket
from concurrent.futures import Future
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep
from uuid import uuid4

import httpx
import pytest
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

from realtime.fit_archive.records import canonical
from realtime.runtime.fact_codec import encode_fact, encode_live_fact
from realtime.runtime.shared_source_control import SharedSourceControlPublisher
from realtime.runtime.zmq_live_bus import ZmqLivePublisher
from realtime.split_runtime.protocol import timestamp
from realtime.standalone.__main__ import check_binaries, serve
from realtime.standalone.bar_ring import BarRing
from realtime.standalone.config import load, sha_file
from realtime.streaming.contracts import FeedKind, RawInput

ROOT = Path(__file__).resolve().parents[3]
DAY = "2026-11-10"
SYMBOL = "600900.SH"
EXTRA = "000001.SZ"
TOKEN = "qmt-standalone-test-token-0123456789"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
START = timestamp(DAY, 9, 30)
NS = 10**9


def fact(index, feed, second, *, count, symbol=SYMBOL, metadata=None, **values):
    source = START + second * NS
    payload = dict(feed_kind=feed.value, event_time_ns=source, derived_policy="raw_only",
                   vendor_payload=dict(time=source // 1_000_000, **values))
    return RawInput(source_id="qmt", source_session_id="provider-fixture", source_generation=1,
                    source_sequence=index, feed_sequence=count, feed_kind=feed, symbol=symbol,
                    exchange="SSE" if symbol.endswith(".SH") else "SZSE",
                    received_at_utc_ns=source + 1_000_000, payload_encoding="qmt-json-lossless",
                    raw_payload=canonical(payload), source_sdk_release="fixture",
                    source_field_schema_revision="qmt-callback-envelope-v1", metadata=metadata or {})


def quoted(index, second, count, *, symbol=SYMBOL, metadata=None):
    raw = fact(index, FeedKind.L2_QUOTE, second, count=count, symbol=symbol, metadata=metadata,
               bidPrice=[10.0], bidVol=[200], askPrice=[10.02], askVol=[300])
    # The production binding adds the normalized snapshot alongside vendor fields.
    payload = json.loads(raw.raw_payload)
    payload.update(operation="snapshot", bids=[dict(price=10.0, quantity=200)],
                   asks=[dict(price=10.02, quantity=300)])
    return replace(raw, raw_payload=canonical(payload))


def replay_frames():
    delivered = [
        fact(1, FeedKind.L1_TICK, -1, count=1, lastPrice=10, volume=100, pvolume=10000, amount=1000),
        quoted(2, 1, 1),
        fact(3, FeedKind.L1_TICK, 2, count=2, lastPrice=10, volume=101, pvolume=10135, amount=1013.50),
        fact(4, FeedKind.L2_ORDER, 3, count=1, entrustNo=101, entrustDirection=1,
             entrustType=1, price=10, volume=10),
        fact(5, FeedKind.L2_TRANSACTION, 4, count=1, buyNo=101, sellNo=100, tradeFlag=1,
             tradeType=0, price=10, volume=5, amount=50),
        quoted(6, 5, 2),
        quoted(7, 6, 1, symbol=EXTRA),
        fact(8, FeedKind.L1_TICK, 65, count=3, lastPrice=11, volume=102, pvolume=10200, amount=1020),
        fact(9, FeedKind.L1_TICK, 125, count=4, lastPrice=12, volume=103, pvolume=10375, amount=1037.50),
    ]
    yield dict(kind="wait", milliseconds=2300)
    previous = 0
    for raw in delivered:
        now = max(previous, raw.received_at_utc_ns)
        yield dict(kind="fact", fact=encode_fact(raw), now_ns=now)
        previous = now
        if raw.source_sequence == 7:
            yield dict(kind="barrier")
    yield dict(kind="barrier")


def profile(tmp_path, *, port, input_frames=None):
    path = tmp_path / "replay.jsonl"
    frames = replay_frames() if input_frames is None else input_frames
    path.write_bytes(b"".join(canonical(row) + b"\n" for row in frames))
    return dict(
        schema="qmt.standalone.v1", root="qmt-standalone", native_bin=os.getenv(
            "QMT_P5_NATIVE_BIN", str(ROOT / "build/native-windows-release/Release")),
        port=0, max_connections=2, queue_capacity=64, l1_symbols=[SYMBOL], l2_symbols=[SYMBOL, EXTRA],
        unit_contract="qmt-l1-pvolume-lots-cny.v2", auction_policy="legacy",
        auction_confirmed=True, baseline_zero_verified=True, cross_session_verified=False,
        clickhouse=dict(url=f"http://127.0.0.1:{port}", database="data_platform_realtime_it_" + uuid4().hex),
        l2_policy=None, source=dict(kind="replay", path="replay.jsonl", sha256=sha_file(path), day=DAY),
    )


def available(action, *, check=lambda value: bool(value), seconds=14):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        try:
            value = action()
            if check(value):
                return value
        except (httpx.TransportError, ValueError):
            pass
        sleep(.05)
    raise AssertionError("service condition did not become ready")


def response(ws, condition, *, seconds=10):
    until = monotonic() + seconds
    while monotonic() < until:
        item = json.loads(ws.recv(timeout=max(.05, until - monotonic())))
        if condition(item):
            return item
    raise AssertionError("expected WebSocket message missing")


@pytest.fixture
def launch(tmp_path, monkeypatch):
    port = os.environ.get("QMT_FIT_CH_PORT")
    if not port:
        pytest.skip("P5 gate requires isolated ClickHouse")
    monkeypatch.setenv("QMT_STANDALONE_CH_USER", os.environ.get("QMT_FIT_CH_USER", "default"))
    monkeypatch.setenv("QMT_STANDALONE_CH_PASSWORD", os.environ.get("QMT_FIT_CH_PASSWORD", ""))
    monkeypatch.setenv("QMT_STANDALONE_BEARER", TOKEN)
    stop, opened, result = Event(), Future(), Future()

    def start(document=None):
        file = tmp_path / "profile.json"
        file.write_bytes(canonical(document or profile(tmp_path, port=port)))
        cfg = load(file)
        check_binaries(cfg)

        def run():
            try:
                serve(cfg, on_open=opened.set_result, stop=stop)
            except BaseException as exc:
                result.set_exception(exc)
            else:
                result.set_result(None)

        thread = Thread(target=run, daemon=True)
        thread.start()
        gateway = opened.result(timeout=20)
        return cfg, f"http://127.0.0.1:{gateway}", f"ws://127.0.0.1:{gateway}"

    yield start
    stop.set()
    result.result(timeout=45)


def test_t06_raw_bars_books_history_and_slow_client(launch):
    cfg, base, websocket = launch()
    history = "/api/v1/realtime/l2/history/snapshots"
    with httpx.Client(base_url=base, timeout=6) as client:
        available(lambda: client.get("/health"), check=lambda r: r.status_code == 200)
        assert client.post(history).status_code == 401
        assert client.get("/api/v1/quote/realtime", params={"symbol": "000000.SH"}).status_code == 400
        assert client.get("/api/v1/quote/realtime", params={"symbol": SYMBOL}).json()["last_price"] is None
        with pytest.raises(InvalidStatus):
            with connect(websocket + "/ws/l2-book?symbols=" + SYMBOL, open_timeout=3):
                pass

        with connect(websocket + "/ws/bars", additional_headers=AUTH, open_timeout=3) as bars, \
             connect(websocket + "/ws/l2-book?symbol=" + SYMBOL, additional_headers=AUTH, open_timeout=3) as slow:
            bars.send(json.dumps({"op":"subscribe","symbols":[SYMBOL],"periods":["1m"]}))
            assert json.loads(bars.recv(timeout=2))["event_type"] == "control.subscribed"
            # A paused reader occupies a connection but cannot accumulate an unbounded queue.
            with pytest.raises(InvalidStatus):
                with connect(websocket + "/ws/quote?symbol=" + SYMBOL, additional_headers=AUTH, open_timeout=3):
                    pass
            try:
                # This functional replay has a 2.3s startup pause and two
                # 12s drain barriers before its final bars. A generic 10s
                # client timeout can expire while the runtime is still valid.
                # The runtime's 12s deadline is unchanged and fails closed.
                seen = [response(bars, lambda item: item.get("event_type") == "bar.final",
                                 seconds=27)["payload"] for _ in range(3)]
            except (AssertionError, TimeoutError) as exc:
                state = client.get("/api/v1/realtime/status", headers=AUTH).json()
                # A client timeout can precede the 12-second runtime barrier deadline.
                # Preserve owned thread positions at that earlier failure too.
                from threading import enumerate as live_threads
                from realtime.standalone.diagnostics import thread_locations
                state['test_worker_stacks'] = thread_locations({t.name:t for t in live_threads()
                    if t.name.startswith('qmt-p5-') or t.name=='split-l1-bars'})
                report = os.getenv('QMT_LOCAL_REPORT')
                if report:
                    (Path(report)/'t06-timeout-state.json').write_bytes(canonical(state)+b'\n')
                raise AssertionError(state) from exc
            assert [row["label_ns"] for row in seen] == [START, START + 60*NS, START + 120*NS]
            assert seen[1]["exact_decimal"]["volume"] == "1.35"
            slow.send(json.dumps({"op": "subscribe", "symbols": [EXTRA]}))
            assert response(slow, lambda x: x.get("symbols") == sorted([EXTRA, SYMBOL]))
            slow.send(json.dumps({"op": "unsubscribe", "symbols": [SYMBOL]}))
            assert response(slow, lambda x: x.get("event_type") == "control.unsubscribed")["symbols"] == [EXTRA]
            slow.send(json.dumps({"op": "subscribe", "symbols": ["000000.SH"]}))
            assert response(slow, lambda x: x.get("event_type") == "control.error")["reason"] == "INVALID_SUBSCRIPTION"

        state = available(lambda: client.get("/api/v1/realtime/status", headers=AUTH).json(),
                          check=lambda x: x.get("replay_complete"))
        assert state["failure"] is None and state["counters"]["bar_publication_attempt"] == 3
        assert state["l2_queue"]["rejected_total"] == 0
        assert state["archive"]["dropped"] == 0
        current = client.get("/api/v1/quote/realtime", params={"symbol": SYMBOL}).json()
        assert current["last_price"] == 12
        assert client.get("/api/v1/realtime/subscriptions").json() == {"l1": [SYMBOL], "l2": sorted([SYMBOL, EXTRA])}
        with connect(websocket + "/ws/poller/l1/quote?symbols=" + SYMBOL, additional_headers=AUTH) as raw:
            assert response(raw, lambda x: x.get("event_type") == "raw.latest")["payload"]["symbol"] == SYMBOL
        with connect(websocket + "/ws/l2/book?symbols=" + SYMBOL, additional_headers=AUTH) as books:
            current = response(books, lambda x: x.get("event_type") == "l2.book")
            assert current["payload"]["symbol"] == SYMBOL

        recovered = client.get("/api/v1/realtime/bars/history", params={"symbols": SYMBOL,
                            "allow_incomplete": "true"}).json()
        assert [row["bar_label_ns"] for row in recovered["bars"]] == [START, START+60*NS, START+120*NS]
        assert Decimal(recovered["bars"][1]["exact_decimal"]["volume"]) == Decimal("1.35")

        def full_snapshot():
            snap = client.post(history, headers=AUTH).json()
            values = snap.get("coverage", [])
            if values and values[0]["queryable_prefix"] == 6:
                return snap
            if "snapshot" in snap:
                client.delete(history + "/" + snap["snapshot"], headers=AUTH)
            return None

        snap = available(full_snapshot)
        url = history + "/" + snap["snapshot"]
        page = client.get(url, headers=AUTH, params={"table": "fit_records", "limit": 2}).json()
        rest = client.get(url, headers=AUTH, params={"table": "fit_records", "after": json.dumps(page["after"])}).json()
        rows = page["rows"] + rest["rows"]
        assert [r["body"]["request"]["op"] for r in rows] == ["configure"] + ["ingest"] * 5
        assert {row["body"]["request"].get("input", {}).get("feed_kind") for row in rows} >= {
            "l2_quote", "l2_order", "l2_transaction",
        }
        assert any(out["stage"] == "internal" for row in rows for out in row["body"]["outputs"])
        exported = client.get(url, headers=AUTH, params={"table": "fit_records", "export": "true"})
        assert list(map(json.loads, exported.text.splitlines())) == rows
        assert client.delete(url, headers=AUTH).status_code == 204
        assert client.get("/lab").status_code == 200


def test_bar_cursor_detects_lag_and_preserves_same_symbol_events():
    ring = BarRing(max_rows=2, max_bytes=100)
    key = ("bars", SYMBOL, "1m")
    for seq in (1, 2):
        ring.append(key, (seq, {}, b"bar"))
    cursor, rows, behind = ring.after(0, {SYMBOL}, {"1m"})
    assert not behind and cursor == 2 and [item[1][0] for item in rows] == [1, 2]
    ring.append(key, (3, {}, b"bar"))
    assert ring.after(0, {SYMBOL}, {"1m"})[2]
    assert ring.after(2, {SYMBOL}, {"1m"})[1][0][1][0] == 3


def ephemeral():
    with socket.socket() as handle:
        handle.bind(("127.0.0.1", 0))
        return "tcp://127.0.0.1:" + str(handle.getsockname()[1])


def test_owner_binary_endpoint_requires_control_manifest_and_fails_closed(launch, tmp_path):
    owner_symbol = "688525.SH"
    manifest = ROOT / "realtime/tests/fixtures/replay/sealed/subscription_parity_manifest.json"
    calendar = ROOT / "deploy/realtime/calendar/cn_a_2026.json"
    sha = sha_file(manifest)
    raw_endpoint, control_endpoint = ephemeral(), ephemeral()
    config = profile(tmp_path, port=os.environ["QMT_FIT_CH_PORT"], input_frames=[])
    config.update(l1_symbols=[owner_symbol], l2_symbols=[owner_symbol])
    config["source"] = dict(kind="owner", raw=raw_endpoint, control=control_endpoint,
                            manifest=str(manifest), manifest_sha256=sha, calendar=str(calendar),
                            calendar_sha256=json.loads(calendar.read_text("utf-8"))["manifest_sha256"],
                            market_key="CN_A")
    with ZmqLivePublisher(raw_endpoint, high_watermark=32, producer_replica_id="fixture-l2") as raw, \
         ZmqLivePublisher(control_endpoint, high_watermark=32, producer_replica_id="qmt-source-control") as control:
        owner = SharedSourceControlPublisher(control, session_id="provider-fixture", generation=1,
                                             subscription_manifest_sha256=sha)
        _, base, websocket = launch(config)
        with httpx.Client(base_url=base, timeout=4, headers=AUTH) as client:
            status = "/api/v1/realtime/status"
            available(lambda: client.get(status), check=lambda r: r.status_code == 200)
            delivered = quoted(1, 1, 1, symbol=owner_symbol, metadata={"subscription_config_hash": sha})
            header, payload = encode_live_fact(delivered)
            topic = "raw.qmt.s0.l2_quote"
            sleep(.25)
            assert raw.try_publish_binary(topic, sequence=1, header=header, payload=payload)
            seen = available(lambda: client.get(status).json(),
                             check=lambda v: v["counters"].get("source_unverified") == 1)
            assert not seen["source_ready"]

            def heartbeat():
                assert owner.heartbeat()
                return client.get(status).json()["source_ready"]

            available(heartbeat)
            assert raw.try_publish_binary(topic, sequence=2, header=header, payload=payload)
            available(lambda: client.get(status).json(),
                      check=lambda v: v["counters"].get("l2_processed") == 1)
            with connect(websocket + "/ws/l2/book?symbol=" + owner_symbol, additional_headers=AUTH) as book:
                assert response(book, lambda v: v.get("event_type") == "l2.book")["payload"]["symbol"] == owner_symbol
            assert owner.disconnected()
            state = available(lambda: client.get(status).json(), check=lambda v: v["failure"])
            assert state["failure"].startswith("source:")
            assert client.get("/api/v1/realtime/subscriptions").status_code == 503


def test_profile_rejects_replay_tamper_and_production_namespace(tmp_path):
    raw = profile(tmp_path, port=8123, input_frames=[])
    path = tmp_path / "config.json"
    path.write_bytes(canonical(raw))
    assert load(path)["source"]["kind"] == "replay"
    raw["clickhouse"]["database"] = "data_platform_realtime"
    path.write_bytes(canonical(raw))
    with pytest.raises(ValueError, match="isolated"):
        load(path)
    raw["clickhouse"]["database"] = "data_platform_realtime_it_" + uuid4().hex
    path.write_bytes(canonical(raw))
    (tmp_path / "replay.jsonl").write_text("modified")
    with pytest.raises(ValueError, match="hash"):
        load(path)

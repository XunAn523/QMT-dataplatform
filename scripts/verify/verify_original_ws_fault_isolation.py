"""Local-only process fault injection. Never connects to production or an SDK.

The test feeds genuine raw envelopes through the production ZMQ transport,
gateway pump and WebSocket app. Only processes created here may be suspended
or terminated. Uses OS process suspension for full-process stall injection.
"""
from __future__ import annotations

import json
import multiprocessing as mp
import os
import socket
import threading
import time

PATHS = ("/ws/quote", "/ws/poller/l2/quote", "/ws/poller/l2/order", "/ws/poller/l2/transaction")


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def gateway(endpoint, listen_port, path):
    import uvicorn
    from realtime.legacy_compat.app import create_legacy_candidate_app
    from realtime.legacy_compat.native_hub import NativePollerHub, original_route_feeds
    from realtime.runtime.live_stages import GatewayLiveWorker
    from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
    from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog
    os.environ["DATA_PLATFORM_ORIGINAL_WS_ROUTE"] = path
    hub = NativePollerHub(enabled_feeds=original_route_feeds(path))
    service = RealtimeService(catalog=SourceCatalog((SourceCapability(source_id="qmt", enabled=True,
        feeds=frozenset(FeedKind), max_depth=10),)), hub=hub)
    def pump():
        with ZmqLiveSubscriber((endpoint,), topics=tuple("raw.qmt.s0."+f for f in original_route_feeds(path)), high_watermark=1024) as subscriber:
            worker = GatewayLiveWorker(subscriber=subscriber, hub=hub)
            while True:
                worker.pump(max_messages=128, timeout_ms=50)
    threading.Thread(target=pump, daemon=True).start()
    uvicorn.run(create_legacy_candidate_app(service, native_only=True), host="127.0.0.1",
                port=listen_port, log_level="error", access_log=False)


def suspend_child(child, suspended):
    assert child.pid and child.is_alive()
    if os.name == "nt":
        import ctypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        handle = kernel.OpenProcess(0x0800, False, child.pid)
        if not handle:
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            ntdll = ctypes.WinDLL("ntdll")
            action = ntdll.NtSuspendProcess if suspended else ntdll.NtResumeProcess
            action.argtypes = [ctypes.c_void_p]
            if action(handle) != 0:
                raise RuntimeError("child process suspension failed")
        finally:
            kernel.CloseHandle(handle)
    else:
        import signal
        os.kill(child.pid, signal.SIGSTOP if suspended else signal.SIGCONT)


def run():
    from websockets.sync.client import connect
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher
    from realtime.streaming import RawInput, FeedKind

    endpoint = f"tcp://127.0.0.1:{port()}"
    ports = [port() for _ in PATHS]
    children, sockets = [], []
    stop = threading.Event()
    counter = [0]
    source_errors = []
    def source():
        try:
            with ZmqLivePublisher(endpoint, high_watermark=128) as publisher:
                output = QmtSourceLivePublisher(publisher)
                while not stop.is_set():
                    counter[0] += 1
                    seq, now = counter[0], time.time_ns()
                    for feed in FeedKind:
                        vendor = {"time": now//1_000_000, "lastPrice": 10.0, "price": 10.0,
                                  "volume": seq, "bidPrice": [9.99]*10, "askPrice": [10.01]*10,
                                  "bidVol": [100]*10, "askVol": [200]*10}
                        assert output.publish(RawInput(source_id="qmt", source_session_id="isolation-test",
                            source_generation=1, source_sequence=seq*4+list(FeedKind).index(feed),
                            feed_sequence=seq, feed_kind=feed, symbol="688008.SH", exchange="SSE",
                            received_at_utc_ns=now, payload_encoding="qmt-json-lossless",
                            raw_payload=json.dumps({"vendor_payload": vendor}).encode(),
                            source_sdk_release="ws-substitute-test", source_field_schema_revision="test",
                            metadata={"native_callback_seq": seq, "period_callback_seq": seq, "symbol_period_seq": seq}))
                    stop.wait(.01)
        except BaseException as error:
            source_errors.append(type(error).__name__)
    producer = threading.Thread(target=source, daemon=True)
    producer.start()

    def progress(index, after):
        deadline = time.monotonic()+8
        while time.monotonic() < deadline:
            value = json.loads(sockets[index].recv(timeout=2))
            if index == 0:
                seq = value.get("data", {}).get("688008.SH", {}).get("event_seq", 0)
            elif index == 1:
                seq = value.get("data", {}).get("688008.SH", {}).get("symbol_period_seq", 0)
            else:
                seq = value.get("symbol_period_seq", 0)
            if seq > after:
                return seq
        raise AssertionError(f"business data did not advance on {PATHS[index]}")

    evidence = []
    try:
        context = mp.get_context("spawn")
        for listen, path in zip(ports, PATHS):
            child = context.Process(target=gateway, args=(endpoint, listen, path))
            child.start(); children.append(child)
        for listen, path in zip(ports, PATHS):
            for attempt in range(100):
                try:
                    ws = connect(f"ws://127.0.0.1:{listen}{path}?symbols=688008.SH", proxy=None,
                                 open_timeout=.5, close_timeout=.2)
                    sockets.append(ws); break
                except (OSError, TimeoutError):
                    time.sleep(.05)
            else:
                raise AssertionError("child gateway did not start")
        for index in range(4):
            progress(index, counter[0])
        # Each stalled route must leave all three other EXISTING connections
        # receiving later business events, not merely heartbeat/first frames.
        for victim, child in enumerate(children):
            suspend_child(child, True)
            try:
                time.sleep(1.0)
                boundary = counter[0]
                observed = {PATHS[i]: progress(i, boundary) for i in range(4) if i != victim}
                evidence.append({"fault": "process_suspended", "victim": PATHS[victim],
                                 "boundary": boundary, "business_sequences": observed})
            finally:
                suspend_child(child, False)
            progress(victim, counter[0])
        children[2].terminate(); children[2].join(timeout=5)
        time.sleep(1.0)
        boundary = counter[0]
        evidence.append({"fault": "process_terminated", "victim": PATHS[2], "boundary": boundary,
                         "business_sequences": {PATHS[i]: progress(i, boundary) for i in (0,1,3)}})
        assert not source_errors, source_errors
        return {"passed": True, "source_cycles": counter[0], "faults": evidence,
                "production_touched": False, "shared_source_or_host_failure_covered": False}
    finally:
        stop.set(); producer.join(timeout=3)
        for ws in sockets:
            ws.close()
        for child in children:
            if child.is_alive(): child.terminate()
            child.join(timeout=5)


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False))

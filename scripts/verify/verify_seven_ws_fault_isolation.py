"""Local child-process tests only: stalls, deaths and reconnects of seven routes."""
import json
import multiprocessing as mp
import threading
import time
from scripts.verify.verify_original_ws_fault_isolation import PATHS as ORIGINAL, gateway, port, suspend_child
from scripts.verify.probe_isolated_stream_ws import subscribe

PATHS = (*ORIGINAL, '/ws/raw', '/ws/l2-book', '/ws/bars')


def stream_gateway(endpoint, listen, route):
    import uvicorn
    from realtime.runtime.live_stages import GatewayLiveWorker
    from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
    from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog
    from realtime.ws_gateway.app import create_app
    service = RealtimeService(catalog=SourceCatalog((SourceCapability(source_id='qmt', enabled=True,
        feeds=frozenset(FeedKind), max_depth=10, bar_periods=frozenset({'1m'}), bar_input_feed=FeedKind.L2_TRANSACTION),)))
    topic = {'/ws/raw': 'raw.qmt.', '/ws/l2-book': 'public.l2', '/ws/bars': 'public.bars'}[route]
    def pump():
        with ZmqLiveSubscriber((endpoint,), topics=(topic,), high_watermark=128) as subscriber:
            worker = GatewayLiveWorker(subscriber=subscriber, hub=service.hub)
            while True: worker.pump(max_messages=128, timeout_ms=50)
    threading.Thread(target=pump, daemon=True).start()
    uvicorn.run(create_app(service, stream_route=route), host='127.0.0.1', port=listen,
                access_log=False, log_level='error')


def run():
    from websockets.sync.client import connect
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher
    from realtime.streaming import RawInput, FeedKind
    endpoint = f'tcp://127.0.0.1:{port()}'
    ports = [port() for _ in PATHS]
    children, sockets, faults, errors = [], [], [], []
    stop, counter = threading.Event(), [0]
    def source():
        try:
            with ZmqLivePublisher(endpoint, high_watermark=128) as pub:
                output = QmtSourceLivePublisher(pub)
                while not stop.is_set():
                    counter[0] += 1
                    seq, now = counter[0], time.time_ns()
                    for index, feed in enumerate(FeedKind):
                        vendor = dict(time=now//1000000, price=10., lastPrice=10., volume=seq,
                                      bidPrice=[9.99]*10, askPrice=[10.01]*10, bidVol=[100]*10, askVol=[200]*10)
                        assert output.publish(RawInput(source_id='qmt', source_session_id='fault-test', source_generation=1,
                            source_sequence=seq*4+index, feed_sequence=seq, feed_kind=feed, symbol='688008.SH', exchange='SSE',
                            received_at_utc_ns=now, payload_encoding='qmt-json-lossless', raw_payload=json.dumps({'vendor_payload':vendor}).encode(),
                            source_sdk_release='test', source_field_schema_revision='test',
                            metadata=dict(native_callback_seq=seq, period_callback_seq=seq, symbol_period_seq=seq)))
                    for topic, stream, kind in [('public.l2', 'l2-book', 'l2.book'), ('public.bars', 'bars', 'bar.update')]:
                        assert pub.try_publish(topic, sequence=seq, payload=dict(event_type=kind, event_id=f'{stream}-{seq}',
                            source_id='qmt', stream=stream, published_at_utc_ns=now,
                            payload=dict(symbol='688008.SH', period='1m', source_generation=1, test_sequence=seq,
                                         bids=[{'price':9.99,'volume':100}]*10, asks=[{'price':10.01,'volume':100}]*10)))
                    stop.wait(.01)
        except BaseException as exc: errors.append(type(exc).__name__)
    producer = threading.Thread(target=source, daemon=True); producer.start()
    ctx = mp.get_context('spawn')
    def start(index):
        child = ctx.Process(target=gateway if index < 4 else stream_gateway, args=(endpoint, ports[index], PATHS[index]))
        child.start(); return child
    def connection(index):
        path = PATHS[index] + ('?symbols=688008.SH' if index < 4 else '')
        for _ in range(100):
            try:
                ws = connect(f'ws://127.0.0.1:{ports[index]}{path}', proxy=None, open_timeout=.5, close_timeout=.2)
                if index >= 4: ws.send(json.dumps(subscribe(PATHS[index])))
                return ws
            except (OSError, TimeoutError): time.sleep(.05)
        raise AssertionError('test child did not start')
    def progress(index, boundary):
        deadline = time.monotonic()+8
        while time.monotonic()<deadline:
            try:
                frame = json.loads(sockets[index].recv(timeout=3))
            except Exception as exc:
                raise AssertionError(f'{PATHS[index]} receive failed; source errors={errors}') from exc
            if index == 0: seq = frame.get('data', {}).get('688008.SH', {}).get('event_seq', 0)
            elif index == 1: seq = frame.get('data', {}).get('688008.SH', {}).get('symbol_period_seq', 0)
            elif index < 4: seq = frame.get('symbol_period_seq', 0)
            elif index == 4: seq = frame.get('payload', {}).get('feed_sequence', 0)
            else: seq = frame.get('payload', {}).get('test_sequence', 0)
            if seq > boundary: return seq
        raise AssertionError(f'no fresh business frame: {PATHS[index]}')
    try:
        children = [start(i) for i in range(7)]
        sockets = [connection(i) for i in range(7)]
        for i in range(7): progress(i, counter[0])
        for victim in range(7):
            suspend_child(children[victim], True)
            try:
                time.sleep(.6); boundary=counter[0]
                observed={PATHS[i]:progress(i,boundary) for i in range(7) if i!=victim}
                faults.append(dict(fault='suspend',victim=PATHS[victim],boundary=boundary,progress=observed))
            finally: suspend_child(children[victim],False)
            progress(victim,counter[0])
        for victim in range(4,7):
            children[victim].terminate(); children[victim].join(timeout=5)
            boundary=counter[0]
            observed={PATHS[i]:progress(i,boundary) for i in range(7) if i!=victim}
            sockets[victim].close(); children[victim]=start(victim); sockets[victim]=connection(victim)
            recovered=progress(victim,counter[0])
            faults.append(dict(fault='terminate-reconnect',victim=PATHS[victim],boundary=boundary,progress=observed,recovered=recovered))
        assert not errors, errors
        return dict(passed=True,faults=faults,production_touched=False,
                    coverage='gateway processes and transport; not SDK fitting accuracy, host or source failure')
    finally:
        stop.set(); producer.join(timeout=3)
        for ws in sockets: ws.close()
        for child in children:
            if child.is_alive(): child.terminate()
            child.join(timeout=5)


if __name__ == '__main__': print(json.dumps(run()))

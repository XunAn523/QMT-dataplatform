import sys
import subprocess
import time
from dataclasses import replace

import pytest

from realtime.runtime.business_source_service import SourceServiceError, validate_config


def valid_config(tmp_path):
    root = '/tmp/business-source-config' if sys.platform == 'win32' else tmp_path.as_posix()
    if not root.startswith('/'):
        root = '/' + root
    return dict(lane='L2', raw_endpoint=f'ipc://{root}/raw.sock',
                control_endpoint=f'ipc://{root}/control.sock',
                output_endpoint=f'ipc://{root}/out.sock', symbols=('600900.SH',),
                shard_count=1, shard_index=0, high_watermark=64,
                control_timeout_ms=5000, startup_timeout_ms=5000)


def test_service_config_rejects_shared_endpoints_and_invalid_bounds(tmp_path):
    config = valid_config(tmp_path)
    validate_config(**config)
    for key, value in (('output_endpoint', config['raw_endpoint']),
                       ('output_endpoint', config['raw_endpoint'].replace('/raw.sock', '//raw.sock')),
                       ('control_endpoint', 'tcp://0.0.0.0:7000'),
                       ('symbols', ('600900.SH', '600900.SH')),
                       ('shard_index', 1), ('control_timeout_ms', 0)):
        invalid = dict(config, **{key: value})
        with pytest.raises(SourceServiceError):
            validate_config(**invalid)


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix IPC subprocess requires Linux')
def test_business_source_runs_in_independent_process_over_ipc(tmp_path):
    from realtime.runtime.fact_codec import decode_live_fact
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.shared_source_control import SharedSourceControlPublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
    from realtime.tests.runtime.test_live_stages import fact

    config = valid_config(tmp_path)
    original = fact()
    config['symbols'] = (original.symbol,)
    with ZmqLivePublisher(config['raw_endpoint'], high_watermark=64, observe_subscriptions=True) as raw, \
         ZmqLivePublisher(config['control_endpoint'], high_watermark=64, observe_subscriptions=True,
                          producer_replica_id='qmt-source-control') as control, \
         ZmqLiveSubscriber((config['output_endpoint'],), topics=('raw.qmt.s0.l2_quote',),
                           high_watermark=64) as output:
        args = [sys.executable, '-m', 'realtime.runtime.business_source_service',
                '--lane', 'L2', '--raw-endpoint', config['raw_endpoint'],
                '--control-endpoint', config['control_endpoint'], '--output-endpoint', config['output_endpoint'],
                '--symbols', original.symbol, '--shard-count', '1', '--shard-index', '0',
                '--high-watermark', '64', '--control-timeout-ms', '5000', '--startup-timeout-ms', '5000']
        process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            raw.wait_for_test_subscription('raw.qmt.s0.l2_quote')
            control.wait_for_test_subscription('control.qmt.source.v1')
            owner = SharedSourceControlPublisher(control, session_id=original.source_session_id,
                                                 generation=original.source_generation)
            source = QmtSourceLivePublisher(raw)
            deadline = time.monotonic() + 4
            messages = ()
            while time.monotonic() < deadline and not messages:
                assert owner.heartbeat()
                assert source.publish(original)
                messages = output.poll(max_messages=1, timeout_ms=100)
            assert messages and decode_live_fact(messages[0].binary_header, messages[0].binary_payload) == original
        finally:
            process.terminate()
            process.communicate(timeout=5)
        assert process.returncode == 0


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix IPC subprocess requires Linux')
def test_one_simulated_source_drives_two_isolated_business_processes(tmp_path):
    from realtime.runtime.fact_codec import decode_live_fact
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.shared_source_control import SharedSourceControlPublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
    from realtime.streaming.contracts import FeedKind
    from realtime.tests.runtime.test_live_stages import fact

    config = valid_config(tmp_path)
    l1_endpoint = f'ipc://{tmp_path}/l1.sock'
    l2_endpoint = f'ipc://{tmp_path}/l2.sock'
    l2 = fact()
    l1 = replace(l2, feed_kind=FeedKind.L1_TICK, raw_payload=b'{}')
    with ZmqLivePublisher(config['raw_endpoint'], high_watermark=64, observe_subscriptions=True) as raw, \
         ZmqLivePublisher(config['control_endpoint'], high_watermark=64, observe_subscriptions=True,
                          producer_replica_id='qmt-source-control') as control, \
         ZmqLiveSubscriber((l1_endpoint,), topics=('raw.qmt.s0.l1_tick',), high_watermark=64) as out_l1, \
         ZmqLiveSubscriber((l2_endpoint,), topics=('raw.qmt.s0.l2_quote',), high_watermark=64) as out_l2:
        processes = []
        try:
            for lane, endpoint in (('L1', l1_endpoint), ('L2', l2_endpoint)):
                args = [sys.executable, '-m', 'realtime.runtime.business_source_service',
                        '--lane', lane, '--raw-endpoint', config['raw_endpoint'],
                        '--control-endpoint', config['control_endpoint'], '--output-endpoint', endpoint,
                        '--symbols', l2.symbol, '--shard-count', '1', '--shard-index', '0',
                        '--high-watermark', '64', '--control-timeout-ms', '5000', '--startup-timeout-ms', '5000']
                processes.append(subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE))
                raw.wait_for_test_subscription('raw.qmt.s0.l1_tick' if lane == 'L1'
                                               else 'raw.qmt.s0.l2_quote')
            control.wait_for_test_subscription('control.qmt.source.v1')
            owner = SharedSourceControlPublisher(control, session_id=l2.source_session_id,
                                                 generation=l2.source_generation)
            source = QmtSourceLivePublisher(raw)
            deadline, received_l1, received_l2 = time.monotonic() + 4, (), ()
            while time.monotonic() < deadline and not (received_l1 and received_l2):
                assert owner.heartbeat()
                assert source.publish(l1) and source.publish(l2)
                if not received_l1:
                    received_l1 = out_l1.poll(max_messages=1, timeout_ms=100)
                if not received_l2:
                    received_l2 = out_l2.poll(max_messages=1, timeout_ms=100)
            assert received_l1 and received_l2
            assert decode_live_fact(received_l1[0].binary_header, received_l1[0].binary_payload) == l1
            assert decode_live_fact(received_l2[0].binary_header, received_l2[0].binary_payload) == l2
            # A symbol outside the approved L2 manifest must stop only that
            # business process; the independent L1 process keeps forwarding.
            assert source.publish(replace(l2, symbol='000333.SZ'))
            assert processes[1].wait(timeout=3) == 1
            next_l1 = replace(l1, source_sequence=2, feed_sequence=2)
            deadline, l1_continued = time.monotonic() + 3, False
            while time.monotonic() < deadline and not l1_continued:
                assert owner.heartbeat() and source.publish(next_l1)
                for message in out_l1.poll(max_messages=16, timeout_ms=100):
                    if decode_live_fact(message.binary_header, message.binary_payload) == next_l1:
                        l1_continued = True
            assert l1_continued and processes[0].poll() is None
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                process.communicate(timeout=5)
        assert processes[0].returncode == 0 and processes[1].returncode == 1

from realtime.benchmarks.process_fit_latency import run_process_fit_latency
import os
import pytest


@pytest.mark.parametrize('transport', ['tcp', pytest.param('ipc', marks=pytest.mark.skipif(os.name != 'posix', reason='POSIX IPC'))])
def test_separate_process_fit_measures_real_messages_and_not_ws_capacity(transport):
    report=run_process_fit_latency(samples=32,warmup=8,symbols=8,transport=transport)
    assert report['execution_model']==('separate_process_ipc' if transport == 'ipc' else 'separate_process_loopback')
    assert report['environment']['transport']==transport
    assert report['integrity']['outputs']==32
    assert report['integrity']['sequence_errors']==0
    assert report['integrity']['output_would_block_total']==0
    assert report['callback_raw_zmq_normalize_fit_l2_zmq']['samples']==32
    assert report['worker_stage_latency']['total_ns']['samples']==32
    assert report['sdk_invoked'] is False
    assert report['gc_policy']['automatic_cyclic_gc_disabled']
    assert report['environment']['source_pid'] != report['environment']['worker_pid']
    for sample in report['worst_samples']:
        assert sample['fit_send_completed_mono_ns'] - sample['callback_started_mono_ns'] == sample['end_to_end_ns']


def test_unknown_transport_rejected():
    with pytest.raises(ValueError, match='transport'):
        run_process_fit_latency(samples=32,warmup=8,symbols=8,transport='unknown')

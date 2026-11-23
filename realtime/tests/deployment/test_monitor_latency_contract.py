import pytest

from scripts.verify.monitor_realtime_production import callback_fit_window
from realtime.runtime.live_stages import _ThresholdLatencyCounters


def callback_metrics(values):
    counters = _ThresholdLatencyCounters()
    for value in values:
        counters.observe(value)
    return '\n'.join(
        f'data_platform_realtime_{key}{{role="l2-worker",replica="r0"}} {value}'
        for key, value in counters.snapshot().items()
    )


@pytest.mark.parametrize('ns,status', [(999_999, 'PASS'), (1_000_000, 'PASS'), (1_000_001, 'FAIL')])
def test_callback_p99_new_contract_exact_boundary_retains_old_counter(ns, status):
    baseline = callback_fit_window(callback_metrics([]), None, identity={'pid': '1'})
    result = callback_fit_window(callback_metrics([ns] * 100), baseline, identity={'pid': '1'})
    assert result['status'] == status
    assert result['p99_limit_ns'] == 1_000_000
    assert next(iter(result['per_replica'].values()))['over_500us_total'] == 100


def test_worker_missing_or_stale_samples_are_not_current_latency_pass():
    from scripts.verify.monitor_realtime_production import worker_processing_window
    payload = ('data_platform_realtime_internal_fit_total_latency_samples_total{role="l2-worker",replica="r0"} 1000\n'
               'data_platform_realtime_internal_fit_total_latency_p99_ns{role="l2-worker",replica="r0"} 750000\n')
    first = worker_processing_window(payload, None, identity={'pid': '1'})
    assert first['status'] == 'UNVERIFIED'
    stale = worker_processing_window(payload, first, identity={'pid': '1'})
    assert stale['reason'] == 'no_new_samples'
    fresh = worker_processing_window(payload.replace(' 1000\n', ' 1100\n'), first, identity={'pid': '1'})
    assert fresh['status'] == 'PASS'
    assert fresh['quantile_scope'] == 'process_lifetime'
    assert worker_processing_window(payload, first, identity={'pid': '2'})['status'] == 'UNVERIFIED'


@pytest.mark.parametrize('ns,status', [(999_999, 'PASS'), (1_000_000, 'PASS'), (1_000_001, 'FAIL')])
def test_worker_p99_new_contract_boundary(ns, status):
    from scripts.verify.monitor_realtime_production import worker_processing_window
    def payload(count):
        return (f'data_platform_realtime_internal_fit_total_latency_samples_total{{role="l2-worker",replica="r0"}} {count}\n'
                f'data_platform_realtime_internal_fit_total_latency_p99_ns{{role="l2-worker",replica="r0"}} {ns}\n')
    first = worker_processing_window(payload(10), None, identity={'pid': '1'})
    assert worker_processing_window(payload(110), first, identity={'pid': '1'})['status'] == status


def test_formal_two_replica_contract_rejects_single_replica_and_missing_generation():
    from scripts.verify.monitor_realtime_production import worker_processing_window
    callback = callback_metrics([750_000] * 100)
    worker = ('data_platform_realtime_internal_fit_total_latency_samples_total{role="l2-worker",replica="r0"} 100\n'
              'data_platform_realtime_internal_fit_total_latency_p99_ns{role="l2-worker",replica="r0"} 750000\n')
    for evaluate, payload in ((callback_fit_window, callback), (worker_processing_window, worker)):
        assert evaluate(payload, None, identity={'pid': '1'}, minimum_replicas=2)['reason'] == 'missing_replica_metrics'
        assert evaluate(payload, None, identity={})['reason'] == 'missing_process_identity'
        two = payload + '\n' + payload.replace('replica="r0"', 'replica="r1"')
        baseline = evaluate(two, None, identity={'pid': '1'}, minimum_replicas=2)
        assert baseline['reason'] == 'no_previous_window'


def queue_diagnostic_metrics(*, overflow=0, resync=0, wait_samples=0):
    lines = []
    for index in range(6):
        labels = f'role="ws-gateway",replica="r{index}"'
        values = {
            'capacity': 4096, 'consumed_active_total': 10, 'depth': 0,
            'overflow_active_total': overflow if index == 0 else 0,
            'peak': 5, 'published_active_total': 10,
        }
        lines.extend(f'data_platform_realtime_consumer_queue_{name}{{{labels}}} {value}'
                     for name, value in values.items())
        lines.append(f'data_platform_realtime_consumer_resync_total{{{labels}}} '
                     f'{resync if index == 0 else 0}')
    for index in range(2):
        labels = f'role="l2-worker",replica="w{index}"'
        values = {'samples_total': wait_samples, 'p50_ns': 100, 'p95_ns': 200,
                  'p99_ns': 300, 'p999_ns': 400, 'max_ns': 500}
        lines.extend(f'data_platform_realtime_raw_queue_wait_latency_{name}{{{labels}}} {value}'
                     for name, value in values.items())
    return '\n'.join(lines)


def test_queue_diagnostics_preserve_weekend_no_sample_as_unverified_market_evidence():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    result = derived_queue_diagnostics(queue_diagnostic_metrics())
    assert result['measurement_scope'] == 'diagnostic_only_not_market_acceptance'
    assert result['consumer_queue']['pressure_status'] == 'CLEAR'
    assert result['consumer_queue']['replica_count'] == 6
    assert result['raw_queue_wait']['availability'] == 'AVAILABLE'
    assert result['raw_queue_wait']['sample_state'] == 'EMPTY'


def test_queue_diagnostics_report_overflow_without_muting_or_reclassifying_it():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    result = derived_queue_diagnostics(queue_diagnostic_metrics(overflow=1, wait_samples=100))
    assert result['consumer_queue']['pressure_status'] == 'DETECTED'
    assert result['consumer_queue']['overflow_active_total'] == 1
    assert result['raw_queue_wait']['sample_state'] == 'NONEMPTY'
    assert result['raw_queue_wait']['samples_total'] == 200


def test_queue_diagnostics_require_complete_replica_metrics():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    result = derived_queue_diagnostics(queue_diagnostic_metrics().replace(
        'data_platform_realtime_consumer_queue_peak{role="ws-gateway",replica="r5"} 5', ''))
    assert result['consumer_queue']['availability'] == 'UNVERIFIED'
    assert result['consumer_queue']['pressure_status'] == 'UNVERIFIED'


def test_queue_diagnostics_ignore_legacy_gateway_resync_without_queue_metrics():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    payload = queue_diagnostic_metrics() + (
        '\ndata_platform_realtime_consumer_resync_total'
        '{role="ws-gateway",replica="blue-r0"} 12')
    result = derived_queue_diagnostics(payload)
    assert result['consumer_queue']['availability'] == 'AVAILABLE'
    assert result['consumer_queue']['replica_count'] == 6
    assert all('replica="blue-r0"' not in replica
               for replica in result['consumer_queue']['per_replica'])


def test_queue_diagnostic_window_reports_new_resync_and_wait_samples():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    identity = {'host_boot_id': 'boot', 'workers': 'same'}
    before = derived_queue_diagnostics(
        queue_diagnostic_metrics(resync=2, wait_samples=100), identity=identity)
    result = derived_queue_diagnostics(
        queue_diagnostic_metrics(resync=3, wait_samples=125), before, identity=identity)
    assert result['window']['status'] == 'DETECTED'
    assert result['window']['reason'] == 'new_consumer_resync'
    assert result['window']['consumer_resync_total_delta'] == 1
    assert result['window']['raw_queue_wait_samples_delta'] == 50
    assert result['raw_queue_wait']['quantile_scope'] == 'process_lifetime'


def test_queue_diagnostic_window_stays_unverified_across_process_change():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    before = derived_queue_diagnostics(queue_diagnostic_metrics(wait_samples=100),
                                       identity={'generation': 1})
    result = derived_queue_diagnostics(queue_diagnostic_metrics(wait_samples=125), before,
                                       identity={'generation': 2})
    assert result['window']['status'] == 'UNVERIFIED'
    assert result['window']['reason'] == 'process_identity_changed'


def test_queue_diagnostic_window_rejects_counter_reset():
    from scripts.verify.monitor_realtime_production import derived_queue_diagnostics
    identity = {'generation': 1}
    before = derived_queue_diagnostics(
        queue_diagnostic_metrics(resync=2, wait_samples=100), identity=identity)
    result = derived_queue_diagnostics(
        queue_diagnostic_metrics(resync=1, wait_samples=125), before, identity=identity)
    assert result['window']['status'] == 'UNVERIFIED'
    assert result['window']['reason'] == 'counter_reset_or_invalid'

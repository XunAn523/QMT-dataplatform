from scripts.verify.monitor_realtime_production import callback_fit_window, restart_window


def metrics(samples=1000, over=0, missing=0):
    values = dict(samples_total=samples, over_500us_total=over, over_1ms_total=over,
                  over_2ms_total=0, timestamp_missing_total=missing)
    return '\n'.join(f'data_platform_realtime_callback_fit_e2e_{key}{{role="l2-worker",replica="r0"}} {value}'
                     for key, value in values.items())


def test_callback_window_uses_real_deltas_not_cached_processing_p99():
    first = callback_fit_window(metrics(), None, identity={'worker': '1'})
    assert first['status'] == 'UNVERIFIED'
    assert callback_fit_window(metrics(), first, identity={'worker': '1'})['reason'] == 'no_new_samples'
    assert callback_fit_window(metrics(1001), first, identity={'worker': '1'})['reason'] == 'insufficient_samples'
    assert callback_fit_window(metrics(2000, 10), first, identity={'worker': '1'})['status'] == 'PASS'
    assert callback_fit_window(metrics(2000, 11), first, identity={'worker': '1'})['status'] == 'FAIL'
    assert callback_fit_window(metrics(2000, 0, 1), first, identity={'worker': '1'})['status'] == 'FAIL'
    assert callback_fit_window(metrics(10), first, identity={'worker': '1'})['reason'] == 'counter_reset_or_invalid'
    assert callback_fit_window(metrics(2000), first, identity={'worker': '2'})['reason'] == 'process_or_replica_changed'


def test_restart_history_does_not_hide_new_manual_or_auto_restarts():
    units = {'a': {'MainPID': '1', 'NRestarts': '1'}}
    assert restart_window(units, units)['changed_units'] == []
    assert restart_window(units, None)['historical_restarts'] == {'a': 1}
    assert restart_window({'a': {'MainPID': '2', 'NRestarts': '1'}}, units)['changed_units'] == ['a']

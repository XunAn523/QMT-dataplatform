from datetime import datetime, timedelta, timezone

import pytest

from deploy.realtime.linux import deploy_subscription_watchlist_20261019 as tool


@pytest.mark.parametrize('day,hour,allowed', [
    ('2026-10-19', 14, False),
    ('2026-10-19', 15, True),
    ('2026-10-19', 17, True),
    ('2026-10-19', 18, False),
    ('2026-10-20', 15, False),
])
def test_only_approved_postclose_window(day, hour, allowed):
    now = datetime.fromisoformat(day).replace(
        hour=hour, tzinfo=timezone(timedelta(hours=8))
    )
    if allowed:
        tool.window(now)
    else:
        with pytest.raises(RuntimeError):
            tool.window(now)


def test_api_dropins_replace_only_one_frozen_hash():
    saved = {unit: b'prefix ' + tool.OLD_MANIFEST_SHA256.encode() + b' suffix'
             for unit, _ in tool.API}
    updated = tool.checked_api_dropins(saved, 'b' * 64)
    for unit, _ in tool.API:
        assert updated[unit] == saved[unit].replace(
            tool.OLD_MANIFEST_SHA256.encode(), b'b' * 64
        )
    saved[next(iter(saved))] += tool.OLD_MANIFEST_SHA256.encode()
    with pytest.raises(ValueError):
        tool.checked_api_dropins(saved, 'b' * 64)


def test_original_gateways_exactly_protected():
    assert len(tool.ORIGINAL_UNITS) == 8
    assert len(set(tool.ORIGINAL_UNITS)) == 8
    assert set(tool.ORIGINAL_UNITS).issubset(tool.PROTECTED_UNITS)
    assert tool.SOURCE not in {unit for unit, _ in tool.API}
    assert tool.SOURCE not in tool.PROTECTED_UNITS
    assert len(tool.ROUTES) == 4


def test_terminal_source_failure_is_reported_without_waiting(monkeypatch):
    monkeypatch.setattr(tool, 'source_state', lambda: {
        'ActiveState': 'failed', 'Result': 'exit-code',
    })
    with pytest.raises(RuntimeError, match='source startup failed: exit-code'):
        tool.wait_source('a' * 64, (65, 46), '0', '0', lambda: None)


def test_single_start_preserves_failed_counters_and_resets_only_source(monkeypatch):
    calls = []
    failed = {'ActiveState': 'failed', 'MainPID': '0', 'NRestarts': '3'}
    monkeypatch.setattr(tool, 'source_state', lambda: dict(failed))
    monkeypatch.setattr(tool, 'run', lambda *args, **kwargs: calls.append(args))
    monkeypatch.setattr(tool, 'source_command', lambda action: calls.append((action, tool.SOURCE)))
    report = {}
    tool.start_source_once(report, 'rollback')
    assert report['source_start_attempts'][0]['before_reset'] == failed
    assert calls == [('systemctl', 'reset-failed', tool.SOURCE), ('start', tool.SOURCE)]


def test_datacenter_port_inventory_matches_endpoints_not_substrings():
    assert tool.port_states_present('ESTAB 0 0 127.0.0.1:58620 127.0.0.1:45102', (58620,))
    assert tool.port_states_present('ESTAB 0 0 [::1]:45102 [::1]:58620', (58620,))
    assert not tool.port_states_present('ESTAB 0 0 127.0.0.1:15862 127.0.0.1:45102', (5862,))


def test_unknown_datacenter_consumer_blocks_stop(monkeypatch):
    calls = []
    def command(*args, **kwargs):
        calls.append(args)
        return 'ESTAB 0 0 127.0.0.1:58620 127.0.0.1:45102'
    monkeypatch.setattr(tool, 'run', command)
    with pytest.raises(RuntimeError, match='connected consumer'):
        tool.restart_datacenter_once({}, '127.0.0.1', 58620, lambda: None)
    assert calls == [('ss', '-tnH')]

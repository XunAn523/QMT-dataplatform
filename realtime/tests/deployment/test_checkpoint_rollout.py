from pathlib import Path
import pytest

from deploy.realtime.linux import roll_checkpoint_recovery as roll


@pytest.mark.parametrize('commit', ['dev', 'a'*39, 'a'*40+';exit', '../release'])
def test_config_requires_full_immutable_sha(commit):
    with pytest.raises(ValueError):
        roll.candidate_config(commit)


def test_config_is_checkpoint_only_and_bounded():
    config = roll.candidate_config('a'*40)
    assert '--role checkpoint-worker' in config
    assert 'RECOVERY_MAX_RECORDS=50000' in config
    assert 'Restart=no' in config
    assert 'TimeoutStartSec=16min' in config
    assert 'qmt-source' not in config
    assert 'EnvironmentFile=' not in config


def test_resident_inventory_excludes_historical_oneshots_without_dropping_gateways():
    names = roll.resident_names()
    assert len(names) == len(set(names)) == 37
    assert set(roll.protected_names()) <= set(names)
    assert all('alert@' not in n and 'monitor' not in n for n in names)
    assert roll.UNIT in names


@pytest.mark.parametrize('unit', [
    'data-platform-realtime-qmt-source.service',
    'data-platform-realtime-raw-worker.service',
    *roll.protected_names(),
])
def test_mutating_service_action_rejects_every_protected_unit(unit, monkeypatch):
    monkeypatch.setattr(roll, 'run', lambda *a, **k: pytest.fail('must not execute'))
    with pytest.raises(ValueError):
        roll.service_action('stop', unit)


@pytest.mark.parametrize('failure', ['stop', 'backup', 'install', 'start', 'verify'])
def test_transaction_failure_rolls_back_once_and_stops(failure):
    calls = []
    def action(name):
        def invoke():
            calls.append(name)
            if failure == name:
                raise RuntimeError(name)
        return invoke
    with pytest.raises(RuntimeError, match=failure):
        roll.switch_transaction(*(action(n) for n in
                                  ('protect', 'stop', 'backup', 'install', 'start', 'verify', 'rollback')))
    assert calls[-1] == 'rollback'
    assert calls.count('rollback') == 1
    assert calls.index(failure) == len(calls)-2


def test_failed_protection_never_stops_or_rolls_back():
    def fail():
        raise RuntimeError('protection')
    def forbidden():
        pytest.fail('no mutations before successful protection')
    with pytest.raises(RuntimeError):
        roll.switch_transaction(fail, *([forbidden]*6))


def test_success_order_and_no_rollback():
    calls = []
    roll.switch_transaction(*(lambda n=n: calls.append(n) for n in
                              ('protect', 'stop', 'backup', 'install', 'start', 'verify', 'rollback')))
    assert calls == ['protect', 'stop', 'backup', 'protect', 'install', 'start', 'verify', 'protect']


def test_state_backup_is_bounded(tmp_path):
    (tmp_path/'small.json').write_text('{}')
    assert roll.state_files((tmp_path,)) == [tmp_path/'small.json']
    with (tmp_path/'too-large').open('wb') as handle:
        handle.truncate(16*1024*1024+1)
    with pytest.raises(RuntimeError, match='budget'):
        roll.state_files((tmp_path,))


def test_subscription_gate_does_not_accept_old_baseline():
    roll.subscription_gate('data_platform_realtime_active_subscription_count 32\n')
    for count in (0, 22, 46):
        with pytest.raises(RuntimeError):
            roll.subscription_gate(f'data_platform_realtime_active_subscription_count {count}\n')


def test_tool_does_not_contain_broad_deploy_actions():
    code = Path(roll.__file__).read_text()
    assert "run('systemctl', 'restart'" not in code
    assert "run('nginx'" not in code
    assert '.pip' not in code
    assert 'state-backup' in code
    assert 'never rewind data/cursor' in code

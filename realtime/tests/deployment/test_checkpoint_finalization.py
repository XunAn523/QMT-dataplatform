import pytest
from deploy.realtime.linux import finalize_checkpoint_recovery as final
from deploy.realtime.linux.roll_checkpoint_recovery import candidate_config


def test_final_config_only_restores_original_restart_policy():
    trial = candidate_config('a'*40)
    actual = final.final_config(trial, 'a'*40, '[Service]\nRestart=on-failure\n')
    assert actual == trial.replace('Restart=no\n', 'Restart=on-failure\n')


@pytest.mark.parametrize('policy', ['', 'Restart=always\n', 'Restart=on-failure\nRestart=no\n'])
def test_unknown_old_policy_rejected(policy):
    with pytest.raises(RuntimeError):
        final.final_config(candidate_config('a'*40), 'a'*40, policy)


def test_changed_trial_rejected():
    with pytest.raises(RuntimeError):
        final.final_config(candidate_config('b'*40), 'a'*40, 'Restart=on-failure\n')


@pytest.mark.parametrize('failure', ['reload', 'verify', None])
def test_policy_transaction_rolls_back_file_on_failure_without_service_actions(failure):
    file = ['trial']
    writes = []
    def write(value):
        writes.append(value)
        file[0] = value
    def reload():
        if failure == 'reload' and file[0] == 'final':
            raise RuntimeError('reload failed')
    def verify():
        if failure == 'verify':
            raise RuntimeError('verify failed')
    if failure:
        with pytest.raises(RuntimeError):
            final.policy_transaction(lambda: file[0], write, reload, verify, 'trial', 'final')
        assert writes == ['final', 'trial']
    else:
        final.policy_transaction(lambda: file[0], write, reload, verify, 'trial', 'final')
        assert writes == ['final']


def test_changed_file_never_written():
    def forbidden(*args):
        pytest.fail('no mutation allowed')
    with pytest.raises(RuntimeError):
        final.policy_transaction(lambda: 'changed', forbidden, forbidden, forbidden, 'trial', 'final')

"""HOT_ONLY startup never recycles healthy owners or revives retired workers."""
from copy import deepcopy
import pytest

from realtime.deployment.cold_retirement import ACTIVE_UNITS

SOURCE='data-platform-realtime-qmt-source.service'
DC='data-platform-realtime-qmt-datacenter.service'


class Backend:
    def __init__(self):
        self.values={u:dict(MainPID='123',ActiveState='active',release='a'*40,
            pythonpath='/opt/data-platform/releases/'+'a'*40,unit_sha256='b'*64,NRestarts='0') for u in ACTIVE_UNITS}
        for u in (SOURCE,DC):self.values[u].update(MainPID='0',ActiveState='inactive',release=None,pythonpath=None)
        self.calls=[];self.now=0;self.guard_failures=0;self.corrupt=False
    def snapshot(self):return deepcopy(self.values)
    def validate(self,states):
        if any(s['unit_sha256']!='b'*64 for s in states.values()):raise RuntimeError('configuration_changed')
    def guard(self):
        self.calls.append('guard')
        if self.guard_failures:
            self.guard_failures-=1;raise RuntimeError('dependency_unready')
    def owner(self,active):self.calls.append('owner_active' if active else 'owner_free')
    def quiescent(self):self.calls.append('quiescent')
    def start(self,unit):
        self.calls.append(('start',unit));self.values[unit].update(MainPID='456',ActiveState='active',release='a'*40)
    def wait(self,unit):self.calls.append(('wait',unit))
    def verify(self):
        self.calls.append('verify')
        if self.corrupt:
            next(self.values[u] for u in self.values if u not in (SOURCE,DC))['MainPID']='999'
        return dict(subscriptions=66,sdk_handles=46,market_acceptance='UNVERIFIED_POSTCLOSE')
    def register(self,before,after):self.calls.append('register')
    def record(self,event,**fields):self.calls.append(event)
    def monotonic(self):return self.now
    def sleep(self,seconds):self.now+=seconds


def test_startup_from_inactive_preserves_protected_units_and_subscriptions():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();result=recover(backend)
    assert [c for c in backend.calls if isinstance(c,tuple) and c[0]=='start']==[('start',DC),('start',SOURCE)]
    assert result['subscriptions']==66 and result['sdk_handles']==46
    assert backend.calls.index('owner_free')<backend.calls.index(('start',DC))
    assert backend.calls.index(('wait',DC))<backend.calls.index(('start',SOURCE))
    assert result['protected_unchanged']==15


def test_healthy_stack_is_verified_without_restarting_either_process():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend()
    for u in (DC,SOURCE):backend.values[u].update(MainPID='456',ActiveState='active',release='a'*40)
    recover(backend)
    assert not any(isinstance(c,tuple) and c[0]=='start' for c in backend.calls)
    assert 'owner_free' not in backend.calls and 'quiescent' not in backend.calls


def test_existing_datacenter_is_reused_without_recycling_sdk():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();backend.values[DC].update(MainPID='456',ActiveState='active',release='a'*40)
    recover(backend)
    assert ('start',DC) not in backend.calls and ('start',SOURCE) in backend.calls
    assert 'quiescent' not in backend.calls


def test_transient_guard_waits_before_touching_owners():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();backend.guard_failures=2
    recover(backend,guard_wait=30)
    assert backend.now==20
    assert backend.calls.count('guard')==4  # three pre-start + one post-start


def test_permanent_guard_failure_is_bounded_and_never_starts_sdk():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();backend.guard_failures=100
    with pytest.raises(RuntimeError,match='dependency_unready'):recover(backend,guard_wait=20)
    assert backend.now==20
    assert not any(isinstance(c,tuple) and c[0]=='start' for c in backend.calls)


def test_protected_identity_change_does_not_rebase_evidence():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();backend.corrupt=True
    with pytest.raises(RuntimeError,match='protected_identity_changed'):recover(backend)
    assert 'register' not in backend.calls


def test_configuration_drift_is_rejected_before_any_start():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();backend.values[SOURCE]['unit_sha256']='changed'
    with pytest.raises(RuntimeError,match='configuration_changed'):recover(backend)
    assert ('start',SOURCE) not in backend.calls


def test_source_active_without_datacenter_is_not_a_safe_recovery_plan():
    from realtime.maintenance.hot_only_recovery import recover
    backend=Backend();backend.values[SOURCE].update(MainPID='456',ActiveState='active',release='a'*40)
    with pytest.raises(RuntimeError,match='invalid_owner_topology'):recover(backend)


def test_manifest_uses_independent_l1_and_three_l2_feeds_not_global_release():
    from realtime.maintenance.hot_only_recovery import subscription_counts,render_wrapper
    manifest=dict(subscriptions=[dict(lane='l1tick',symbols=[str(n) for n in range(21)])]+
        [dict(lane=k,symbols=[str(n) for n in range(15)]) for k in ('l2quote','l2order','l2transaction')])
    assert subscription_counts(manifest)==(66,46)
    wrapper=render_wrapper('c'*40)
    assert '/opt/data-platform/releases/'+'c'*40 in wrapper
    assert 'hot_only_recovery --execute' in wrapper
    assert 'recover_qmt_source_stack.sh' in wrapper
    with pytest.raises(ValueError):render_wrapper('dev')


def test_source_environment_files_override_legacy_manifest_in_order():
    from realtime.maintenance.hot_only_recovery import effective_environment
    values=effective_environment(['DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH=/etc/data-platform/realtime/old.json\nX=first',
        'DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH="/etc/data-platform/realtime/current.json"\nX=last'])
    assert values['DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH']=='/etc/data-platform/realtime/current.json'
    assert values['X']=='last'


def test_datacenter_initial_environment_visibility_is_a_bounded_wait(monkeypatch):
    from contextlib import nullcontext
    from realtime.maintenance.hot_only_recovery import LinuxBackend
    import realtime.maintenance.hot_only_recovery as module
    import scripts.verify.acceptance_snapshot as snapshot
    backend=LinuxBackend.__new__(LinuxBackend)
    backend.profile={'components':{DC:'a'*40}};backend.started=[DC]
    backend.sdk_host='127.0.0.1';backend.sdk_port=58620
    states=iter([dict(MainPID='123',ActiveState='active',NRestarts='0',release=None,pythonpath=None),
        dict(MainPID='123',ActiveState='active',NRestarts='0',release='a'*40,pythonpath=None)])
    monkeypatch.setattr(snapshot,'process_state',lambda _:next(states))
    waits=[];monkeypatch.setattr(module.time,'sleep',lambda _:waits.append(1))
    monkeypatch.setattr(module.socket,'create_connection',lambda *a,**k:nullcontext())
    backend.wait(DC)
    assert waits==[1]


def test_known_wrong_owner_release_is_never_treated_as_startup_warmup(monkeypatch):
    from realtime.maintenance.hot_only_recovery import LinuxBackend
    import scripts.verify.acceptance_snapshot as snapshot
    backend=LinuxBackend.__new__(LinuxBackend);backend.profile={'components':{SOURCE:'a'*40}};backend.started=[]
    monkeypatch.setattr(snapshot,'process_state',lambda _:dict(MainPID='123',ActiveState='active',NRestarts='0',
        release='b'*40,pythonpath=None))
    with pytest.raises(RuntimeError,match='owner_release_mismatch'):backend.wait(SOURCE)


@pytest.mark.parametrize('values',[
    {},{'subscriptions':[]},{'subscriptions':[dict(lane='unknown',symbols=['x'])]},
    {'subscriptions':[dict(lane='l1tick',symbols=['x','x'])]},
])
def test_invalid_subscription_manifest_is_rejected(values):
    from realtime.maintenance.hot_only_recovery import subscription_counts
    with pytest.raises(ValueError):subscription_counts(values)

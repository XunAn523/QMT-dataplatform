"""A process recycle is maintenance, never a hidden data-loss recovery."""
from copy import deepcopy
from datetime import datetime
import pytest

from realtime.maintenance.daily_qmt_memory import (
    DATACENTER, SOURCE, DailyRecycleBlocked, recycle, validate_before,
)

NOW=datetime.fromisoformat('2026-11-06T15:42:00+08:00')


def fixture():
    states={name:dict(MainPID=str(i+1),NRestarts='0',ExecMainStartTimestampMonotonic=str(i+10),
                     ActiveState='active',release='a'*40,unit_sha256='b'*64)
            for i,name in enumerate([SOURCE,DATACENTER]+['protected-'+str(i) for i in range(38)])}
    value=dict(at=NOW.isoformat(),boot_id='boot',states=states,config_sha256='c'*64,
        qmt_env_sha256='e'*64,core_env_sha256='f'*64,source_manifest_sha256='1'*64,split_source_manifest_sha256='2'*64,
        calendar_sha256='d'*64,calendar=dict(valid_from='2026-01-01',valid_through='2026-12-31',
            closed_dates=[],approval_ref='approved'),subscriptions=dict(l1=['600900.SH'],l2=['600900.SH']),
        cleanup=dict(l1=True,l2=True,wal_facts=0,clickhouse_bars=0,l1_outbox=0,l2_outbox=0),
        memory=dict(current=3900,max=4096,oom=0,oom_kill=0),monitor_timer='active',
        pressure_policy='disabled-production',guard_ok=True)
    policy=dict(schema='daily-qmt-memory.v1',approval='user daily postclose memory recycle',
        qmt_env_sha256='e'*64,core_env_sha256='f'*64,source_manifest_sha256='1'*64,split_source_manifest_sha256='2'*64,
        bindings={k:dict(release=v['release'],unit_sha256=v['unit_sha256'],NRestarts=v['NRestarts']) for k,v in states.items()},
        calendar_sha256=value['calendar_sha256'],config_sha256=value['config_sha256'],subscriptions=value['subscriptions'])
    return policy,value


class Journal:
    def __init__(self):self.claimed=False;self.rows=[];self.saved=None
    def claim(self,day):
        if self.claimed:raise DailyRecycleBlocked('already_attempted_today')
        self.claimed=True
    def record(self,stage,**data):self.rows.append((stage,deepcopy(data)))
    def success(self,snapshot):self.saved=deepcopy(snapshot)


class Backend:
    def __init__(self,value):
        self.value=deepcopy(value);self.calls=[];self.stopped=[];self.quiet=True
        self.now=NOW;self.stable_fail=False;self.guard_fail=False;self.no_memory_drop=False
    def snapshot(self):return deepcopy(self.value)
    def cleanup_ready(self):return True
    def guard(self):
        if self.guard_fail:raise DailyRecycleBlocked('guard_failed')
    def command(self,op,unit):
        assert unit in (SOURCE,DATACENTER) and op in ('stop','start')
        self.calls.append((op,unit));s=self.value['states'][unit]
        if op=='stop':self.stopped.append(unit);s.update(ActiveState='inactive',MainPID='0')
        else:
            s.update(ActiveState='active',MainPID='999' if unit==DATACENTER else '1000',ExecMainStartTimestampMonotonic='10000')
            if unit==DATACENTER and not self.no_memory_drop:self.value['memory']['current']=1000
    def ports_quiet(self):return self.quiet
    def datacenter_ready(self):return True
    def subscriptions_ready(self):return True
    def sleep(self,seconds):
        from datetime import timedelta
        self.now+=timedelta(seconds=seconds)
    def clock(self):return self.now


def test_daily_recycle_stops_only_two_owners_preserves_versions_and_evidence():
    policy,value=fixture();b=Backend(value);j=Journal()
    result=recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert b.calls==[('stop',SOURCE),('stop',DATACENTER),('start',DATACENTER),('start',SOURCE)]
    assert result['released_bytes']==2900 and result['source_gap_planned'] is True
    assert len(result['protected_unchanged'])==38
    assert j.saved and [x[0] for x in j.rows][-1]=='PASS'
    assert j.rows[0][1]['snapshot']['memory']['current']==3900
    with pytest.raises(DailyRecycleBlocked,match='already_attempted'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)


@pytest.mark.parametrize('clock',['2026-11-06T11:45:00+08:00','2026-11-06T15:39:59+08:00','2026-11-06T16:00:00+08:00'])
def test_no_recycle_during_market_or_outside_narrow_window(clock):
    policy,value=fixture();b=Backend(value);j=Journal()
    with pytest.raises(DailyRecycleBlocked,match='window'):recycle(b,policy,j,clock=lambda:datetime.fromisoformat(clock),sleep=b.sleep)
    assert not b.calls


@pytest.mark.parametrize('change,reason',[
    (lambda v:v['calendar']['closed_dates'].append('2026-11-06'),'trading_calendar'),
    (lambda v:v['cleanup'].update(l1=False),'cleanup_not_complete'),
    (lambda v:v['cleanup'].update(wal_facts=1),'cleanup_not_complete'),
    (lambda v:v['cleanup'].update(clickhouse_bars=1),'cleanup_not_complete'),
    (lambda v:v.update(config_sha256='e'*64),'configuration_changed'),
    (lambda v:v.update(qmt_env_sha256='2'*64),'configuration_changed'),
    (lambda v:v['states'][SOURCE].update(release='e'*40),'binding_changed'),
    (lambda v:v['states']['protected-0'].update(NRestarts='1'),'binding_changed'),
    (lambda v:v.update(guard_ok=False),'guard_failed'),
    (lambda v:v.update(monitor_timer='inactive'),'monitor_policy'),
])
def test_invalid_precondition_does_not_touch_any_process(change,reason):
    policy,value=fixture();change(value);b=Backend(value);j=Journal()
    with pytest.raises(DailyRecycleBlocked,match=reason):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert not b.calls


def test_old_sdk_ports_must_be_quiet_before_new_datacenter():
    policy,value=fixture();b=Backend(value);b.quiet=False;j=Journal()
    with pytest.raises(DailyRecycleBlocked,match='old_sdk_ports_not_quiet'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert b.calls==[('stop',SOURCE),('stop',DATACENTER)]
    assert j.rows[-1][0]=='FAIL' and j.saved is None


def test_memory_not_released_does_not_claim_fixed_or_automatically_retry():
    policy,value=fixture();b=Backend(value);b.no_memory_drop=True;j=Journal()
    with pytest.raises(DailyRecycleBlocked,match='memory_not_released'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert len(b.calls)==4 and j.saved is None
    assert j.rows[-1][0]=='FAIL'


def test_protected_process_drift_stops_later_starts():
    policy,value=fixture();b=Backend(value);j=Journal();original=b.command
    def drift(op,unit):
        original(op,unit)
        if op=='stop' and unit==SOURCE:b.value['states']['protected-0']['MainPID']='888'
    b.command=drift
    with pytest.raises(DailyRecycleBlocked,match='protected_changed'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert b.calls==[('stop',SOURCE)]


def test_calendar_expiry_and_stale_capture_are_rejected():
    policy,value=fixture();value['calendar']['valid_through']='2026-11-05'
    with pytest.raises(DailyRecycleBlocked,match='trading_calendar'):validate_before(value,policy,NOW)
    policy,value=fixture();value['at']='2026-11-05T15:42:00+08:00'
    with pytest.raises(DailyRecycleBlocked,match='snapshot_stale'):validate_before(value,policy,NOW)


def test_cleanup_wait_is_bounded_and_never_starts_a_process():
    policy,value=fixture();b=Backend(value);j=Journal();b.cleanup_ready=lambda:False
    with pytest.raises(DailyRecycleBlocked,match='cleanup_not_complete'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert not b.calls and not j.claimed and (b.now-NOW).total_seconds()==90


def test_exactly_85_percent_memory_after_restart_is_still_not_a_pass():
    policy,value=fixture();value['memory']=dict(current=3900,max=4000,oom=0,oom_kill=0)
    b=Backend(value);j=Journal();original=b.command
    def command(op,unit):
        original(op,unit)
        if op=='start' and unit==DATACENTER:b.value['memory']['current']=3400
    b.command=command
    with pytest.raises(DailyRecycleBlocked,match='memory_not_released'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert j.saved is None


def test_unexpected_restart_or_version_change_never_becomes_the_new_daily_baseline():
    policy,value=fixture();b=Backend(value);j=Journal();original=b.command
    def command(op,unit):
        original(op,unit)
        if op=='start' and unit==SOURCE:b.value['states'][SOURCE]['NRestarts']='1'
    b.command=command
    with pytest.raises(DailyRecycleBlocked,match='owner_configuration_changed'):recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert j.saved is None


def test_one_off_midday_recycles_only_memory_and_preserves_existing_day_data():
    policy,value=fixture();policy.update(mode='midday-preserve',trade_date='2026-11-06')
    now=datetime.fromisoformat('2026-11-06T12:30:00+08:00');value['at']=now.isoformat()
    value['cleanup'].update(l1=False,l2=False,wal_facts=17,clickhouse_bars=600,l1_persistence_safe=True,l2_persistence_safe=True,
        l1_evidence_failed=False,l2_evidence_failed=True)
    b=Backend(value);b.now=now;j=Journal()
    b.cleanup_ready=lambda:pytest.fail('midday must not wait for or request day cleanup')
    result=recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert result['mode']=='midday-preserve' and result['database_deleted_by_maintenance'] is False
    assert result['after']['cleanup']['wal_facts']==17 and result['after']['cleanup']['clickhouse_bars']==600
    assert result['known_evidence_failures']['l2'] is True and result['market_correctness']=='UNVERIFIED'


def test_midday_permission_expires_and_cannot_run_on_another_day():
    policy,value=fixture();policy.update(mode='midday-preserve',trade_date='2026-11-05')
    now=datetime.fromisoformat('2026-11-06T12:30:00+08:00');value['at']=now.isoformat()
    with pytest.raises(DailyRecycleBlocked,match='one_off_trade_date'):validate_before(value,policy,now)
    with pytest.raises(DailyRecycleBlocked,match='midday_window'):
        validate_before(value,policy,datetime.fromisoformat('2026-11-06T12:45:00+08:00'))


def test_midday_unconfirmed_writes_cannot_be_deleted_or_ignored():
    policy,value=fixture();policy.update(mode='midday-preserve',trade_date='2026-11-06')
    now=datetime.fromisoformat('2026-11-06T12:30:00+08:00');value['at']=now.isoformat()
    value['cleanup'].update(l1=False,l2=False,l1_persistence_safe=True,l2_persistence_safe=True,l1_outbox=1)
    b=Backend(value);b.now=now;j=Journal()
    with pytest.raises(DailyRecycleBlocked,match='midday_state_not_quiescent'):
        recycle(b,policy,j,clock=b.clock,sleep=b.sleep)
    assert not b.calls

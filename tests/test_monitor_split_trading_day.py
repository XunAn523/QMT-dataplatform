"""Offline observer contracts; no production SSH/WS/SDK is used."""
from copy import deepcopy
import json
from types import SimpleNamespace
import pytest

from scripts.verify import monitor_split_trading_day as observer


def profile():
    l2=[f'{600001+i:06d}.SH' for i in range(15)]
    return dict(schema='split-market-acceptance.v1',timezone='Asia/Shanghai',trade_date='2026-11-03',
        production_commit='a'*40,runtime_config_sha256='b'*64,calendar_sha256='c'*64,
        approval_reference='synthetic-only',subscriptions=dict(l1=l2+['301551.SZ'],l2=l2),probe_symbol=l2[0],
        components={f'unit-{i}.service':'a'*40 for i in range(40)},
        limits=dict(max_connections=4,max_bytes=4*observer.GIB,min_free_bytes=5*observer.GIB,
                    shard_bytes=64*1024**2,shard_seconds=300,reconnects=3),base_url='ws://127.0.0.1:1')


def sample():
    p=profile();now=observer.stamp(p['trade_date'],'09:14:30')
    units={name:dict(MainPID=str(i+1),NRestarts='0',ExecMainStartTimestampMonotonic='1',
                    unit_sha256='x',ActiveState='active',release='a'*40) for i,name in enumerate(p['components'])}
    retained=dict(list(units.items())[:37]);split=dict(list(units.items())[37:])
    value=dict(server_time='2026-11-03T09:14:30+08:00',calendar=dict(approval_ref='test',
        valid_from='2026-01-01',valid_through='2026-12-31',closed_dates=[]),calendar_file_sha256='c'*64,
        held_deploy_locks=[],monitor_timer='active',pressure_policy='disabled-production',
        states=retained,split_states=split,split_config_sha256='b'*64,subscriptions=p['subscriptions'],boot_id='boot',
        split_status={lane:dict(sampled_at_utc_ns=int(now*10**9),ready=False) for lane in ('l1','l2','gateway')},
        formal=dict(observed_at_utc='2026-11-03T01:14:00Z',acceptance_ready=False,
            component_release_profile=dict(components={unit:'a'*40 for unit in retained}),
            checks={key:True for key in ('slice_memory_bounded','qmt_datacenter_memory_bounded','wal_disk_free',
                'no_callback_overflow','no_live_publish_drop','source_subscribed')}),
        memory={unit:dict(events='oom 1\noom_kill 0\n') for unit in units})
    return p,value,now


def test_profile_is_phase_one_and_cannot_expand_connection_or_stock_budget():
    p=profile();assert observer.validate_profile(p)==p
    p['limits']['max_connections']=5
    with pytest.raises(ValueError):observer.validate_profile(p)
    p=profile();p['subscriptions']['l2']+=['600099.SH']
    with pytest.raises(ValueError):observer.validate_profile(p)


def test_four_gateway_profile_keeps_all_retained_and_public_generations():
    from realtime.gateway_layout import UNITS
    p,value,now=sample();p['gateway_layout']='four-public-gateways.v1'
    extra={u:dict(MainPID=str(i+100),NRestarts='0',ExecMainStartTimestampMonotonic='2',
        unit_sha256='y',ActiveState='active',release='a'*40) for i,u in enumerate(UNITS.values())}
    p['components'].update({u:'a'*40 for u in extra});value['public_gateway_states']=extra
    assert observer.validate_profile(p)==p
    observer.safety_gate(value,p,now=now)
    previous=deepcopy(value);value['public_gateway_states'][UNITS['l2_raw']]['MainPID']='999'
    with pytest.raises(observer.BudgetStop,match='component_generation_or_config_changed'):
        observer.safety_gate(value,p,previous,now=now)

def test_afternoon_dry_run_has_no_fabricated_morning_coverage(tmp_path,capsys):
    p=profile();p['plan']='afternoon'
    path=tmp_path/'profile.json';path.write_text(json.dumps(p))
    assert observer.main(['--profile',str(path),'--output',str(tmp_path/'capture'),
        '--helper',str(tmp_path/'none'),'--lock',str(tmp_path/'lock')])==0
    result=json.loads(capsys.readouterr().out)
    assert result['start']==observer.stamp(p['trade_date'],'13:00:00')
    assert result['prestart']==observer.stamp(p['trade_date'],'12:59:30')
    assert result['end']==observer.stamp(p['trade_date'],'15:41:00')
    p['plan']='unbounded'
    with pytest.raises(ValueError):observer.validate_profile(p)


def test_prestart_does_not_require_business_ready_or_hide_formal_failures():
    p,value,now=sample()
    observer.safety_gate(value,p,now=now)
    assert value['formal']['acceptance_ready'] is False
    assert value['split_status']['l2']['ready'] is False


def test_status_freshness_uses_server_capture_completion_instead_of_client_clock():
    p,value,now=sample()
    value['snapshot_completed_at']='2026-11-03T09:14:32+08:00'
    for status in value['split_status'].values():status['sampled_at_utc_ns']=int((now+1)*10**9)
    observer.safety_gate(value,p,now=now)


@pytest.mark.parametrize('change', ['pid','restart','config','scope','formal_stale','oom','evidence','deploy_lock','calendar'])
def test_safety_rejects_material_changes(change):
    p,value,now=sample();baseline=deepcopy(value)
    unit=next(iter(value['states']))
    if change=='pid':value['states'][unit]['MainPID']='999'
    elif change=='restart':value['states'][unit]['NRestarts']='1'
    elif change=='config':value['split_config_sha256']='0'*64
    elif change=='scope':value['subscriptions']=dict(l1=['301551.SZ'],l2=[])
    elif change=='formal_stale':value['formal']['observed_at_utc']='2026-11-03T01:00:00Z'
    elif change=='oom':value['memory'][unit]['events']='oom 2\noom_kill 1\n'
    elif change=='evidence':value['split_status']['l1']['evidence_failed']=True
    elif change=='deploy_lock':value['held_deploy_locks']=[{'pid':1}]
    elif change=='calendar':value['calendar']['closed_dates']=['2026-11-03']
    with pytest.raises(observer.BudgetStop):observer.safety_gate(value,p,baseline,now=now)


def test_actual_release_requires_one_unambiguous_immutable_path():
    assert observer.actual_release(dict(pythonpath='/opt/data-platform/releases/'+'a'*40))=='a'*40
    assert observer.actual_release(dict(pythonpath='/opt/data-platform/releases/'+'a'*40+':/opt/data-platform/releases/'+'b'*40)) is None
    assert observer.actual_release(dict(release='b'*40,pythonpath='/opt/data-platform/releases/'+'a'*40)) is None


def test_ack_heartbeat_and_old_cache_are_not_real_market_business():
    symbol=profile()['probe_symbol']
    ack=dict(event_type='control.subscribed',contract_revision='split-realtime.v1')
    assert observer.category('/ws/quote',ack,'2026-11-03',[symbol],first=True)==('control',None)
    raw=dict(event_type='raw.latest',payload=dict(symbol=symbol,selected_source='L1',stale=None,
        source_time_ns=int(observer.stamp('2026-11-02','15:00:00')*10**9)))
    assert observer.category('/ws/quote',raw,'2026-11-03',[symbol])[0]=='historical_business'
    raw['payload']['source_time_ns']=int(observer.stamp('2026-11-03','09:31:00')*10**9)
    assert observer.category('/ws/quote',raw,'2026-11-03',[symbol])==('business',symbol)

def test_afternoon_does_not_count_same_day_morning_cache_as_afternoon_coverage():
    symbol=profile()['probe_symbol'];day='2026-11-03';start=int(observer.stamp(day,'13:00:00')*10**9)
    raw=dict(event_type='raw.latest',payload=dict(symbol=symbol,selected_source='L1',stale=None,
        source_time_ns=int(observer.stamp(day,'11:30:00')*10**9)))
    assert observer.category('/ws/quote',raw,day,[symbol],window_start_ns=start)==('prior_window_business',symbol)
    raw['payload']['source_time_ns']=start
    assert observer.category('/ws/quote',raw,day,[symbol],window_start_ns=start)==('business',symbol)


def test_queue_quota_control_stops_only_the_observer_and_is_not_an_ack():
    with pytest.raises(observer.BudgetStop):
        observer.category('/ws/bars',dict(event_type='control.resync_required',payload=dict(reason='consumer_queue_full')),
                          '2026-11-03',[],first=True)


def test_book_depth_and_bar_final_contract_are_checked():
    symbol=profile()['probe_symbol'];when=int(observer.stamp('2026-11-03','09:31:00')*10**9)
    value=dict(event_type='l2.book',payload=dict(symbol=symbol,source_time_ns=when,quality='PARTIAL',bids=[],asks=[]))
    assert observer.category('/ws/l2-book',value,'2026-11-03',[symbol])[0]=='business'
    value['payload']['bids']=[{}]*11
    with pytest.raises(ValueError):observer.category('/ws/l2-book',value,'2026-11-03',[symbol])
    bar=dict(event_type='bar.final',payload=dict(symbol=symbol,bar_label_ns=when,period='1m',final=False))
    with pytest.raises(ValueError):observer.category('/ws/bars',bar,'2026-11-03',[symbol])


def test_dry_run_does_not_open_network_or_create_output(tmp_path,monkeypatch,capsys):
    p=tmp_path/'profile.json';p.write_text(json.dumps(profile()))
    monkeypatch.setattr(observer,'snapshot',lambda *args: (_ for _ in ()).throw(AssertionError('network')))
    output=tmp_path/'capture'
    assert observer.main(['--profile',str(p),'--output',str(output),'--helper',str(tmp_path/'none'),
                          '--lock',str(tmp_path/'lock')])==0
    assert json.loads(capsys.readouterr().out)['mode']=='DRY_RUN_NO_NETWORK'
    assert not output.exists() and not (tmp_path/'lock').exists()


def test_url_receiver_preserves_frames_and_never_sends_a_subscription(tmp_path,monkeypatch):
    from scripts.verify.monitor_acceptance_window import Sink
    p=profile();now=observer.stamp(p['trade_date'],'09:31:00');symbol=p['probe_symbol']
    monkeypatch.setattr(observer.time,'time',lambda:now)
    wires=[json.dumps(dict(event_type='control.subscribed',contract_revision='split-realtime.v1')),
        json.dumps(dict(event_type='raw.latest',payload=dict(symbol=symbol,selected_source='L1',stale=None,source_time_ns=int(now*10**9))))]
    class WS:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def send(self,*args):raise AssertionError('URL subscription must not send application data')
        def recv(self,**kwargs):
            if wires:return wires.pop(0)
            instance.stop.set();raise TimeoutError
    sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.SplitObserver(sink,now+10,tmp_path/'STOP',p,connector=lambda *a,**kw:WS())
    instance.connection('/ws/quote',None)
    sink.close()
    assert sink.frames==2
    assert '/ws/quote#'+symbol in instance.business_first


def test_failed_snapshot_retains_remote_exit_and_redacted_stderr(monkeypatch):
    p=profile()
    result=SimpleNamespace(returncode=1,stdout=json.dumps(dict(exit_code=7,stdout='',
        stderr='HTTP Error 503; password=fake-value')).encode(),stderr=b'')
    monkeypatch.setattr(observer.subprocess,'run',lambda *args,**kwargs:result)
    with pytest.raises(observer.SnapshotFailure) as caught:observer.snapshot('not-called',p)
    assert caught.value.diagnostics['remote_exit_code']==7
    assert '503' in caught.value.diagnostics['stderr']
    assert 'fake-value' not in caught.value.diagnostics['stderr']


def test_continuous_diagnostics_does_not_gate_capture_on_business_evidence_or_latency():
    p,value,now=sample()
    value['split_status']['l2']['evidence_failed']=True
    value['formal']['checks']['split_every_event_lt_1ms']=False
    findings,stops=observer.diagnostic_assessment(value,p,now=now)
    assert 'l2:evidence_failed' in findings
    assert 'formal:split_every_event_lt_1ms' in findings
    assert stops==[]


def test_soft_failure_cannot_hide_a_real_pressure_condition():
    p,value,now=sample()
    value['formal']['observed_at_utc']='2026-11-03T01:00:00Z'
    value['formal']['checks']['slice_memory_bounded']=False
    findings,stops=observer.diagnostic_assessment(value,p,now=now)
    assert 'formal_monitor_stale' in findings
    assert 'pressure:slice_memory_bounded' in stops


def test_continuous_diagnostics_protects_original_generation_and_oom():
    p,value,now=sample();baseline=deepcopy(value)
    unit='data-platform-original-quote-0.service'
    value['states'][unit]=deepcopy(next(iter(value['states'].values())))
    baseline['states'][unit]=deepcopy(value['states'][unit])
    value['states'][unit]['MainPID']='999'
    memory=next(iter(value['memory']))
    value['memory'][memory]['events']='oom 2\noom_kill 1\n'
    findings,stops=observer.diagnostic_assessment(value,p,baseline,now=now)
    assert 'protected_change:'+unit in stops
    assert 'new_oom:'+memory in stops


@pytest.mark.parametrize('failure',['business','pressure','snapshot'])
def test_diagnostics_loop_stays_alive_after_findings_or_socket_stop(tmp_path,monkeypatch,failure):
    from scripts.verify.monitor_acceptance_window import Sink
    p,value,now=sample();clock=[now];calls=[];states=[];started=[]
    monkeypatch.setattr(observer.time,'time',lambda:clock[0])
    monkeypatch.setattr(observer.time,'monotonic',lambda:clock[0])
    class Thread:
        def __init__(self,**kw):self.kw=kw
        def start(self):started.append(self.kw)
    monkeypatch.setattr(observer.threading,'Thread',Thread)
    sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB),clock=lambda:clock[0])
    instance=observer.SplitObserver(sink,now+7,tmp_path/'STOP',p)
    def snapshot(*args,**kw):
        calls.append(clock[0])
        if failure=='snapshot':raise observer.SnapshotFailure('readonly_snapshot_failed')
        result=deepcopy(value)
        if failure=='business':result['split_status']['l2']['evidence_failed']=True
        if failure=='pressure':result['formal']['checks']['slice_memory_bounded']=False
        return result
    def pause(seconds):clock[0]+=seconds
    metadata={};threads=[]
    observer.continuous_diagnostics(instance,p,'none',sink,threads,states.append,metadata,
                                    snapshotter=snapshot,pause=pause,interval=2)
    sink.close()
    assert len(calls)>=3  # does not exit or busy-spin on the receiver stop Event
    assert (tmp_path/'diagnostic-status.json').exists()
    assert metadata['diagnostics']['acceptance_status']=='UNVERIFIED'
    assert len(started)==(4 if failure=='business' else 0)
    assert states[-1]==('DIRECT_CAPTURING_WITH_DIAGNOSTICS' if failure=='business' else 'DIAGNOSTICS_ONLY_CAPTURE_STOPPED')


@pytest.mark.parametrize('failure',['snapshot','formal_pressure_and_version'])
def test_capture_first_connects_before_diagnostics_and_never_gates_on_them(tmp_path,monkeypatch,failure):
    from scripts.verify.monitor_acceptance_window import Sink
    p,value,now=sample();clock=[now];started=[];states=[];calls=[]
    monkeypatch.setattr(observer.time,'time',lambda:clock[0])
    monkeypatch.setattr(observer.time,'monotonic',lambda:clock[0])
    class Thread:
        def __init__(self,**kw):self.kw=kw
        def start(self):started.append(self.kw)
    monkeypatch.setattr(observer.threading,'Thread',Thread)
    sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB),clock=lambda:clock[0])
    instance=observer.CaptureFirstObserver(sink,now+6,tmp_path/'STOP',p)
    def snapshot(*args,**kwargs):
        assert len(started)==4  # no SSH or formal-health preflight before receiving
        calls.append(clock[0])
        if failure=='snapshot':raise observer.SnapshotFailure('readonly_snapshot_failed')
        value['formal']['checks']['slice_memory_bounded']=False
        value['split_status']['l2']['evidence_failed']=True
        value['split_config_sha256']='bad-version'
        return value
    metadata={}
    observer.capture_first_diagnostics(instance,p,'none',sink,[],states.append,metadata,
        snapshotter=snapshot,pause=lambda seconds:clock.__setitem__(0,clock[0]+seconds),interval=2)
    sink.close()
    assert len(calls)>=2 and not instance.stop.is_set()
    assert metadata['diagnostics']['gates_applied'] is False
    assert metadata['diagnostics']['acceptance_status']=='UNVERIFIED'
    assert states[-1]=='CAPTURING_DATA_FIRST'
    if failure=='snapshot':assert sink.counts['diagnostic_snapshot_failure']>=2


def test_capture_first_keeps_error_and_control_originals_then_receives_next_business(tmp_path,monkeypatch):
    from scripts.verify.monitor_acceptance_window import Sink
    p=profile();now=observer.stamp(p['trade_date'],'09:31:00');symbol=p['probe_symbol']
    monkeypatch.setattr(observer.time,'time',lambda:now)
    wires=[json.dumps(dict(event_type='control.subscribed',contract_revision='split-realtime.v1')),
        '{bad-json',json.dumps(dict(event_type='control.resync_required',payload=dict(reason='consumer_queue_full'))),
        json.dumps(dict(event_type='raw.latest',payload=dict(symbol=symbol,selected_source='L1',stale=None,source_time_ns=int(now*10**9))))]
    class WS:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def send(self,*args):raise AssertionError('URL subscription is receive-only')
        def recv(self,**kw):
            if wires:return wires.pop(0)
            assert not instance.stop.is_set() and instance.errors['/ws/quote']==2
            instance.stop.set();raise TimeoutError
    sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.CaptureFirstObserver(sink,now+10,tmp_path/'STOP',p,connector=lambda *a,**kw:WS())
    instance.connection('/ws/quote',None);sink.close()
    assert sink.frames==4 and '/ws/quote#'+symbol in instance.business_first


def test_capture_first_reconnect_exhaustion_is_per_route_and_storage_stop_is_global(tmp_path):
    from scripts.verify.monitor_acceptance_window import Sink
    p=profile();sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.CaptureFirstObserver(sink,observer.time.time()+100,tmp_path/'STOP',p)
    waits=[];instance.wait=waits.append
    instance.connection=lambda *_:(_ for _ in ()).throw(ConnectionRefusedError('test endpoint'))
    instance.worker('/ws/l2-book',None)
    assert waits==[10,20,30] and not instance.stop.is_set()
    assert instance.errors['/ws/l2-book']==4
    assert instance.route_states['/ws/l2-book']=='RECONNECT_BUDGET_EXHAUSTED'
    instance.connection=lambda *_:(_ for _ in ()).throw(observer.BudgetStop('local_disk_reserve'))
    instance.worker('/ws/quote',None)
    assert instance.stop.is_set() and instance.reason=='local_disk_reserve'
    sink.close()


def test_capture_first_original_probe_failure_does_not_stop_other_feeds(tmp_path):
    from scripts.verify.monitor_acceptance_window import Sink
    p=profile();now=observer.stamp(p['trade_date'],'09:31:00')
    sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.CaptureFirstObserver(sink,observer.time.time()+100,tmp_path/'STOP',p)
    visited=[]
    def connection(route,expected,seconds):
        assert not instance.stop.is_set();visited.append(route)
        if len(visited)==1:raise TimeoutError('synthetic ACK timeout')
    instance.connection=connection;instance.wait=lambda _:instance.stop.set()
    from unittest.mock import patch
    with patch.object(observer.time,'time',return_value=now):instance.originals()
    assert visited==list(observer.ORIGINALS)
    assert instance.errors[visited[0]]==1
    sink.close()


def test_capture_first_dry_run_starts_at_091430_without_preflight(tmp_path,capsys):
    path=tmp_path/'profile.json';path.write_text(json.dumps(profile()))
    assert observer.main(['--capture-first','--profile',str(path),'--output',str(tmp_path/'run'),
        '--helper',str(tmp_path/'none'),'--lock',str(tmp_path/'lock')])==0
    value=json.loads(capsys.readouterr().out)
    assert value['capture_start']==observer.stamp(profile()['trade_date'],'09:14:30')
    assert value['preflight_required'] is False
    assert not (tmp_path/'run').exists()

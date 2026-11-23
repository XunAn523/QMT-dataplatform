"""G00 regression: all sockets and server snapshots are local mocks."""
from datetime import datetime, timezone, timedelta
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from scripts.verify import monitor_acceptance_window as m
from scripts.verify import verify_g00_postclose as p


@pytest.fixture
def sink(tmp_path):
    result=m.Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*m.GIB))
    yield result
    if not result.closed:
        result.close()


def profile():
    return dict(schema='acceptance_g00.v1',trade_date='2026-10-14',plan='postclose-g00',
                approval_reference='offline-test-only',timezone='Asia/Shanghai',symbol='601318.SH',
                start='2026-10-14T15:05:00+08:00',end='2026-10-14T15:10:00+08:00',
                limits=dict(max_connections=1,max_bytes=64*1024**2,min_free_bytes=5*m.GIB,max_wall_seconds=120))


def save_profile(tmp_path,value):
    path=tmp_path/'profile.json'
    path.write_text(json.dumps(value),encoding='utf-8')
    return path


def test_profile_requires_approval_and_window(tmp_path):
    now=datetime.fromisoformat('2026-10-14T15:05:00+08:00').timestamp()
    path=save_profile(tmp_path,profile())
    assert m.validate_profile(path,'2026-10-14','postclose-g00',now=now)['plan']=='postclose-g00'
    for instant in (now-1,now+300):
        with pytest.raises(m.BudgetStop,match='outside_approved_window'):
            m.validate_profile(path,'2026-10-14','postclose-g00',now=instant)
    with pytest.raises(m.BudgetStop,match='approval_profile_required'):
        m.validate_profile(None,'2026-10-14','postclose-g00',now=now)


@pytest.mark.parametrize('key,value',[('max_connections',2),('max_connections',True),('max_bytes',5*m.GIB),
                                     ('min_free_bytes',1),('max_wall_seconds',121)])
def test_profile_rejects_unsafe_limits(tmp_path,key,value):
    doc=profile(); doc['limits'][key]=value
    with pytest.raises(m.BudgetStop):
        m.validate_profile(save_profile(tmp_path,doc),'2026-10-14','postclose-g00',
                           now=datetime.fromisoformat(doc['start']).timestamp())


@pytest.mark.parametrize('change',[{'approval_reference':''},{'symbol':'688008.SH'},
                                  {'timezone':'UTC'},{'trade_date':'2026-10-15'},
                                  {'start':'2026-10-14T14:00:00+08:00'},
                                  {'start':'2026-10-14T15:05:00'}])
def test_profile_rejects_wrong_scope(tmp_path,change):
    doc=profile(); doc.update(change)
    with pytest.raises(m.BudgetStop):
        m.validate_profile(save_profile(tmp_path,doc),'2026-10-14','postclose-g00',
                           now=datetime.fromisoformat('2026-10-14T15:06:00+08:00').timestamp())


def test_morning_requires_whole_window_capacity_forecast(tmp_path):
    doc=profile(); doc.update(plan='morning',start='2026-10-14T09:15:00+08:00',end='2026-10-14T11:30:00+08:00')
    doc['limits'].update(max_connections=4,max_bytes=4*m.GIB,max_wall_seconds=8100)
    now=datetime.fromisoformat(doc['start']).timestamp()
    with pytest.raises(m.BudgetStop,match='capacity_forecast_required'):
        m.validate_profile(save_profile(tmp_path,doc),'2026-10-14','morning',now=now)
    doc.update(forecast_persisted_bytes_per_second=1_000_000,forecast_evidence='fixture')
    with pytest.raises(m.BudgetStop,match='capacity_forecast_exceeds_budget'):
        m.validate_profile(save_profile(tmp_path,doc),'2026-10-14','morning',now=now)
    doc['forecast_persisted_bytes_per_second']=1000
    m.validate_profile(save_profile(tmp_path,doc),'2026-10-14','morning',now=now)


def test_connection_slots_cannot_exceed_cap(sink,tmp_path):
    obs=m.Observer(sink,time.time()+10,tmp_path/'STOP',max_connections=1)
    assert obs.connection_slots.acquire(False)
    with pytest.raises(m.BudgetStop,match='connection_budget'):
        obs.connection('/ws/raw','control.subscribed')
    obs.connection_slots.release()
    assert obs.stop.is_set()


def test_local_lock_rejects_second_owner(tmp_path):
    with p.task_lock(tmp_path/'lock'):
        with pytest.raises(OSError):
            with p.task_lock(tmp_path/'lock'): pass
    assert (tmp_path/'lock').exists()
    with p.task_lock(tmp_path/'lock'): pass


def test_buffered_sink_flushes_and_seals_without_per_frame_flush(sink,tmp_path):
    for _ in range(30): sink.frame('/ws/raw',b'abc',2**63+1,2**63+2)
    assert sink.metrics['flushes']==0
    sink.flush()
    row=json.loads(next(gzip.open(tmp_path/'capture-0001.jsonl.gz','rb')))
    assert row['recv_wall_ns']==2**63+1
    sink.close()
    record=json.loads((tmp_path/'manifest.jsonl').read_text())
    capture=tmp_path/'capture-0001.jsonl.gz'
    assert record['compression']=='gzip'
    assert record['sha256']==hashlib.sha256(capture.read_bytes()).hexdigest()
    with pytest.raises(m.BudgetStop,match='sink_closed'):
        sink.frame('/ws/raw',b'late',1,2)
    assert sink.lost==1


def test_sink_multithread_indices_and_accounting(sink,tmp_path):
    def write():
        for _ in range(50): sink.frame('/ws/raw','x',1,2)
    threads=[threading.Thread(target=write) for _ in range(4)]
    for t in threads: t.start()
    for t in threads: t.join()
    sink.close()
    rows=[json.loads(x) for x in gzip.open(tmp_path/'capture-0001.jsonl.gz','rb')]
    assert [r['index'] for r in rows]==list(range(1,201))
    assert sink.frames==200 and sink.lost==0


def test_write_failure_counts_unpersisted_frame(sink):
    sink.write('begin')
    for _ in range(3): sink.frame('/ws/raw',b'x',1,2)
    with patch.object(sink.handle,'write',side_effect=OSError('mock disk')):
        with pytest.raises(OSError): sink.flush()
    assert sink.lost==3 and sink.frames==3


def test_fsync_failure_counts_entire_unsealed_shard(sink):
    for _ in range(3): sink.frame('/ws/raw',b'x',1,2)
    sink.flush()
    assert sink.pending_frames==0 and sink.lost==0
    with patch.object(m.os,'fsync',side_effect=OSError('mock fsync')):
        with pytest.raises(OSError): sink.close()
    assert sink.lost==3


@pytest.mark.parametrize('failure',['loss','gap','decode','close'])
def test_final_never_passes_failed_evidence(sink,tmp_path,failure):
    obs=m.Observer(sink,time.time()+2,tmp_path/'STOP')
    if failure=='loss': sink.lost=1
    if failure=='gap': sink.counts['coverage_gap']=1
    if failure=='decode': obs.errors['/ws/raw']=1
    if failure=='close':
        with patch.object(sink,'close',side_effect=OSError('mock fsync')):
            result=m.finish_run(obs,[],{},tmp_path)
    else: result=m.finish_run(obs,[],{},tmp_path)
    assert result['execution_status']=='FAIL'
    assert result['coverage_complete'] is False
    assert result['market_correctness']=='UNVERIFIED'


def test_final_live_writer_is_error_without_waiting_on_sink_lock(sink,tmp_path):
    obs=m.Observer(sink,time.time()+2,tmp_path/'STOP')
    thread=Mock(); thread.is_alive.return_value=True
    with patch.object(sink,'close',side_effect=AssertionError('cannot close live writer')):
        result=m.finish_run(obs,[thread],{},tmp_path,join_seconds=.01)
    assert result['execution_status']=='FAIL'
    assert result['evidence_sealed'] is False and result['frames'] is None


def test_stop_deadline_is_total_not_per_thread(sink,tmp_path):
    obs=m.Observer(sink,time.time()+2,tmp_path/'STOP')
    a,b=Mock(),Mock(); a.is_alive.return_value=False; b.is_alive.return_value=False
    with patch.object(m.time,'monotonic',side_effect=[100,101,104]):
        m.finish_run(obs,[a,b],{},tmp_path,join_seconds=5)
    a.join.assert_called_once_with(4)
    b.join.assert_called_once_with(1)


def test_postclose_dry_run_does_not_access_profile_or_network(tmp_path):
    with patch.object(p,'run',side_effect=AssertionError('network')):
        assert p.main(['--profile','missing','--helper','missing','--output',str(tmp_path),'--lock','missing'])==0


def test_postclose_execute_wrong_lock_rejected_without_network(tmp_path):
    (tmp_path/'.git').mkdir()
    with patch.object(p,'run',side_effect=AssertionError('network')):
        with pytest.raises(m.BudgetStop,match='wrong_shared_lock'):
            p.main(['--execute','--profile','missing','--helper','missing','--output',str(tmp_path),
                    '--lock','missing','--control-root',str(tmp_path)])


def test_postclose_requires_repository_control_root(tmp_path):
    with pytest.raises(m.BudgetStop,match='control_root_not_repository'):
        p.main(['--execute','--profile','missing','--helper','missing','--output',str(tmp_path),
                '--lock','missing','--control-root',str(tmp_path)])


def test_stop_signal_is_observed_by_other_receiver(sink,tmp_path):
    ready=threading.Event()
    obs=None
    class WS:
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def send(self,value): pass
        def recv(self,timeout):
            ready.set()
            obs.stop.wait(min(timeout,.05))
            raise TimeoutError
    obs=m.Observer(sink,time.time()+20,tmp_path/'STOP',connector=lambda *a,**kw:WS())
    thread=threading.Thread(target=obs.worker,args=('/ws/raw','control.subscribed'))
    thread.start()
    assert ready.wait(1)
    before=time.monotonic()
    obs.halt('server_pressure_consumer_queue_full')
    thread.join(1)
    assert not thread.is_alive()
    assert time.monotonic()-before<1


def test_pressure_stop_even_if_evidence_diagnostic_write_fails(sink,tmp_path):
    wire=json.dumps({'event_type':'control.resync_required','payload':{'reason':'consumer_queue_full'}})
    class WS:
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def send(self,value): pass
        def recv(self,**kw): return wire
    original=sink.write
    def failing(kind,**kw):
        if kind=='safety_stop': raise OSError('fixture')
        return original(kind,**kw)
    obs=m.Observer(sink,time.time()+5,tmp_path/'STOP',connector=lambda *a,**kw:WS())
    with patch.object(sink,'write',side_effect=failing),patch.object(obs,'wait') as wait:
        obs.worker('/ws/raw','control.subscribed')
    assert obs.reason=='server_pressure_consumer_queue_full'
    assert sink.frames==1
    wait.assert_not_called()


def test_postclose_only_runs_original_routes_and_leaves_market_unverified(tmp_path):
    helper=tmp_path/'helper.py'; helper.write_text('# local mock only')
    doc=profile(); now=datetime.fromisoformat('2026-10-14T15:06:00+08:00').timestamp()
    sample={'server_time':'2026-10-14T15:06:00+08:00'}
    with patch.object(p,'gates'),patch.object(m.time,'time',return_value=now), \
         patch.object(p.Observer,'connection') as connect:
        result=p.run(doc,tmp_path,helper,snapshotter=Mock(return_value=sample))
    assert [c.args[0] for c in connect.call_args_list]==[r for r,_ in m.ORIGINAL]
    assert result['execution_status']=='PASS'
    assert result['g00_stage_status']=='UNVERIFIED'
    assert result['g01_to_g14_authorized'] is False


def test_postclose_protection_failure_stops_before_connections(tmp_path):
    helper=tmp_path/'helper.py'; helper.write_text('# local mock only')
    now=datetime.fromisoformat('2026-10-14T15:06:00+08:00').timestamp()
    with patch.object(p,'gates',side_effect=m.BudgetStop('protected_generation_changed')), \
         patch.object(m.time,'time',return_value=now),patch.object(p.Observer,'connection') as connect:
        result=p.run(profile(),tmp_path,helper,snapshotter=Mock(return_value={}))
    connect.assert_not_called()
    assert result['execution_status']=='FAIL'
    assert result['stop_reason']=='protected_generation_changed'

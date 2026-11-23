from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
import pytest

from realtime.maintenance import daily_qmt_backend as adapter
from realtime.maintenance.daily_qmt_memory import DailyRecycleBlocked


class Response:
    def __init__(self,body):self.body=body
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def read(self,count):return self.body[:count]


def test_metrics_require_one_actual_sdk_owner_and_exact_subscription_counts(monkeypatch):
    b=adapter.LinuxBackend.__new__(adapter.LinuxBackend)
    b.policy={'subscriptions':{'l1':['600900.SH']*21,'l2':['600900.SH']*15}}
    body='\n'.join('data_platform_realtime_'+key+'{role="qmt-source",replica="owner"} '+value
        for key,value in [('active_subscription_count','66'),('sdk_subscription_handle_count','46'),('role_up','1')])
    monkeypatch.setattr(adapter.urllib.request,'urlopen',lambda *a,**kw:Response(body.encode()))
    assert b.subscriptions_ready()
    bad=body.replace('} 46','} 45')
    monkeypatch.setattr(adapter.urllib.request,'urlopen',lambda *a,**kw:Response(bad.encode()))
    assert not b.subscriptions_ready()
    duplicate=body+'\n'+body
    monkeypatch.setattr(adapter.urllib.request,'urlopen',lambda *a,**kw:Response(duplicate.encode()))
    assert not b.subscriptions_ready()


def test_backend_cannot_restart_gateway_reset_failures_or_run_arbitrary_units():
    b=adapter.LinuxBackend.__new__(adapter.LinuxBackend)
    for operation,unit in [('restart',adapter.SOURCE),('reset-failed',adapter.DATACENTER),
                           ('stop','data-platform-original-quote-0.service'),('start','other.service')]:
        with pytest.raises(DailyRecycleBlocked,match='mutation_not_allowed'):b.command(operation,unit)


def test_stopped_datacenter_never_reads_root_cgroup_or_parses_max_as_integer(monkeypatch):
    monkeypatch.setattr(adapter,'run',lambda *args: '' if 'ControlGroup' in args else '4294967296\n')
    monkeypatch.setattr(adapter,'read',lambda *args: pytest.fail('must not read root cgroup when target is stopped'))
    assert adapter.datacenter_memory()==dict(current=0,max=4294967296,oom=0,oom_kill=0)


def test_no_sdk_start_until_old_processes_and_tcp_states_are_gone(monkeypatch):
    b=adapter.LinuxBackend.__new__(adapter.LinuxBackend);b._old_pids=[os.getpid()]
    original_exists=Path.exists
    monkeypatch.setattr(Path,'exists',lambda p: True if p==Path('/proc',str(os.getpid())) else original_exists(p))
    assert b.ports_quiet() is False
    b._old_pids=[]
    monkeypatch.setattr(adapter,'run',lambda *a:'TIME-WAIT 0 0 127.0.0.1:58620 127.0.0.1:1234\n')
    assert b.ports_quiet() is False
    monkeypatch.setattr(adapter,'run',lambda *a:'ESTAB 0 0 127.0.0.1:26001 127.0.0.1:1234\n')
    assert b.ports_quiet() is True


@pytest.mark.parametrize('unbound',[False,True])
def test_cleanup_observer_only_reads_owned_tables_and_keeps_unrelated_data(tmp_path,monkeypatch,unbound):
    import sqlite3
    from realtime.split_runtime.infra import ProcessOwner,SessionState
    from datetime import datetime
    runtime=tmp_path/'realtime-split';day=datetime.now(adapter.TZ).date().isoformat()
    owners=[];states=[]
    try:
        for lane in ('l1','l2'):
            owner=ProcessOwner(runtime,lane);state=SessionState(owner,day)
            state.clean();owners.append(owner);states.append(state)
            import time
            status=dict(day=None if unbound else day,cleaned=True,pid=42,release='a'*40,
                        sampled_at_utc_ns=time.time_ns())
            if unbound:
                from realtime.split_runtime.housekeeping import cleanup_receipt
                if lane=='l1':status['housekeeping']=cleanup_receipt(day,time.time_ns(),pid=42,release='a'*40,
                    boot_id='boot-test',namespace=str(runtime/day))
                else:status.update(namespace_day=day,source_day_bound=False)
            (runtime/('status-'+lane+'.json')).write_text(json.dumps(status))
        unrelated=runtime/'unrelated.sqlite3'
        with sqlite3.connect(unrelated) as db:db.execute('CREATE TABLE keep(v)');db.execute('INSERT INTO keep VALUES(1)')
        original_read=adapter.read
        def read(path,limit=512*1024):
            if str(path)=='/etc/data-platform/hikyuu/clickhouse.json':
                return json.dumps(dict(url='http://127.0.0.1:8123',usr='test',pwd='test')).encode()
            if str(path)=='/proc/sys/kernel/random/boot_id':return b'boot-test'
            return original_read(path,limit)
        requests=[]
        class Opener:
            def open(self,request,timeout):requests.append(request);return Response(b'0\n')
        monkeypatch.setattr(adapter,'RUNTIME',runtime)
        monkeypatch.setattr(adapter,'read',read)
        monkeypatch.setattr(adapter.urllib.request,'build_opener',lambda *a:Opener())
        b=adapter.LinuxBackend.__new__(adapter.LinuxBackend)
        b.retained=SimpleNamespace(process_state=lambda unit:dict(MainPID='42',release='a'*40))
        clean=b._cleanup()
        assert all(clean[k]==v for k,v in dict(l1=True,l2=True,l1_outbox=0,l2_outbox=0,wal_facts=0,clickhouse_bars=0).items())
        assert len(requests)==1 and requests[0].data.startswith(b'SELECT count() FROM data_platform_realtime.l1_bars')
        assert b'DELETE' not in requests[0].data and b'TRUNCATE' not in requests[0].data
        with sqlite3.connect(unrelated) as db:assert db.execute('SELECT v FROM keep').fetchall()==[(1,)]
    finally:
        for state in states:state.close()
        for owner in owners:owner.close()


@pytest.mark.skipif(os.name!='posix',reason='Linux O_NOFOLLOW / fsync directory ownership protocol')
def test_daily_claim_is_durable_once_only_and_retains_failure(tmp_path):
    journal=adapter.FileJournal(tmp_path/'evidence')
    journal.claim('2026-11-06');journal.record('BEFORE',snapshot={'memory':{'current':123}})
    journal.record('FAIL',reason='startup_failed')
    before=journal.path.read_bytes()
    with pytest.raises(DailyRecycleBlocked,match='already_attempted_today'):
        adapter.FileJournal(journal.root).claim('2026-11-06')
    assert journal.path.read_bytes()==before
    status=json.loads((journal.root/'last-status.json').read_text())
    assert status['stage']=='FAIL' and status['journal_sha256']==sha256(before).hexdigest()
    assert not (journal.root/'last-success.json').exists()


@pytest.mark.skipif(os.name!='posix',reason='Linux durable journal protocol')
def test_preflight_failure_does_not_claim_restart_or_overwrite_success(tmp_path):
    journal=adapter.FileJournal(tmp_path/'evidence')
    success=journal.root/'last-success.json';success.write_text('{"day":"old-day"}')
    journal.preflight_failure('2026-11-20','cleanup_not_complete',{'l1':False,'wal_facts':0})
    assert journal.path is None and not (journal.root/'2026-11-20.jsonl').exists()
    assert json.loads(success.read_text())=={'day':'old-day'}
    assert json.loads((journal.root/'last-status.json').read_text())['reason']=='cleanup_not_complete'


def test_timer_waits_for_acceptance_seal_and_never_catches_up_during_market():
    root=Path(__file__).resolve().parents[3]
    timer=(root/'deployment/systemd/data-platform-realtime-daily-memory.timer').read_text()
    service=(root/'deployment/systemd/data-platform-realtime-daily-memory.service').read_text()
    assert '15:42:00 Asia/Shanghai' in timer and 'Persistent=false' in timer
    assert 'Restart=no' in service and 'TimeoutStartSec=600s' in service
    assert 'OnFailure=data-platform-realtime-long-run-monitor.service' in service
    assert 'qmt-recovery.service' not in service
    assert 'PrivateTmp=false' in service
    assert '/var/lib/data-platform/realtime/qmt' in service


def test_guard_cannot_run_after_unreviewed_guard_file_change(monkeypatch):
    b=adapter.LinuxBackend.__new__(adapter.LinuxBackend)
    b.policy={'guard_bindings':{p:'a'*64 for p in adapter.GUARD_FILES}}
    monkeypatch.setattr(adapter,'read',lambda *a:b'changed')
    monkeypatch.setattr(adapter,'run',lambda *a,**kw:pytest.fail('guard binding must fail before subprocess'))
    with pytest.raises(DailyRecycleBlocked,match='guard_binding_changed'):b.guard()


def test_sdk_and_split_parity_manifests_have_independent_pinned_hashes(monkeypatch):
    parity=b'parity manifest';sdk=b'different sdk manifest'
    monkeypatch.setattr(adapter,'safe_path',lambda p:Path(p))
    monkeypatch.setattr(adapter,'read',lambda p,*a:parity if str(p).replace('\\','/').endswith('/parity.json') else sdk)
    config=dict(source_manifest_path=str(Path('/etc/data-platform/realtime/parity.json')),source_manifest_sha256=sha256(parity).hexdigest())
    values=adapter.configuration_hashes(config)
    assert values['source_manifest_sha256']==sha256(sdk).hexdigest()
    assert values['split_source_manifest_sha256']==sha256(parity).hexdigest()
    config['source_manifest_sha256']=sha256(sdk).hexdigest()
    with pytest.raises(DailyRecycleBlocked,match='split_manifest_changed'):adapter.configuration_hashes(config)


def test_safe_paths_reject_symlinks(tmp_path):
    target=tmp_path/'target';target.mkdir()
    link=tmp_path/'link'
    try:link.symlink_to(target,target_is_directory=True)
    except OSError:pytest.skip('Windows symlink privilege unavailable')
    with pytest.raises(DailyRecycleBlocked,match='symlink'):adapter.safe_path(link/'test')
